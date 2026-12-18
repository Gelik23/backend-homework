import asyncio
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import asyncpg
import pytest
import redis.asyncio as redis
from redis.exceptions import ConnectionError

import repository
import cache_storage
import service
from cache_storage import ModerationResultCache, get_result_cache, redis_url
from database import connect_db
from jobs import moderation_worker
from main import app
from repository import (
    AdvertisementRepository, ModerationTaskRepository,
    PooledAdvertisementRepository, UserRepository,
)
from routers.async_predict import get_result_repository
from routers.predict import moderation_service
from service import AdvertisementNotFoundError, CachedSimplePredictionService, SimplePredictionService

pytestmark = pytest.mark.anyio


def mock_connection():
    connection = AsyncMock()
    connection.transaction = Mock(return_value=AsyncMock())
    return connection


async def test_cache_dependency_reuses_client_across_requests():
    await cache_storage.close_redis_client()
    try:
        first = get_result_cache()
        second = get_result_cache()
        assert first.client is second.client
    finally:
        await cache_storage.close_redis_client()


async def test_repository_returns_cache_hit_without_database(monkeypatch):
    cache = AsyncMock()
    result = {"task_id": 42, "status": "completed", "is_violation": True,
              "error_message": None}
    cache.get.return_value = result
    @asynccontextmanager
    async def forbidden_connection():
        raise AssertionError("PostgreSQL must not be used")
        yield

    monkeypatch.setattr(repository, "acquire_connection", forbidden_connection)

    assert await ModerationTaskRepository(cache=cache).get(42) == result

    cache.get.assert_awaited_once_with(42)
    cache.set.assert_not_awaited()


async def test_repository_cache_miss_reads_database_and_caches_terminal_result():
    connection = mock_connection()
    cache = AsyncMock()
    cache.get.return_value = None
    result = {"task_id": 42, "status": "failed", "is_violation": None,
              "error_message": "Model error"}
    connection.fetchrow.return_value = result

    assert await ModerationTaskRepository(connection, cache).get(42) == result

    cache.get.assert_awaited_once_with(42)
    connection.fetchrow.assert_awaited_once()
    cache.set.assert_awaited_once_with(42, result)


async def test_cache_fill_holds_result_lock_until_redis_write():
    events = []

    class Transaction:
        async def __aenter__(self):
            events.append("transaction entered")

        async def __aexit__(self, *_):
            events.append("transaction exited")

    connection = mock_connection()
    connection.transaction.return_value = Transaction()
    result = {"task_id": 42, "status": "pending", "is_violation": None,
              "error_message": None}

    async def fetchrow(query, task_id):
        assert "FOR SHARE" in query
        assert task_id == 42
        events.append("row read")
        return result

    async def cache_set(task_id, value):
        assert task_id == 42 and value == result
        events.append("cache written")

    connection.fetchrow.side_effect = fetchrow
    cache = AsyncMock()
    cache.get.return_value = None
    cache.set.side_effect = cache_set

    assert await ModerationTaskRepository(connection, cache).get(42) == result
    assert events == ["transaction entered", "row read", "cache written",
                      "transaction exited"]


async def test_pending_result_is_cached():
    connection = mock_connection()
    cache = AsyncMock()
    cache.get.return_value = None
    connection.fetchrow.return_value = {
        "task_id": 42, "status": "pending", "is_violation": None,
        "error_message": None,
    }

    await ModerationTaskRepository(connection, cache).get(42)

    cache.set.assert_awaited_once_with(42, connection.fetchrow.return_value)


async def test_cache_miss_acquires_and_releases_pool_connection(monkeypatch):
    cache = AsyncMock()
    cache.get.return_value = None
    connection = mock_connection()
    connection.fetchrow.return_value = None
    events = []

    @asynccontextmanager
    async def acquire():
        events.append("acquired")
        try:
            yield connection
        finally:
            events.append("released")

    monkeypatch.setattr(repository, "acquire_connection", acquire)

    assert await ModerationTaskRepository(cache=cache).get(42) is None

    assert events == ["acquired", "released"]
    connection.fetchrow.assert_awaited_once()
    cache.set.assert_not_awaited()


async def test_result_read_falls_back_to_database_when_redis_is_unavailable():
    cache = AsyncMock()
    cache.get.side_effect = ConnectionError("Redis unavailable")
    cache.set.side_effect = ConnectionError("Redis unavailable")
    connection = mock_connection()
    result = {"task_id": 42, "status": "completed", "is_violation": True,
              "error_message": None}
    connection.fetchrow.return_value = result

    assert await ModerationTaskRepository(connection, cache).get(42) == result

    connection.fetchrow.assert_awaited_once()
    cache.set.assert_awaited_once_with(42, result)


@pytest.fixture
async def result_cache():
    async with redis.Redis.from_url(redis_url(), decode_responses=True) as client:
        cache = ModerationResultCache(client, prefix=f"test:moderation:{uuid4()}:")
        yield cache


@pytest.mark.integration
async def test_redis_storage_read_write_delete_and_ttl(result_cache):
    result = {"task_id": 42, "status": "completed", "is_violation": False,
              "error_message": None}
    assert await result_cache.get(42) is None
    await result_cache.set(42, result)
    assert await result_cache.get(42) == result
    assert 0 < await result_cache.client.ttl(result_cache.key(42)) <= 3600
    pending = {**result, "status": "pending", "is_violation": None}
    await result_cache.set(43, pending)
    assert 0 < await result_cache.client.ttl(result_cache.key(43)) <= 5
    await result_cache.delete(42)
    assert await result_cache.get(42) is None
    await result_cache.delete_many([43])
    assert await result_cache.get(43) is None


@pytest.mark.integration
async def test_cache_fill_blocks_concurrent_result_update(result_cache):
    reader_connection = await connect_db()
    writer_connection = await connect_db()
    seller_id = item_id = task_id = None
    resume_cache_write = asyncio.Event()
    cache_write_started = asyncio.Event()
    reader = None
    try:
        seller_id = await UserRepository(reader_connection).create("Cache", "Race", False, 0)
        item_id = await AdvertisementRepository(reader_connection).create(
            seller_id, "Lamp", "New lamp", 1, 0,
        )
        task_id = await reader_connection.fetchval(
            "INSERT INTO moderation_results (item_id) VALUES ($1) RETURNING id", item_id,
        )

        class PausedCache:
            async def get(self, task_id):
                return await result_cache.get(task_id)

            async def set(self, task_id, value):
                cache_write_started.set()
                await resume_cache_write.wait()
                await result_cache.set(task_id, value)

        reader = asyncio.create_task(
            ModerationTaskRepository(reader_connection, PausedCache()).get(task_id),
        )
        await asyncio.wait_for(cache_write_started.wait(), 2)
        with pytest.raises(asyncpg.LockNotAvailableError):
            async with writer_connection.transaction():
                await writer_connection.fetchrow(
                    "SELECT id FROM moderation_results WHERE id = $1 FOR UPDATE NOWAIT",
                    task_id,
                )

        resume_cache_write.set()
        assert (await reader)["status"] == "pending"
        await writer_connection.execute(
            "UPDATE moderation_results SET status = 'completed', is_violation = true, "
            "processed_at = now() "
            "WHERE id = $1", task_id,
        )
        await result_cache.delete(task_id)
        assert await result_cache.get(task_id) is None
        assert (await ModerationTaskRepository(reader_connection, result_cache).get(task_id))[
            "status"
        ] == "completed"
    finally:
        resume_cache_write.set()
        if reader is not None:
            await reader
        if task_id is not None:
            await result_cache.delete(task_id)
            await reader_connection.execute(
                "DELETE FROM moderation_results WHERE id = $1", task_id,
            )
        if item_id is not None:
            await reader_connection.execute("DELETE FROM advertisements WHERE id = $1", item_id)
        if seller_id is not None:
            await reader_connection.execute("DELETE FROM users WHERE id = $1", seller_id)
        await writer_connection.close()
        await reader_connection.close()


@pytest.mark.integration
async def test_result_endpoint_reads_redis_before_database(
    db_client, connection, item_id, result_cache,
):
    task_id = await ModerationTaskRepository(connection).create(item_id)
    await connection.execute(
        "UPDATE moderation_results SET status = 'completed', is_violation = true, "
        "processed_at = now() WHERE id = $1", task_id,
    )
    app.dependency_overrides[get_result_repository] = lambda: ModerationTaskRepository(
        connection, result_cache,
    )

    first = await db_client.get(f"/moderation_result/{task_id}")
    assert first.json()["is_violation"] is True
    assert await result_cache.get(task_id) == first.json()

    await connection.execute(
        "UPDATE moderation_results SET is_violation = false WHERE id = $1", task_id,
    )
    cached = await db_client.get(f"/moderation_result/{task_id}")
    assert cached.json()["is_violation"] is True
    await result_cache.delete(task_id)
    refreshed = await db_client.get(f"/moderation_result/{task_id}")
    assert refreshed.json()["is_violation"] is False


@pytest.mark.integration
async def test_worker_invalidates_cached_pending_result(connection, item_id, result_cache):
    task_id = await ModerationTaskRepository(connection).create(item_id)
    repository_with_cache = ModerationTaskRepository(connection, result_cache)
    assert (await repository_with_cache.get(task_id))["status"] == "pending"
    assert (await result_cache.get(task_id))["status"] == "pending"
    payload = await connection.fetchval(
        "SELECT payload FROM outbox WHERE (payload->>'task_id')::int = $1", task_id,
    )
    message = SimpleNamespace(
        value=payload.encode(), key=str(item_id).encode(),
        topic=moderation_worker.REQUEST_TOPIC, partition=0, offset=0,
    )

    class Pool:
        @asynccontextmanager
        async def acquire(self):
            yield connection

    await moderation_worker.handle_message(message, AsyncMock(), Pool(), result_cache)

    assert await result_cache.get(task_id) is None
    result = await repository_with_cache.get(task_id)
    assert result["status"] == "completed"
    assert result["is_violation"] is True
    assert await result_cache.get(task_id) == result


@pytest.mark.integration
async def test_close_deletes_results_and_invalidates_cache(
    db_client, connection, item_id, result_cache,
):
    task_id = await ModerationTaskRepository(connection).create(item_id)
    pending_task_id = await ModerationTaskRepository(connection).create(item_id)
    await connection.execute(
        "UPDATE moderation_results SET status = 'completed', is_violation = true, "
        "processed_at = now() WHERE id = $1", task_id,
    )
    await ModerationTaskRepository(connection, result_cache).get(task_id)
    await ModerationTaskRepository(connection, result_cache).get(pending_task_id)
    assert await result_cache.get(task_id) is not None
    assert await result_cache.get(pending_task_id) is not None
    app.dependency_overrides[get_result_cache] = lambda: result_cache

    response = await db_client.post("/close", params={"item_id": item_id})

    assert response.status_code == 200
    assert response.json() == {"item_id": item_id, "is_closed": True}
    assert (await db_client.post("/close", params={"item_id": item_id})).status_code == 200
    assert await connection.fetchval(
        "SELECT is_closed FROM advertisements WHERE id = $1", item_id,
    ) is True
    assert await connection.fetchval(
        "SELECT count(*) FROM moderation_results WHERE item_id = $1", item_id,
    ) == 0
    assert await result_cache.get(task_id) is None
    assert await result_cache.get(pending_task_id) is None
    assert (await db_client.get(f"/moderation_result/{task_id}")).status_code == 404
    assert (await db_client.get(f"/moderation_result/{pending_task_id}")).status_code == 404
    assert (await db_client.post("/simple_predict", params={"item_id": item_id})).status_code == 404
    assert (await db_client.post("/async_predict", json={"item_id": item_id})).status_code == 404


@pytest.mark.integration
@pytest.mark.integration
async def test_close_missing_and_invalid_ids(db_client):
    assert (await db_client.post("/close", params={"item_id": 2147483647})).status_code == 404
    for value in ("0", "abc", "2147483648"):
        assert (await db_client.post("/close", params={"item_id": value})).status_code == 400


@pytest.mark.integration
async def test_close_succeeds_if_redis_cannot_be_invalidated(
    db_client, connection, item_id,
):
    task_id = await ModerationTaskRepository(connection).create(item_id)
    cache = AsyncMock()
    cache.delete_many.side_effect = ConnectionError("Redis unavailable")
    app.dependency_overrides[get_result_cache] = lambda: cache

    response = await db_client.post("/close", params={"item_id": item_id})

    assert response.status_code == 200
    assert await connection.fetchval(
        "SELECT is_closed FROM advertisements WHERE id = $1", item_id,
    ) is True
    assert await connection.fetchval(
        "SELECT count(*) FROM moderation_results WHERE id = $1", task_id,
    ) == 0


@pytest.mark.integration
async def test_simple_prediction_cache_hit_and_close_invalidation(
    db_client, item_id, result_cache, monkeypatch,
):
    predictor = Mock(wraps=moderation_service.predict_violation)
    monkeypatch.setattr(moderation_service, "predict_violation", predictor)
    app.dependency_overrides[get_result_cache] = lambda: result_cache
    try:
        first = await db_client.post("/simple_predict", params={"item_id": item_id})
        second = await db_client.post("/simple_predict", params={"item_id": item_id})
        assert first.status_code == second.status_code == 200
        assert first.json() == second.json()
        predictor.assert_called_once()
        assert await result_cache.get_prediction(item_id) == first.json()

        closed = await db_client.post("/close", params={"item_id": item_id})
        assert closed.status_code == 200
        assert await result_cache.get_prediction(item_id) is None
        assert (await db_client.post("/simple_predict", params={"item_id": item_id})).status_code == 404
    finally:
        await result_cache.delete_prediction(item_id)


@pytest.mark.integration
async def test_close_during_prediction_does_not_restore_cache(result_cache, monkeypatch):
    connection = await connect_db()
    seller_id = item_id = None
    pending = None
    release_model = asyncio.Event()
    model_started = asyncio.Event()
    try:
        seller_id = await UserRepository(connection).create("Cache", "ConcurrentClose", False, 0)
        item_id = await AdvertisementRepository(connection).create(
            seller_id, "Lamp", "Concurrent close", 1, 0,
        )

        async def blocked_model():
            model_started.set()
            await release_model.wait()

        monkeypatch.setattr(service, "model_delay", blocked_model)
        prediction = CachedSimplePredictionService(
            SimplePredictionService(PooledAdvertisementRepository(), moderation_service),
            result_cache,
        )
        pending = asyncio.create_task(prediction.predict_violation(item_id))
        await asyncio.wait_for(model_started.wait(), 2)
        assert await ModerationTaskRepository(connection, result_cache).close_advertisement(item_id)
        release_model.set()
        with pytest.raises(AdvertisementNotFoundError):
            await pending
        assert await result_cache.get_prediction(item_id) is None
    finally:
        release_model.set()
        if pending is not None:
            await asyncio.gather(pending, return_exceptions=True)
        if item_id is not None:
            await result_cache.delete_prediction(item_id)
            await connection.execute("DELETE FROM advertisements WHERE id = $1", item_id)
        if seller_id is not None:
            await connection.execute("DELETE FROM users WHERE id = $1", seller_id)
        await connection.close()
