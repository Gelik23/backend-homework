import json
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import asyncpg
import pytest

from jobs import moderation_worker as worker
from repository import ModerationTaskRepository
from routers.predict import moderation_service
from service import ModelError

pytestmark = pytest.mark.anyio


class SingleConnectionPool:
    def __init__(self, connection):
        self.connection = connection

    @asynccontextmanager
    async def acquire(self):
        yield self.connection


async def make_message(connection, item_id):
    task_id = await ModerationTaskRepository(connection).create(item_id)
    payload = await connection.fetchval(
        "SELECT payload FROM outbox WHERE (payload->>'task_id')::int = $1", task_id,
    )
    return task_id, SimpleNamespace(
        value=payload.encode("utf-8"), key=str(item_id).encode("utf-8"),
        topic=worker.REQUEST_TOPIC, partition=0, offset=42,
    )


@pytest.mark.integration
async def test_duplicate_event_predicts_once(connection, item_id, monkeypatch):
    task_id, message = await make_message(connection, item_id)
    pool, producer = SingleConnectionPool(connection), AsyncMock()
    cache = AsyncMock()
    spy = Mock(wraps=moderation_service.predict_violation)
    monkeypatch.setattr(moderation_service, "predict_violation", spy)

    await worker.handle_message(message, producer, pool, cache)
    await worker.handle_message(message, producer, pool, cache)

    spy.assert_called_once()
    producer.send_and_wait.assert_not_awaited()
    cache.delete.assert_awaited_once_with(task_id)
    row = await connection.fetchrow(
        "SELECT status, is_violation FROM moderation_results WHERE id = $1", task_id,
    )
    assert dict(row) == {"status": "completed", "is_violation": True}
    assert await connection.fetchval(
        "SELECT count(*) FROM processed_events WHERE event_id = $1",
        worker.decode_message(message)["event_id"],
    ) == 1


@pytest.mark.integration
@pytest.mark.parametrize("error", [TimeoutError(), ModelError("temporary")])
async def test_temporary_twice_then_success(connection, item_id, monkeypatch, error):
    task_id, message = await make_message(connection, item_id)
    predictor = Mock(side_effect=[error, error, True])
    monkeypatch.setattr(moderation_service, "predict_violation", predictor)
    sleep = AsyncMock()
    monkeypatch.setattr(worker.asyncio, "sleep", sleep)

    await worker.handle_message(message, AsyncMock(), SingleConnectionPool(connection))

    assert predictor.call_count == 3
    assert sleep.await_count == 2
    assert await connection.fetchval(
        "SELECT status FROM moderation_results WHERE id = $1", task_id,
    ) == "completed"


@pytest.mark.integration
async def test_unexpected_model_error_is_not_retried(connection, item_id, monkeypatch):
    task_id, message = await make_message(connection, item_id)
    predictor = Mock(side_effect=ValueError("invalid model input"))
    monkeypatch.setattr(moderation_service, "predict_violation", predictor)
    sleep = AsyncMock()
    monkeypatch.setattr(worker.asyncio, "sleep", sleep)
    producer = AsyncMock()

    await worker.handle_message(message, producer, SingleConnectionPool(connection))

    predictor.assert_called_once()
    sleep.assert_not_awaited()
    dlq = json.loads(producer.send_and_wait.call_args.args[1])
    assert dlq["error_type"] == "PermanentModerationError"
    assert dlq["attempts"] == 1
    assert await connection.fetchval(
        "SELECT status FROM moderation_results WHERE id = $1", task_id,
    ) == "failed"


@pytest.mark.integration
async def test_connection_interface_errors_are_retried(connection, item_id, monkeypatch):
    task_id, message = await make_message(connection, item_id)

    class RecoveringPool:
        attempts = 0

        @asynccontextmanager
        async def acquire(self):
            self.attempts += 1
            if self.attempts < 3:
                raise asyncpg.InterfaceError("connection is closed")
            yield connection

    pool = RecoveringPool()
    sleep = AsyncMock()
    monkeypatch.setattr(worker.asyncio, "sleep", sleep)
    producer = AsyncMock()

    await worker.handle_message(message, producer, pool)

    # Two failed checkouts and two short checkouts on the successful attempt:
    # one to read the advertisement, one to save the model result.
    assert pool.attempts == 4
    assert sleep.await_count == 2
    producer.send_and_wait.assert_not_awaited()
    assert await connection.fetchval(
        "SELECT status FROM moderation_results WHERE id = $1", task_id,
    ) == "completed"


@pytest.mark.integration
async def test_permanent_error_goes_to_dlq_without_retry(
    connection, item_id, monkeypatch,
):
    task_id, message = await make_message(connection, item_id)
    await connection.execute("DELETE FROM advertisements WHERE id = $1", item_id)
    sleep = AsyncMock()
    monkeypatch.setattr(worker.asyncio, "sleep", sleep)
    producer = AsyncMock()
    cache = AsyncMock()

    await worker.handle_message(message, producer, SingleConnectionPool(connection), cache)

    sleep.assert_not_awaited()
    producer.send_and_wait.assert_awaited_once()
    topic, body = producer.send_and_wait.call_args.args
    assert topic == worker.DLQ_TOPIC
    assert producer.send_and_wait.call_args.kwargs["key"] == message.key
    dlq = json.loads(body)
    assert dlq["attempts"] == 1
    assert dlq["topic"] == worker.REQUEST_TOPIC
    assert dlq["partition"] == 0
    assert dlq["offset"] == 42
    assert await connection.fetchval(
        "SELECT status FROM moderation_results WHERE id = $1", task_id,
    ) == "failed"
    cache.delete.assert_awaited_once_with(task_id)


@pytest.mark.integration
async def test_exhausted_retries_go_to_dlq(connection, item_id, monkeypatch):
    task_id, message = await make_message(connection, item_id)
    predictor = Mock(side_effect=TimeoutError())
    monkeypatch.setattr(moderation_service, "predict_violation", predictor)
    monkeypatch.setattr(worker.asyncio, "sleep", AsyncMock())
    producer = AsyncMock()

    await worker.handle_message(message, producer, SingleConnectionPool(connection))

    assert predictor.call_count == 3
    dlq = json.loads(producer.send_and_wait.call_args.args[1])
    assert dlq["attempts"] == 3
    row = await connection.fetchrow(
        "SELECT status, error_message FROM moderation_results WHERE id = $1", task_id,
    )
    assert row["status"] == "failed"
    assert "TemporaryModerationError" in row["error_message"]


@pytest.mark.parametrize("attempt,expected", [
    (0, 0.6), (1, 1.1), (2, 2.1), (3, 4.1), (4, 8.1), (8, 8.1),
])
async def test_backoff_delay(attempt, expected, monkeypatch):
    monkeypatch.setattr(worker.random, "uniform", lambda low, high: 0.1)
    assert worker.backoff_delay(attempt) == pytest.approx(expected)
    assert worker.backoff_delay(attempt) <= 8.25


async def test_handle_with_retry_retries_only_temporary(monkeypatch):
    sleep = AsyncMock()
    monkeypatch.setattr(worker.asyncio, "sleep", sleep)
    operation = AsyncMock(side_effect=[worker.TemporaryModerationError("retry"), True])
    assert await worker.handle_with_retry(operation) == (True, 2)
    sleep.assert_awaited_once()
    operation = AsyncMock(side_effect=worker.PermanentModerationError("stop"))
    with pytest.raises(worker.PermanentModerationError):
        await worker.handle_with_retry(operation)
    operation.assert_awaited_once()


async def test_invalid_message_goes_to_dlq_without_database():
    message = SimpleNamespace(
        value=b"not-json", key=b"42", topic=worker.REQUEST_TOPIC,
        partition=2, offset=7,
    )
    producer = AsyncMock()
    await worker.handle_message(message, producer, None)
    dlq = json.loads(producer.send_and_wait.call_args.args[1])
    assert dlq["error_type"] == "PermanentModerationError"
    assert dlq["attempts"] == 1
    assert dlq["partition"] == 2


@pytest.mark.parametrize("event_id", [123, [], {}, None])
async def test_invalid_event_id_goes_to_dlq(event_id, monkeypatch):
    payload = {
        "event_id": event_id, "task_id": 42, "item_id": 42,
        "created_at": "2026-01-01T00:00:00+00:00",
    }
    message = SimpleNamespace(
        value=json.dumps(payload).encode(), key=b"42", topic=worker.REQUEST_TOPIC,
        partition=2, offset=7,
    )
    producer = AsyncMock()
    mark_failed = AsyncMock()
    monkeypatch.setattr(worker, "mark_failed", mark_failed)

    await worker.handle_message(message, producer, None)

    dlq = json.loads(producer.send_and_wait.call_args.args[1])
    assert dlq["error_type"] == "PermanentModerationError"
    assert dlq["attempts"] == 1
    mark_failed.assert_awaited_once()
    assert mark_failed.call_args.args[1:3] == (None, 42)


async def test_null_kafka_value_goes_to_dlq():
    message = SimpleNamespace(
        value=None, key=b"42", topic=worker.REQUEST_TOPIC,
        partition=2, offset=7,
    )
    producer = AsyncMock()

    await worker.handle_message(message, producer, None)

    dlq = json.loads(producer.send_and_wait.call_args.args[1])
    assert dlq["original_message"] is None
    assert dlq["attempts"] == 1


async def test_permanent_error_after_retry_reports_actual_attempts(monkeypatch):
    payload = {
        "event_id": str(uuid4()), "task_id": 42, "item_id": 42,
        "created_at": "2026-01-01T00:00:00+00:00",
    }
    message = SimpleNamespace(
        value=json.dumps(payload).encode(), key=b"42", topic=worker.REQUEST_TOPIC,
        partition=2, offset=7,
    )
    process_event = AsyncMock(side_effect=[
        worker.TemporaryModerationError("retry"),
        worker.PermanentModerationError("stop"),
    ])
    sleep = AsyncMock()
    mark_failed = AsyncMock()
    monkeypatch.setattr(worker, "process_event", process_event)
    monkeypatch.setattr(worker.asyncio, "sleep", sleep)
    monkeypatch.setattr(worker, "mark_failed", mark_failed)
    producer = AsyncMock()

    await worker.handle_message(message, producer, None)

    assert process_event.await_count == 2
    sleep.assert_awaited_once()
    topic, body = producer.send_and_wait.call_args.args
    dlq = json.loads(body)
    assert topic == worker.DLQ_TOPIC
    assert producer.send_and_wait.call_args.kwargs["key"] == message.key
    assert dlq["original_message"] == message.value.decode()
    assert dlq["error_type"] == "PermanentModerationError"
    assert dlq["error_message"] == "stop"
    assert dlq["attempts"] == 2
    assert dlq["failed_at"]
    assert (dlq["topic"], dlq["partition"], dlq["offset"]) == (
        message.topic, message.partition, message.offset,
    )
    mark_failed.assert_awaited_once()


@pytest.mark.integration
async def test_invalid_event_id_marks_task_failed_and_invalidates_cache(
    connection, item_id,
):
    task_id, message = await make_message(connection, item_id)
    payload = json.loads(message.value)
    payload["event_id"] = []
    message.value = json.dumps(payload).encode()
    producer = AsyncMock()
    cache = AsyncMock()

    await worker.handle_message(message, producer, SingleConnectionPool(connection), cache)

    assert json.loads(producer.send_and_wait.call_args.args[1])["attempts"] == 1
    assert await connection.fetchval(
        "SELECT status FROM moderation_results WHERE id = $1", task_id,
    ) == "failed"
    cache.delete.assert_awaited_once_with(task_id)


@pytest.mark.integration
async def test_naive_created_at_goes_to_dlq_before_model_runs(connection, item_id, monkeypatch):
    task_id, message = await make_message(connection, item_id)
    payload = json.loads(message.value)
    payload["created_at"] = "2026-01-01T00:00:00"
    message.value = json.dumps(payload).encode()
    predictor = Mock(wraps=moderation_service.predict_violation)
    monkeypatch.setattr(moderation_service, "predict_violation", predictor)
    producer = AsyncMock()

    await worker.handle_message(message, producer, SingleConnectionPool(connection))

    predictor.assert_not_called()
    dlq = json.loads(producer.send_and_wait.call_args.args[1])
    assert dlq["error_type"] == "PermanentModerationError"
    assert dlq["attempts"] == 1
    assert await connection.fetchval(
        "SELECT status FROM moderation_results WHERE id = $1", task_id,
    ) == "failed"


async def test_shutdown_finishes_current_message_and_commits(monkeypatch):
    shutdown = worker.asyncio.Event()
    message = SimpleNamespace(offset=7)
    producer = SimpleNamespace(start=AsyncMock(), stop=AsyncMock())
    consumer = SimpleNamespace(
        start=AsyncMock(), stop=AsyncMock(), commit=AsyncMock(),
        getmany=AsyncMock(return_value={None: [message]}),
    )
    pool = SimpleNamespace(close=AsyncMock())
    redis_client = SimpleNamespace(aclose=AsyncMock())
    monkeypatch.setattr(worker, "create_producer", lambda: producer)
    monkeypatch.setattr(worker, "create_moderation_consumer", lambda topic: consumer)
    monkeypatch.setattr(worker, "create_worker_pool", AsyncMock(return_value=pool))
    monkeypatch.setattr(worker, "create_redis_client", lambda: redis_client)

    async def finish_message(*args):
        shutdown.set()

    monkeypatch.setattr(worker, "handle_message", finish_message)

    await worker.run_worker(shutdown)

    consumer.getmany.assert_awaited_once()
    consumer.commit.assert_awaited_once()
    consumer.stop.assert_awaited_once()
    producer.stop.assert_awaited_once()
    pool.close.assert_awaited_once()
    redis_client.aclose.assert_awaited_once()
