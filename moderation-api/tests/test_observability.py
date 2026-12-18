import asyncio
import os
import subprocess
import sys
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi.testclient import TestClient
from prometheus_client import REGISTRY
from redis.exceptions import ConnectionError

import main
import database
import repository
import service
from cache_storage import get_result_cache
from jobs import moderation_worker as worker
from jobs import outbox_relay
from main import app
from repository import ModerationTaskRepository
from routers.async_predict import get_result_repository
from routers.simple_predict import get_prediction_repository
from schemas import Advertisement


def sample(name, labels=None):
    return REGISTRY.get_sample_value(name, labels=labels or {}) or 0


@pytest.mark.parametrize("access_log", [False, True])
def test_uvicorn_access_log_setting_is_preserved(tmp_path, access_log):
    code = (
        "import logging, uvicorn; "
        f"uvicorn.Config('main:app', access_log={access_log}).configure_logging(); "
        "from logging_config import configure_logging; "
        "configure_logging('api'); "
        "logging.getLogger('uvicorn.access').info('access test')"
    )
    subprocess.run(
        [sys.executable, "-c", code], check=True,
        env={**os.environ, "LOG_DIR": str(tmp_path)},
    )
    assert ("access test" in (tmp_path / "api.jsonl").read_text()) is access_log


def advertisement():
    return Advertisement(
        seller_id=12, is_verified_seller=False, item_id=42,
        name="Lamp", description="Lamp", category=3, images_qty=0,
    )


def test_http_metrics_use_route_template_and_unmatched_path():
    app.dependency_overrides[get_result_repository] = lambda: SimpleNamespace(get=AsyncMock(return_value=None))
    labels = {"method": "GET", "path": "/moderation_result/{task_id}", "status": "404"}
    before_route = sample("http_requests_total", labels)
    unmatched = {"method": "GET", "path": "unmatched", "status": "404"}
    before_unmatched = sample("http_requests_total", unmatched)
    try:
        with TestClient(app) as client:
            assert client.get("/moderation_result/1").status_code == 404
            assert client.get("/moderation_result/2").status_code == 404
            assert client.get("/missing-route").status_code == 404
    finally:
        app.dependency_overrides.pop(get_result_repository, None)
    assert sample("http_requests_total", labels) - before_route == 2
    assert sample("http_requests_total", unmatched) - before_unmatched == 1


def test_uncaught_error_counts_500_and_releases_in_flight():
    async def crash():
        raise RuntimeError("boom")

    app.add_api_route("/_metrics_test_crash", crash, methods=["GET"])
    labels = {"method": "GET", "path": "/_metrics_test_crash", "status": "500"}
    before = sample("http_requests_total", labels)
    in_flight = sample("http_in_flight_requests")
    try:
        with TestClient(app, raise_server_exceptions=False) as client:
            assert client.get("/_metrics_test_crash").status_code == 500
    finally:
        app.router.routes.pop()
    assert sample("http_requests_total", labels) - before == 1
    assert sample("http_in_flight_requests") == in_flight


def test_model_timeout_returns_503_and_counts_timeout(monkeypatch):
    async def slow_model():
        await asyncio.sleep(0.03)

    monkeypatch.setattr(service, "model_delay", slow_model)
    monkeypatch.setenv("MODEL_TIMEOUT_S", "0.001")
    before = sample("model_predictions_total", {"result": "timeout"})
    with TestClient(app) as client:
        response = client.post("/predict", json=advertisement().model_dump())
    assert response.status_code == 503
    assert "/async_predict" in response.json()["detail"]
    assert sample("model_predictions_total", {"result": "timeout"}) - before == 1


def test_redis_failure_does_not_break_simple_predict(monkeypatch):
    cache = SimpleNamespace(
        get_prediction=AsyncMock(side_effect=ConnectionError("offline")),
        set_prediction=AsyncMock(side_effect=ConnectionError("offline")),
    )
    repository_mock = SimpleNamespace(
        get_for_prediction=AsyncMock(return_value=advertisement()),
        cache_prediction_if_open=AsyncMock(side_effect=ConnectionError("offline")),
    )
    app.dependency_overrides[get_result_cache] = lambda: cache
    app.dependency_overrides[get_prediction_repository] = lambda: repository_mock
    before = sample("cache_requests_total", {"result": "error"})
    try:
        with TestClient(app) as client:
            response = client.post("/simple_predict?item_id=42")
    finally:
        app.dependency_overrides.pop(get_result_cache, None)
        app.dependency_overrides.pop(get_prediction_repository, None)
    assert response.status_code == 200
    assert response.json() is True
    repository_mock.get_for_prediction.assert_awaited_once_with(42)
    assert sample("cache_requests_total", {"result": "error"}) - before == 2


def test_simple_predict_returns_503_when_pool_is_exhausted(monkeypatch):
    class BusyPool:
        @asynccontextmanager
        async def acquire(self, *, timeout):
            assert timeout == database.POOL_ACQUIRE_TIMEOUT_S
            raise TimeoutError("pool exhausted")
            yield

    monkeypatch.setattr(database, "get_pool", AsyncMock(return_value=BusyPool()))
    app.dependency_overrides[get_result_cache] = lambda: None
    try:
        with TestClient(app) as client:
            response = client.post("/simple_predict?item_id=42")
    finally:
        app.dependency_overrides.pop(get_result_cache, None)
    assert response.status_code == 503
    assert response.json()["detail"] == "PostgreSQL is unavailable"


def test_result_cache_miss_returns_503_when_database_is_unavailable():
    unavailable = SimpleNamespace(get=AsyncMock(side_effect=database.DatabaseUnavailable()))
    app.dependency_overrides[get_result_repository] = lambda: unavailable
    try:
        with TestClient(app) as client:
            response = client.get("/moderation_result/42")
    finally:
        app.dependency_overrides.pop(get_result_repository, None)
    assert response.status_code == 503


@pytest.mark.parametrize(
    ("postgres_ok", "redis_ok", "expected_code", "expected_status"),
    [(True, True, 200, "ok"), (False, True, 503, "unavailable"),
     (True, False, 200, "degraded"), (False, False, 503, "unavailable")],
)
def test_health_checks(monkeypatch, postgres_ok, redis_ok, expected_code, expected_status):
    pg = AsyncMock(return_value=postgres_ok)
    redis = AsyncMock(return_value=redis_ok)
    monkeypatch.setattr(main, "check_postgres", pg)
    monkeypatch.setattr(main, "check_redis", redis)
    ready_labels = {"method": "GET", "path": "/health/ready", "status": str(expected_code)}
    before_ready = sample("http_requests_total", ready_labels)
    with TestClient(app) as client:
        assert client.get("/health/live").status_code == 200
        response = client.get("/health/ready")
    assert response.status_code == expected_code
    assert response.json()["status"] == expected_status
    assert sample("http_requests_total", ready_labels) == before_ready
    pg.assert_awaited_once()
    redis.assert_awaited_once()


@pytest.mark.anyio
async def test_worker_retry_and_dlq_metrics(monkeypatch):
    sleep = AsyncMock()
    monkeypatch.setattr(worker.asyncio, "sleep", sleep)
    operation = AsyncMock(side_effect=[worker.TemporaryModerationError("retry"), True])
    before_retries = sample("moderation_retries_total")
    assert await worker.handle_with_retry(operation) == (True, 2)
    assert sample("moderation_retries_total") - before_retries == 1

    message = SimpleNamespace(
        value=b"not-json", key=b"42", topic=worker.REQUEST_TOPIC, partition=0, offset=1,
    )
    before_dlq = sample("moderation_dlq_total")
    before_failed = sample("moderation_messages_total", {"status": "failed"})
    await worker.handle_message(message, AsyncMock(), None)
    assert sample("moderation_dlq_total") - before_dlq == 1
    assert sample("moderation_messages_total", {"status": "failed"}) - before_failed == 1


@pytest.mark.integration
@pytest.mark.anyio
async def test_failed_task_records_end_to_end_duration(connection, item_id):
    task_id = await ModerationTaskRepository(connection).create(item_id)

    @asynccontextmanager
    async def acquire():
        yield connection

    pool = SimpleNamespace(acquire=acquire)
    before = sample("moderation_task_e2e_seconds_count")
    await worker.mark_failed(pool, None, task_id, worker.PermanentModerationError("invalid"))
    assert await connection.fetchval(
        "SELECT status FROM moderation_results WHERE id = $1", task_id,
    ) == "failed"
    assert sample("moderation_task_e2e_seconds_count") - before == 1


@pytest.mark.anyio
async def test_relay_reports_outbox_count_and_oldest_age():
    connection = SimpleNamespace(fetchrow=AsyncMock(return_value={
        "total": 3, "oldest_age": 42.5,
    }))
    await outbox_relay.refresh_outbox_metrics(connection)
    assert sample("outbox_unpublished") == 3
    assert sample("outbox_oldest_unpublished_age_seconds") == 42.5


@pytest.mark.anyio
async def test_model_runs_after_pool_connection_is_released(monkeypatch):
    held = False
    connection = AsyncMock()
    connection.fetchrow.return_value = advertisement().model_dump()

    @asynccontextmanager
    async def acquire():
        nonlocal held
        held = True
        try:
            yield connection
        finally:
            held = False

    async def model(_advertisement):
        assert held is False
        return True

    monkeypatch.setattr(repository, "acquire_connection", acquire)
    prediction = service.SimplePredictionService(
        repository.PooledAdvertisementRepository(),
        SimpleNamespace(predict_violation_with_delay=model),
    )
    assert await prediction.predict_violation(42) is True
    assert held is False
