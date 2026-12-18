import asyncio
import json
import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from httpx import ASGITransport, AsyncClient
from prometheus_client import REGISTRY

import service
from cache_storage import get_result_cache
from jobs import moderation_worker as worker
from logging_config import JSONFormatter
from main import app
from routers.simple_predict import get_prediction_repository
from schemas import Advertisement
from trace_context import TRACE_ID, current_trace_id


def sample(name):
    return REGISTRY.get_sample_value(name) or 0


def advertisement():
    return Advertisement(
        seller_id=12, is_verified_seller=False, item_id=42,
        name="Lamp", description="Lamp", category=3, images_qty=0,
    )


@pytest.mark.anyio
@pytest.mark.parametrize("route", ("predict", "simple_predict"))
async def test_bulkhead_rejects_and_releases_slot(route, monkeypatch):
    monkeypatch.setenv("MODEL_MAX_CONCURRENCY", "1")
    monkeypatch.setenv("MODEL_QUEUE_TIMEOUT_S", "0.01")
    entered, finish = asyncio.Event(), asyncio.Event()

    async def blocked_model():
        entered.set()
        await finish.wait()

    monkeypatch.setattr(service, "model_delay", blocked_model)
    app.dependency_overrides[get_result_cache] = lambda: None
    repository = SimpleNamespace(get_for_prediction=AsyncMock(return_value=advertisement()))
    app.dependency_overrides[get_prediction_repository] = lambda: repository
    before_rejected = sample("model_rejected_total")
    before_in_flight = sample("model_in_flight")
    try:
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            if route == "predict":
                send = lambda: client.post("/predict", json=advertisement().model_dump())
            else:
                send = lambda: client.post("/simple_predict?item_id=42")
            first = asyncio.create_task(send())
            await asyncio.wait_for(entered.wait(), 1)
            assert sample("model_in_flight") == before_in_flight + 1
            rejected = await send()
            assert rejected.status_code == 503
            assert rejected.headers["Retry-After"] == "1"
            assert sample("model_rejected_total") - before_rejected == 1
            if route == "simple_predict":
                assert repository.get_for_prediction.await_count == 1
            finish.set()
            assert (await first).status_code == 200
    finally:
        finish.set()
        app.dependency_overrides.pop(get_result_cache, None)
        app.dependency_overrides.pop(get_prediction_repository, None)
    assert sample("model_in_flight") == before_in_flight


@pytest.mark.anyio
async def test_request_id_is_echoed_or_generated():
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        supplied = await client.get("/health/live", headers={"X-Request-ID": "bonus-trace-123"})
        generated = await client.get("/health/live")
    assert supplied.headers["X-Request-ID"] == "bonus-trace-123"
    assert generated.headers["X-Request-ID"]
    assert generated.headers["X-Request-ID"] != "bonus-trace-123"


@pytest.mark.integration
@pytest.mark.anyio
async def test_trace_id_is_saved_in_outbox(db_client, connection, item_id):
    response = await db_client.post(
        "/async_predict", json={"item_id": item_id},
        headers={"X-Request-ID": "bonus-outbox-123"},
    )
    assert response.status_code == 202
    assert response.headers["X-Request-ID"] == "bonus-outbox-123"
    row = await connection.fetchrow(
        "SELECT trace_id, payload FROM outbox "
        "WHERE (payload->>'task_id')::int = $1", response.json()["task_id"],
    )
    assert row["trace_id"] == "bonus-outbox-123"
    assert json.loads(row["payload"])["trace_id"] == "bonus-outbox-123"


@pytest.mark.anyio
async def test_worker_reads_kafka_trace_header(monkeypatch):
    message = SimpleNamespace(
        value=json.dumps({
            "event_id": "1a506b86-074f-45bf-b903-04c3b4fe86db",
            "task_id": 4, "item_id": 42,
            "created_at": "2026-01-01T00:00:00+00:00",
            "trace_id": "payload-id",
        }).encode(),
        headers=[("trace_id", b"kafka-header-id")],
        key=b"42", topic=worker.REQUEST_TOPIC, partition=0, offset=1,
    )

    async def process(_pool, _payload, _cache):
        assert current_trace_id() == "kafka-header-id"
        return True

    monkeypatch.setattr(worker, "process_event", process)
    await worker.handle_message(message, AsyncMock(), None)
    assert current_trace_id() == "-"


def test_json_log_line_contains_trace_id():
    token = TRACE_ID.set("json-test-id")
    try:
        record = logging.LogRecord("worker", logging.INFO, __file__, 1, "processed", (), None)
        entry = json.loads(JSONFormatter().format(record))
    finally:
        TRACE_ID.reset(token)
    assert entry["trace_id"] == "json-test-id"
    assert entry["message"] == "processed"
