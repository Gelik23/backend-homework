from contextlib import asynccontextmanager
from unittest.mock import AsyncMock

import pytest
from fastapi import HTTPException

import database

pytestmark = pytest.mark.anyio


async def test_connection_returns_to_pool(monkeypatch):
    connection = AsyncMock()
    events = []

    class Pool:
        @asynccontextmanager
        async def acquire(self, *, timeout):
            assert timeout == database.POOL_ACQUIRE_TIMEOUT_S
            events.append("acquired")
            try:
                yield connection
            finally:
                events.append("released")

    monkeypatch.setattr(database, "get_pool", AsyncMock(return_value=Pool()))
    dependency = database.get_connection()
    assert await anext(dependency) is connection
    await dependency.aclose()
    assert events == ["acquired", "released"]
    connection.close.assert_not_awaited()


async def test_connection_released_after_handler_failure(monkeypatch):
    connection = AsyncMock()
    events = []

    class Pool:
        @asynccontextmanager
        async def acquire(self, *, timeout):
            try:
                yield connection
            finally:
                events.append("released")

    monkeypatch.setattr(database, "get_pool", AsyncMock(return_value=Pool()))
    dependency = database.get_connection()
    await anext(dependency)
    with pytest.raises(RuntimeError):
        await dependency.athrow(RuntimeError("Service failure"))
    assert events == ["released"]


async def test_pool_acquire_timeout_returns_503(monkeypatch):
    class BusyPool:
        @asynccontextmanager
        async def acquire(self, *, timeout):
            raise TimeoutError("pool exhausted")
            yield

    monkeypatch.setattr(database, "get_pool", AsyncMock(return_value=BusyPool()))
    with pytest.raises(HTTPException) as exc:
        await anext(database.get_connection())
    assert exc.value.status_code == 503
    assert exc.value.detail == "PostgreSQL is unavailable"
