import asyncpg
import pytest
from httpx import ASGITransport, AsyncClient
from unittest.mock import AsyncMock

import service
from cache_storage import get_result_cache
from database import get_connection
from main import app
from repository import AdvertisementRepository, UserRepository
from routers.simple_predict import get_prediction_repository
from routers.async_predict import get_result_repository
from repository import ModerationTaskRepository


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture(autouse=True)
def no_model_delay(monkeypatch):
    monkeypatch.setattr(service, "model_delay", AsyncMock())


@pytest.fixture
async def connection():
    connection = await asyncpg.connect(
        host="localhost", port=5435, database="hw",
        user="postgres", password="postgres",
    )
    transaction = connection.transaction()
    await transaction.start()
    try:
        yield connection
    finally:
        await transaction.rollback()
        await connection.close()


@pytest.fixture
async def db_client(connection):
    async def override_connection():
        yield connection

    app.dependency_overrides[get_connection] = override_connection
    app.dependency_overrides[get_result_repository] = lambda: ModerationTaskRepository(connection)
    app.dependency_overrides[get_result_cache] = lambda: None
    app.dependency_overrides[get_prediction_repository] = lambda: AdvertisementRepository(connection)
    try:
        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test",
        ) as client:
            yield client
    finally:
        app.dependency_overrides.pop(get_connection, None)
        app.dependency_overrides.pop(get_result_repository, None)
        app.dependency_overrides.pop(get_result_cache, None)
        app.dependency_overrides.pop(get_prediction_repository, None)


@pytest.fixture
async def seller_id(connection):
    return await UserRepository(connection).create("Анна", "Иванова", False, 0)


@pytest.fixture
async def item_id(connection, seller_id):
    return await AdvertisementRepository(connection).create(
        seller_id, "Лампа", "Рабочая лампа", 3, 0,
    )
