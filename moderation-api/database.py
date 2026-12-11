import logging
import os
from collections.abc import AsyncIterator

import asyncpg
from fastapi import HTTPException

logger = logging.getLogger(__name__)


def connection_options() -> dict[str, str | int]:
    return {
        "host": os.getenv("POSTGRES_HOST", "localhost"),
        "port": int(os.getenv("POSTGRES_PORT", "5435")),
        "database": os.getenv("POSTGRES_DB", "hw"),
        "user": os.getenv("POSTGRES_USER", "postgres"),
        "password": os.getenv("POSTGRES_PASSWORD", "postgres"),
    }


async def connect_db() -> asyncpg.Connection:
    return await asyncpg.connect(**connection_options())


async def get_connection() -> AsyncIterator[asyncpg.Connection]:
    try:
        connection = await connect_db()
    except (OSError, asyncpg.PostgresError) as exc:
        logger.exception("Ошибка подключения к PostgreSQL")
        raise HTTPException(status_code=500, detail="Internal server error") from exc
    try:
        yield connection
    finally:
        await connection.close()
