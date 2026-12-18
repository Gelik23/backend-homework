import asyncio
import logging
import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import asyncpg
from fastapi import HTTPException
from metrics import DB_POOL_IN_USE, DB_POOL_TIMEOUTS

logger = logging.getLogger(__name__)
POOL_ACQUIRE_TIMEOUT_S = 0.2
_pool: asyncpg.Pool | None = None
_pool_loop: asyncio.AbstractEventLoop | None = None
_pool_lock = asyncio.Lock()


class DatabaseUnavailable(Exception):
    pass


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


async def get_pool() -> asyncpg.Pool:
    global _pool, _pool_loop
    loop = asyncio.get_running_loop()
    if _pool is None or _pool_loop is not loop:
        async with _pool_lock:
            if _pool is None or _pool_loop is not loop:
                try:
                    _pool = await asyncio.wait_for(
                        asyncpg.create_pool(min_size=0, max_size=10, **connection_options()),
                        timeout=1,
                    )
                    _pool_loop = loop
                except (OSError, asyncpg.PostgresError, asyncpg.InterfaceError, TimeoutError) as exc:
                    raise DatabaseUnavailable("PostgreSQL connection failed") from exc
    return _pool


async def close_pool() -> None:
    global _pool, _pool_loop
    if _pool is not None and _pool_loop is asyncio.get_running_loop():
        await _pool.close()
        _pool = None
        _pool_loop = None


@asynccontextmanager
async def acquire_connection() -> AsyncIterator[asyncpg.Connection]:
    pool = None
    try:
        pool = await get_pool()
        async with pool.acquire(timeout=POOL_ACQUIRE_TIMEOUT_S) as connection:
            if hasattr(pool, "get_size"):
                DB_POOL_IN_USE.set(pool.get_size() - pool.get_idle_size())
            yield connection
    except TimeoutError as exc:
        DB_POOL_TIMEOUTS.inc()
        raise DatabaseUnavailable("PostgreSQL pool acquisition timed out") from exc
    except (OSError, asyncpg.PostgresError, asyncpg.InterfaceError) as exc:
        raise DatabaseUnavailable("PostgreSQL connection or pool unavailable") from exc
    finally:
        if pool is not None and hasattr(pool, "get_size"):
            DB_POOL_IN_USE.set(pool.get_size() - pool.get_idle_size())


async def get_connection() -> AsyncIterator[asyncpg.Connection]:
    try:
        async with acquire_connection() as connection:
            yield connection
    except DatabaseUnavailable as exc:
        logger.warning("PostgreSQL unavailable: %s", exc)
        raise HTTPException(status_code=503, detail="PostgreSQL is unavailable") from exc
