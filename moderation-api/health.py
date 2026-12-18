"""Readiness probes with bounded dependency checks."""

import asyncio
import logging

from redis.exceptions import RedisError

from cache_storage import get_redis_client
from database import DatabaseUnavailable, acquire_connection

logger = logging.getLogger(__name__)


async def check_postgres() -> bool:
    try:
        async with acquire_connection() as connection:
            return await asyncio.wait_for(connection.fetchval("SELECT 1"), 0.3) == 1
    except (DatabaseUnavailable, TimeoutError, OSError):
        logger.warning("PostgreSQL readiness check failed")
        return False


async def check_redis() -> bool:
    try:
        return bool(await get_redis_client().ping())
    except (RedisError, OSError, TimeoutError):
        logger.warning("Redis readiness check failed")
        return False
