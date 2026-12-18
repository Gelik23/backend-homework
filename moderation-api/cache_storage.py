"""Redis storage for persisted moderation results."""

import json
import logging
import os
import threading

import redis.asyncio as redis
from redis.exceptions import RedisError

logger = logging.getLogger(__name__)
_client: redis.Redis | None = None
_client_lock = threading.Lock()


class ModerationResultCache:
    # Pending status changes soon, so its five-second TTL limits stale reads if
    # Redis invalidation fails while a worker updates PostgreSQL.
    PENDING_TTL_SECONDS = 5
    # Terminal results normally stay fixed. One hour limits memory use and
    # bounds the lifetime of stale data if cache and database ever diverge.
    TERMINAL_TTL_SECONDS = 3600
    # A prediction is cheap to recompute and may become obsolete when an ad is
    # edited; five minutes limit staleness if explicit invalidation cannot run.
    PREDICTION_TTL_SECONDS = 300

    def __init__(self, client: redis.Redis, prefix: str = "moderation:result:") -> None:
        self.client = client
        self.prefix = prefix

    def key(self, task_id: int) -> str:
        return f"{self.prefix}{task_id}"

    def prediction_key(self, item_id: int) -> str:
        return f"moderation:prediction:{item_id}"

    async def get_prediction(self, item_id: int) -> bool | None:
        raw = await self.client.get(self.prediction_key(item_id))
        return None if raw is None else raw == "1"

    async def set_prediction(self, item_id: int, result: bool) -> None:
        ttl = int(os.getenv("PREDICTION_CACHE_TTL_S", str(self.PREDICTION_TTL_SECONDS)))
        if ttl <= 0:
            raise ValueError("PREDICTION_CACHE_TTL_S must be positive")
        await self.client.set(
            self.prediction_key(item_id), "1" if result else "0",
            ex=ttl,
        )

    async def delete_prediction(self, item_id: int) -> None:
        await self.client.delete(self.prediction_key(item_id))

    async def get(self, task_id: int) -> dict | None:
        raw = await self.client.get(self.key(task_id))
        return json.loads(raw) if raw is not None else None

    async def set(self, task_id: int, result: dict) -> None:
        ttl = (self.PENDING_TTL_SECONDS if result["status"] == "pending"
               else self.TERMINAL_TTL_SECONDS)
        await self.client.set(
            self.key(task_id), json.dumps(result), ex=ttl,
        )

    async def delete(self, task_id: int) -> None:
        await self.client.delete(self.key(task_id))

    async def delete_many(self, task_ids: list[int]) -> None:
        if task_ids:
            await self.client.delete(*(self.key(task_id) for task_id in task_ids))


def redis_url() -> str:
    return os.getenv("REDIS_URL", "redis://localhost:6379/0")


def get_redis_client() -> redis.Redis:
    global _client
    if _client is None:
        with _client_lock:
            if _client is None:
                _client = redis.Redis.from_url(
                    redis_url(), decode_responses=True,
                    socket_connect_timeout=0.15, socket_timeout=0.15,
                )
    return _client


def get_result_cache() -> ModerationResultCache:
    return ModerationResultCache(get_redis_client())


async def close_redis_client() -> None:
    global _client
    if _client is not None:
        try:
            await _client.aclose()
        except (RedisError, OSError):
            logger.warning("Redis client could not be closed cleanly")
        _client = None
