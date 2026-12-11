"""Redis storage for persisted moderation results."""

import json
import os
from collections.abc import AsyncIterator

import redis.asyncio as redis


class ModerationResultCache:
    # Pending status changes soon, so its five-second TTL limits stale reads if
    # Redis invalidation fails while a worker updates PostgreSQL.
    PENDING_TTL_SECONDS = 5
    # Terminal results normally stay fixed. One hour limits memory use and
    # bounds the lifetime of stale data if cache and database ever diverge.
    TERMINAL_TTL_SECONDS = 3600

    def __init__(self, client: redis.Redis, prefix: str = "moderation:result:") -> None:
        self.client = client
        self.prefix = prefix

    def key(self, task_id: int) -> str:
        return f"{self.prefix}{task_id}"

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


async def get_result_cache() -> AsyncIterator[ModerationResultCache]:
    async with redis.Redis.from_url(
        redis_url(), decode_responses=True, socket_connect_timeout=1, socket_timeout=1,
    ) as client:
        yield ModerationResultCache(client)
