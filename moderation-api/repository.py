import asyncpg
import json
import logging
from uuid import uuid4

from redis.exceptions import RedisError

from cache_storage import ModerationResultCache
from database import acquire_connection
from metrics import CACHE_REQUESTS
from schemas import Advertisement
from trace_context import current_trace_id

logger = logging.getLogger(__name__)

class ModerationPolicyRepository:
    _MIN_IMAGES = {True: 0, False: 1}

    def get_min_images(self, is_verified_seller: bool) -> int:
        return self._MIN_IMAGES[is_verified_seller]


class UserRepository:
    def __init__(self, connection: asyncpg.Connection) -> None:
        self._connection = connection

    async def create(
        self, first_name: str, last_name: str,
        is_verified: bool, violations_qty: int,
    ) -> int:
        return await self._connection.fetchval(
            """
            INSERT INTO users (first_name, last_name, is_verified, violations_qty)
            VALUES ($1, $2, $3, $4)
            RETURNING id
            """,
            first_name, last_name, is_verified, violations_qty,
        )


class AdvertisementRepository:
    def __init__(self, connection: asyncpg.Connection) -> None:
        self._connection = connection

    async def create(
        self, seller_id: int, name: str, description: str,
        category: int, images_qty: int,
    ) -> int:
        return await self._connection.fetchval(
            """
            INSERT INTO advertisements
                (seller_id, name, description, category, images_qty)
            VALUES ($1, $2, $3, $4, $5)
            RETURNING id
            """,
            seller_id, name, description, category, images_qty,
        )

    async def get_for_prediction(self, item_id: int) -> Advertisement | None:
        row = await self._connection.fetchrow(
            """
            SELECT a.id AS item_id, a.seller_id, u.is_verified AS is_verified_seller,
                   a.name, a.description, a.category, a.images_qty
            FROM advertisements AS a
            JOIN users AS u ON u.id = a.seller_id
            WHERE a.id = $1 AND NOT a.is_closed
            """,
            item_id,
        )
        return Advertisement(**dict(row)) if row is not None else None

    async def cache_prediction_if_open(
        self, item_id: int, result: bool, cache: ModerationResultCache,
    ) -> bool:
        async with self._connection.transaction():
            # /close takes FOR UPDATE on this row. Hold FOR SHARE until the
            # Redis write finishes so closing cannot delete before a late fill.
            exists = await self._connection.fetchval(
                "SELECT 1 FROM advertisements "
                "WHERE id = $1 AND NOT is_closed FOR SHARE", item_id,
            )
            if exists is None:
                return False
            await cache.set_prediction(item_id, result)
            return True


class PooledAdvertisementRepository:
    """Fetches the row and releases the pool slot before the model runs."""

    async def get_for_prediction(self, item_id: int) -> Advertisement | None:
        async with acquire_connection() as connection:
            return await AdvertisementRepository(connection).get_for_prediction(item_id)

    async def cache_prediction_if_open(
        self, item_id: int, result: bool, cache: ModerationResultCache,
    ) -> bool:
        async with acquire_connection() as connection:
            return await AdvertisementRepository(connection).cache_prediction_if_open(
                item_id, result, cache,
            )


class ModerationTaskRepository:
    def __init__(
        self, connection: asyncpg.Connection | None = None,
        cache: ModerationResultCache | None = None,
    ) -> None:
        self._connection = connection
        self._cache = cache

    async def create(self, item_id: int) -> int | None:
        if self._connection is None:
            raise RuntimeError("Creating a task requires a database connection")
        async with self._connection.transaction():
            exists = await self._connection.fetchval(
                "SELECT 1 FROM advertisements WHERE id = $1 AND NOT is_closed FOR UPDATE",
                item_id,
            )
            if exists is None:
                return None
            row = await self._connection.fetchrow(
                "INSERT INTO moderation_results (item_id) VALUES ($1) "
                "RETURNING id, created_at",
                item_id,
            )
            event_id = uuid4()
            trace_id = current_trace_id()
            payload = {
                "event_id": str(event_id),
                "task_id": row["id"],
                "item_id": item_id,
                "created_at": row["created_at"].isoformat(),
                "trace_id": trace_id,
            }
            await self._connection.execute(
                "INSERT INTO outbox (event_id, topic, key, payload, trace_id) "
                "VALUES ($1, $2, $3, $4::jsonb, $5)",
                event_id, "moderation.requests", str(item_id), json.dumps(payload), trace_id,
            )
            return row["id"]

    async def get(self, task_id: int) -> dict | None:
        if self._cache is not None:
            try:
                cached = await self._cache.get(task_id)
                if cached is not None:
                    CACHE_REQUESTS.labels("hit").inc()
                    return cached
                CACHE_REQUESTS.labels("miss").inc()
            except RedisError:
                logger.warning("Redis unavailable while reading task %s", task_id)
                CACHE_REQUESTS.labels("error").inc()

        if self._connection is None:
            async with acquire_connection() as connection:
                return await self._get_from_database(task_id, connection)
        return await self._get_from_database(task_id, self._connection)

    async def _get_from_database(self, task_id: int, connection: asyncpg.Connection) -> dict | None:
        if self._cache is None:
            row = await connection.fetchrow(
                "SELECT id AS task_id, status, is_violation, error_message "
                "FROM moderation_results WHERE id = $1", task_id,
            )
            return dict(row) if row is not None else None

        async with connection.transaction():
            # Hold the row lock until the cache write finishes. A worker or
            # /close then cannot invalidate before this read fills Redis.
            row = await connection.fetchrow(
                "SELECT id AS task_id, status, is_violation, error_message "
                "FROM moderation_results WHERE id = $1 FOR SHARE", task_id,
            )
            result = dict(row) if row is not None else None
            if result is not None:
                try:
                    await self._cache.set(task_id, result)
                except RedisError:
                    logger.warning("Redis unavailable while caching task %s", task_id)
                    CACHE_REQUESTS.labels("error").inc()
            return result

    async def close_advertisement(self, item_id: int) -> bool:
        if self._connection is None:
            raise RuntimeError("Closing an advertisement requires a database connection")
        async with self._connection.transaction():
            exists = await self._connection.fetchval(
                "SELECT 1 FROM advertisements WHERE id = $1 FOR UPDATE", item_id,
            )
            if exists is None:
                return False
            task_ids = [row["id"] for row in await self._connection.fetch(
                "SELECT id FROM moderation_results WHERE item_id = $1", item_id,
            )]
            if self._cache is not None:
                try:
                    await self._cache.delete_many(task_ids)
                    await self._cache.delete_prediction(item_id)
                except RedisError:
                    logger.warning("Redis unavailable while closing advertisement %s", item_id)
                    CACHE_REQUESTS.labels("error").inc()
            await self._connection.execute(
                "UPDATE advertisements SET is_closed = true WHERE id = $1", item_id,
            )
            await self._connection.execute(
                "DELETE FROM moderation_results WHERE item_id = $1", item_id,
            )
            # A reader that held a result row lock may have filled Redis after
            # the first deletion. DELETE waits for it, then this deletion clears
            # the last old value before PostgreSQL commits.
            if self._cache is not None:
                try:
                    await self._cache.delete_many(task_ids)
                    await self._cache.delete_prediction(item_id)
                except RedisError:
                    logger.warning("Redis unavailable while closing advertisement %s", item_id)
                    CACHE_REQUESTS.labels("error").inc()
        return True
