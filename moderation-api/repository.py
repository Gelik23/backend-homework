import asyncpg
import json
import logging
from uuid import uuid4

from redis.exceptions import RedisError

from cache_storage import ModerationResultCache
from database import connect_db
from schemas import Advertisement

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
            payload = {
                "event_id": str(event_id),
                "task_id": row["id"],
                "item_id": item_id,
                "created_at": row["created_at"].isoformat(),
            }
            await self._connection.execute(
                "INSERT INTO outbox (event_id, topic, key, payload) "
                "VALUES ($1, $2, $3, $4::jsonb)",
                event_id, "moderation.requests", str(item_id), json.dumps(payload),
            )
            return row["id"]

    async def get(self, task_id: int) -> dict | None:
        if self._cache is not None:
            try:
                cached = await self._cache.get(task_id)
                if cached is not None:
                    return cached
            except RedisError:
                logger.warning("Redis unavailable while reading task %s", task_id)

        owns_connection = self._connection is None
        connection = self._connection or await connect_db()
        try:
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
                return result
        finally:
            if owns_connection:
                await connection.close()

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
            # Redis failure aborts this transaction, preserving consistency.
            if self._cache is not None:
                await self._cache.delete_many(task_ids)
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
                await self._cache.delete_many(task_ids)
        return True
