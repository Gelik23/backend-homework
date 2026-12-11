import asyncpg
import json
from uuid import uuid4

from schemas import Advertisement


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
            WHERE a.id = $1
            """,
            item_id,
        )
        return Advertisement(**dict(row)) if row is not None else None


class ModerationTaskRepository:
    def __init__(self, connection: asyncpg.Connection) -> None:
        self._connection = connection

    async def create(self, item_id: int) -> int | None:
        async with self._connection.transaction():
            exists = await self._connection.fetchval(
                "SELECT 1 FROM advertisements WHERE id = $1 FOR KEY SHARE", item_id,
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
        row = await self._connection.fetchrow(
            "SELECT id AS task_id, status, is_violation, error_message "
            "FROM moderation_results WHERE id = $1",
            task_id,
        )
        return dict(row) if row is not None else None
