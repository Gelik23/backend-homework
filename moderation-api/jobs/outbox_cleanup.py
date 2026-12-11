"""Remove old published events while holding a PostgreSQL session lock."""

import asyncio
import logging

import asyncpg

from database import connect_db

logger = logging.getLogger(__name__)
LOCK_KEY = 0x4D4F44434C45414E  # Stable key shared by every cleanup process.


async def cleanup(connection: asyncpg.Connection | None = None) -> tuple[int, int] | None:
    owns_connection = connection is None
    if connection is None:
        connection = await connect_db()
    locked = False
    try:
        locked = await connection.fetchval("SELECT pg_try_advisory_lock($1)", LOCK_KEY)
        if not locked:
            logger.info("Outbox cleanup is already running")
            return None

        async with connection.transaction():
            outbox_rows = await connection.fetchval(
                "WITH deleted AS ("
                "  DELETE FROM outbox WHERE published_at < now() - interval '1 day' "
                "  RETURNING 1"
                ") SELECT count(*) FROM deleted"
            )
            processed_rows = await connection.fetchval(
                "WITH deleted AS ("
                "  DELETE FROM processed_events "
                "  WHERE processed_at < now() - interval '7 days' RETURNING 1"
                ") SELECT count(*) FROM deleted"
            )
        logger.info("Deleted %s outbox rows and %s processed events", outbox_rows, processed_rows)
        return outbox_rows, processed_rows
    finally:
        try:
            if locked:
                await connection.execute("SELECT pg_advisory_unlock($1)", LOCK_KEY)
        finally:
            if owns_connection:
                await connection.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(cleanup())
