import asyncio
import json
import logging
import os

import asyncpg
from aiokafka import AIOKafkaProducer
from prometheus_client import start_http_server

from database import connect_db
from logging_config import configure_logging
from metrics import OUTBOX_OLDEST_AGE, OUTBOX_UNPUBLISHED
from trace_context import TRACE_ID

logger = logging.getLogger(__name__)


async def publish_batch(
    connection: asyncpg.Connection, producer: AIOKafkaProducer, limit: int = 100,
) -> int:
    async with connection.transaction():
        rows = await connection.fetch(
            """
            SELECT event_id, topic, key, payload, trace_id
            FROM outbox
            WHERE published_at IS NULL
            ORDER BY created_at, event_id
            FOR UPDATE SKIP LOCKED
            LIMIT $1
            """,
            limit,
        )
        for row in rows:
            payload = row["payload"]
            if not isinstance(payload, str):
                payload = json.dumps(payload, ensure_ascii=False)
            trace_id = row["trace_id"] or str(row["event_id"])
            token = TRACE_ID.set(trace_id)
            try:
                await producer.send_and_wait(
                    row["topic"],
                    payload.encode("utf-8"),
                    key=row["key"].encode("utf-8"),
                    headers=[("trace_id", trace_id.encode("utf-8"))],
                )
                await connection.execute(
                    "UPDATE outbox SET published_at = now() WHERE event_id = $1",
                    row["event_id"],
                )
                logger.info(
                    "outbox_event_published",
                    extra={"event_id": str(row["event_id"]), "topic": row["topic"]},
                )
            finally:
                TRACE_ID.reset(token)
        return len(rows)


async def refresh_outbox_metrics(connection: asyncpg.Connection) -> None:
    row = await connection.fetchrow(
        "SELECT count(*) AS total, "
        "coalesce(extract(epoch FROM now() - min(created_at)), 0) AS oldest_age "
        "FROM outbox WHERE published_at IS NULL"
    )
    OUTBOX_UNPUBLISHED.set(row["total"])
    OUTBOX_OLDEST_AGE.set(max(0, float(row["oldest_age"])))


async def run_relay() -> None:
    broker = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    while True:
        producer = AIOKafkaProducer(bootstrap_servers=broker)
        try:
            await producer.start()
            while True:
                connection = await connect_db()
                try:
                    count = await publish_batch(connection, producer)
                    await refresh_outbox_metrics(connection)
                finally:
                    await connection.close()
                if count == 0:
                    await asyncio.sleep(0.5)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Relay не смог отправить outbox; повтор через 2 секунды")
            await asyncio.sleep(2)
        finally:
            await producer.stop()


if __name__ == "__main__":
    configure_logging("relay")
    start_http_server(int(os.getenv("RELAY_METRICS_PORT", "8002")))
    try:
        asyncio.run(run_relay())
    except KeyboardInterrupt:
        pass
