import asyncio
import json
import logging
import os

import asyncpg
from aiokafka import AIOKafkaProducer

from database import connect_db

logger = logging.getLogger(__name__)


async def publish_batch(
    connection: asyncpg.Connection, producer: AIOKafkaProducer, limit: int = 100,
) -> int:
    async with connection.transaction():
        rows = await connection.fetch(
            """
            SELECT event_id, topic, key, payload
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
            await producer.send_and_wait(
                row["topic"],
                payload.encode("utf-8"),
                key=row["key"].encode("utf-8"),
            )
            await connection.execute(
                "UPDATE outbox SET published_at = now() WHERE event_id = $1",
                row["event_id"],
            )
        return len(rows)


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
    logging.basicConfig(level=logging.INFO)
    try:
        asyncio.run(run_relay())
    except KeyboardInterrupt:
        pass
