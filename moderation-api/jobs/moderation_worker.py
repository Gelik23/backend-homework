import asyncio
import json
import logging
import os
import random
import signal
from collections.abc import Awaitable, Callable
from datetime import datetime, timezone
from typing import Any
from uuid import UUID

import asyncpg
import redis.asyncio as redis
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from prometheus_client import start_http_server
from redis.exceptions import RedisError

from cache_storage import ModerationResultCache, redis_url
from database import connection_options
from logging_config import configure_logging
from metrics import MODERATION_DLQ, MODERATION_E2E, MODERATION_MESSAGES, MODERATION_RETRIES
from repository import AdvertisementRepository
from routers.predict import moderation_service
from service import predict_with_timeout
from trace_context import TRACE_ID, current_trace_id

logger = logging.getLogger(__name__)
REQUEST_TOPIC = "moderation.requests"
DLQ_TOPIC = "moderation.requests.dlq"


class TemporaryModerationError(Exception):
    """Сбой, после которого обработку можно повторить."""


class PermanentModerationError(Exception):
    """Событие, которое повторять бессмысленно."""


class RetryExhausted(Exception):
    def __init__(self, cause: TemporaryModerationError, attempts: int) -> None:
        super().__init__(str(cause))
        self.cause = cause
        self.attempts = attempts


def backoff_delay(
    attempt: int, base: float = 0.5, max_delay: float = 8.0, jitter: float = 0.25,
) -> float:
    if attempt < 0:
        raise ValueError("attempt must be non-negative")
    return min(base * 2 ** attempt, max_delay) + random.uniform(0, jitter)


async def handle_with_retry(
    operation: Callable[[], Awaitable[bool]], max_attempts: int = 3,
) -> tuple[bool, int]:
    if max_attempts < 1:
        raise ValueError("max_attempts must be positive")
    for attempt in range(max_attempts):
        try:
            return await operation(), attempt + 1
        except TemporaryModerationError as exc:
            if attempt + 1 == max_attempts:
                raise RetryExhausted(exc, max_attempts) from exc
            MODERATION_RETRIES.inc()
            await asyncio.sleep(backoff_delay(attempt))
    raise AssertionError("unreachable")


def decode_message(message: Any) -> dict[str, Any]:
    try:
        payload = json.loads(message.value)
        if not isinstance(payload, dict):
            raise ValueError("payload must be an object")
        event_id_value = payload["event_id"]
        if not isinstance(event_id_value, str):
            raise ValueError("event_id must be a UUID string")
        event_id = UUID(event_id_value)
        task_id = payload["task_id"]
        item_id = payload["item_id"]
        if any(type(value) is not int or value < 1 or value > 2147483647
               for value in (task_id, item_id)):
            raise ValueError("task_id and item_id must be positive integers")
        created_at = datetime.fromisoformat(payload["created_at"])
        if created_at.tzinfo is None or created_at.utcoffset() is None:
            raise ValueError("created_at must include a timezone")
        if message.key != str(item_id).encode("utf-8"):
            raise ValueError("message key does not match item_id")
    except (ValueError, KeyError, TypeError, UnicodeDecodeError) as exc:
        raise PermanentModerationError(f"Invalid message: {exc}") from exc
    return {
        "event_id": event_id, "task_id": task_id, "item_id": item_id,
        "created_at": payload["created_at"],
    }


async def process_event(
    pool: asyncpg.Pool, payload: dict[str, Any],
    cache: ModerationResultCache | None = None,
) -> bool:
    try:
        # Fetch the advertisement in a short checkout. The model may take
        # seconds; it must not occupy a pool slot while it is thinking.
        async with pool.acquire() as connection:
            if await connection.fetchval(
                "SELECT 1 FROM processed_events WHERE event_id = $1", payload["event_id"],
            ):
                return False
            task = await connection.fetchrow(
                "SELECT item_id, status FROM moderation_results WHERE id = $1", payload["task_id"],
            )
            if task is None or task["item_id"] != payload["item_id"]:
                raise PermanentModerationError("Moderation task not found or item_id mismatch")
            if task["status"] != "pending":
                raise PermanentModerationError(f"Unexpected task status: {task['status']}")
            advertisement = await AdvertisementRepository(connection).get_for_prediction(payload["item_id"])
        if advertisement is None:
            raise PermanentModerationError("Advertisement not found")
        try:
            prediction = await predict_with_timeout(moderation_service, advertisement)
        except TimeoutError as exc:
            raise TemporaryModerationError("Prediction timed out") from exc
        except Exception as exc:
            raise TemporaryModerationError(f"Prediction failed: {exc}") from exc

        async with pool.acquire() as connection:
            async with connection.transaction():
                inserted = await connection.fetchval(
                    "INSERT INTO processed_events (event_id) VALUES ($1) "
                    "ON CONFLICT DO NOTHING RETURNING event_id",
                    payload["event_id"],
                )
                if inserted is None:
                    logger.info("Повтор события %s пропущен", payload["event_id"])
                    return False
                task = await connection.fetchrow(
                    "SELECT item_id, status FROM moderation_results "
                    "WHERE id = $1 FOR UPDATE",
                    payload["task_id"],
                )
                if task is None or task["item_id"] != payload["item_id"]:
                    raise PermanentModerationError("Moderation task not found or item_id mismatch")
                if task["status"] != "pending":
                    raise PermanentModerationError(f"Unexpected task status: {task['status']}")
                await connection.execute(
                    "UPDATE moderation_results SET status = 'completed', "
                    "is_violation = $2, processed_at = now() WHERE id = $1",
                    payload["task_id"], prediction,
                )
                # The task row stays locked until commit. Clear pending cache
                # while that lock is held so readers cannot refill it with old data.
                if cache is not None:
                    try:
                        await cache.delete(payload["task_id"])
                    except RedisError:
                        logger.warning("Redis unavailable while invalidating task %s", payload["task_id"])
        created_at = datetime.fromisoformat(payload["created_at"])
        MODERATION_E2E.observe(max(0, (datetime.now(timezone.utc) - created_at).total_seconds()))
        return True
    except (TemporaryModerationError, PermanentModerationError):
        raise
    except (asyncpg.PostgresError, asyncpg.InterfaceError, OSError, TimeoutError) as exc:
        raise TemporaryModerationError(f"Database unavailable: {exc}") from exc


async def mark_failed(
    pool: asyncpg.Pool, event_id: UUID | None, task_id: int | None, error: Exception,
    cache: ModerationResultCache | None = None,
) -> None:
    if task_id is None and event_id is None:
        return
    failed_task = None
    async with pool.acquire() as connection:
        async with connection.transaction():
            if event_id is not None:
                await connection.execute(
                    "INSERT INTO processed_events (event_id) VALUES ($1) "
                    "ON CONFLICT DO NOTHING",
                    event_id,
                )
            if task_id is not None:
                failed_task = await connection.fetchrow(
                    "UPDATE moderation_results SET status = 'failed', "
                    "is_violation = NULL, error_message = $2, processed_at = now() "
                    "WHERE id = $1 AND status = 'pending' "
                    "RETURNING created_at, processed_at",
                    task_id, f"{type(error).__name__}: {error}"[:1000],
                )
                if cache is not None:
                    try:
                        await cache.delete(task_id)
                    except RedisError:
                        logger.warning("Redis unavailable while invalidating failed task %s", task_id)
    if failed_task is not None:
        MODERATION_E2E.observe(max(0, (
            failed_task["processed_at"] - failed_task["created_at"]
        ).total_seconds()))


def failure_identifiers(message: Any) -> tuple[UUID | None, int | None]:
    try:
        payload = json.loads(message.value)
        if not isinstance(payload, dict):
            return None, None
        try:
            event_id = UUID(payload.get("event_id", ""))
        except (ValueError, TypeError, AttributeError):
            event_id = None
        task_id = payload.get("task_id")
        if type(task_id) is not int or task_id < 1 or task_id > 2147483647:
            task_id = None
        return event_id, task_id
    except (ValueError, TypeError, UnicodeDecodeError):
        return None, None


def message_trace_id(message: Any) -> str:
    for name, value in getattr(message, "headers", None) or []:
        if name.lower() == "trace_id":
            try:
                return value.decode("utf-8")
            except (AttributeError, UnicodeDecodeError):
                break
    try:
        payload = json.loads(message.value)
        if isinstance(payload, dict) and isinstance(payload.get("trace_id"), str):
            return payload["trace_id"]
    except (ValueError, TypeError, UnicodeDecodeError):
        pass
    return "-"


async def handle_message(
    message: Any, producer: AIOKafkaProducer, pool: asyncpg.Pool,
    cache: ModerationResultCache | None = None,
) -> None:
    token = TRACE_ID.set(message_trace_id(message))
    try:
        await _handle_message_with_trace(message, producer, pool, cache)
    finally:
        TRACE_ID.reset(token)


async def _handle_message_with_trace(
    message: Any, producer: AIOKafkaProducer, pool: asyncpg.Pool,
    cache: ModerationResultCache | None = None,
) -> None:
    attempts = 0

    async def attempt_processing(payload: dict[str, Any]) -> bool:
        nonlocal attempts
        attempts += 1
        return await process_event(pool, payload, cache)

    try:
        payload = decode_message(message)
        logger.info(
            "moderation_event_received",
            extra={"event_id": str(payload["event_id"]), "task_id": payload["task_id"]},
        )
        completed, _ = await handle_with_retry(lambda: attempt_processing(payload))
        MODERATION_MESSAGES.labels("completed" if completed else "duplicate").inc()
        logger.info(
            "moderation_event_completed" if completed else "moderation_event_duplicate",
            extra={"event_id": str(payload["event_id"]), "task_id": payload["task_id"]},
        )
        return
    except RetryExhausted as exc:
        error, attempts = exc.cause, exc.attempts
    except PermanentModerationError as exc:
        error, attempts = exc, max(attempts, 1)

    logger.error("Задача ушла в DLQ после %s попыток: %s", attempts, error)
    original_message = (
        message.value.decode("utf-8", errors="replace")
        if isinstance(message.value, bytes) else None
    )
    dlq_payload = {
        "original_message": original_message,
        "error_type": type(error).__name__,
        "error_message": str(error),
        "attempts": attempts,
        "failed_at": datetime.now(timezone.utc).isoformat(),
        "topic": message.topic,
        "partition": message.partition,
        "offset": message.offset,
    }
    await producer.send_and_wait(
        DLQ_TOPIC, json.dumps(dlq_payload, ensure_ascii=False).encode("utf-8"),
        key=message.key, headers=[("trace_id", current_trace_id().encode("utf-8"))],
    )
    MODERATION_DLQ.inc()
    event_id, task_id = failure_identifiers(message)
    await mark_failed(pool, event_id, task_id, error, cache)
    MODERATION_MESSAGES.labels("failed").inc()


async def wait_for_shutdown(shutdown: asyncio.Event, timeout: float) -> None:
    try:
        await asyncio.wait_for(shutdown.wait(), timeout)
    except TimeoutError:
        pass


async def run_worker(shutdown: asyncio.Event | None = None) -> None:
    shutdown = shutdown or asyncio.Event()
    broker = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    pool = await asyncpg.create_pool(min_size=0, **connection_options())
    redis_client = redis.Redis.from_url(
        redis_url(), decode_responses=True, socket_connect_timeout=0.15, socket_timeout=0.15,
    )
    cache = ModerationResultCache(redis_client)
    try:
        while not shutdown.is_set():
            producer = AIOKafkaProducer(bootstrap_servers=broker)
            consumer = AIOKafkaConsumer(
                REQUEST_TOPIC, bootstrap_servers=broker, group_id="moderation-worker",
                enable_auto_commit=False, auto_offset_reset="earliest",
            )
            try:
                await producer.start()
                await consumer.start()
                while not shutdown.is_set():
                    # A bounded poll lets an idle worker notice SIGTERM/SIGINT.
                    batches = await consumer.getmany(timeout_ms=1000, max_records=1)
                    for messages in batches.values():
                        for message in messages:
                            # Finish and commit a message even if a signal arrives now.
                            while True:
                                try:
                                    await handle_message(message, producer, pool, cache)
                                    await consumer.commit()
                                    break
                                except asyncio.CancelledError:
                                    raise
                                except Exception:
                                    logger.exception("Событие не подтверждено; повтор через 2 секунды")
                                    await asyncio.sleep(2)
                    if shutdown.is_set():
                        break
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Воркер потерял Kafka; повторное подключение через 2 секунды")
                await wait_for_shutdown(shutdown, 2)
            finally:
                try:
                    await consumer.stop()
                finally:
                    await producer.stop()
    finally:
        await pool.close()
        await redis_client.aclose()


async def main() -> None:
    configure_logging("worker")
    start_http_server(int(os.getenv("WORKER_METRICS_PORT", "8001")))
    shutdown = asyncio.Event()
    loop = asyncio.get_running_loop()
    for signum in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(signum, shutdown.set)
    try:
        await run_worker(shutdown)
    finally:
        for signum in (signal.SIGTERM, signal.SIGINT):
            loop.remove_signal_handler(signum)


if __name__ == "__main__":
    asyncio.run(main())
