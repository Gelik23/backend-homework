import json
from unittest.mock import AsyncMock

import pytest

from jobs.outbox_relay import publish_batch
from repository import ModerationTaskRepository

pytestmark = pytest.mark.anyio


@pytest.mark.integration
async def test_relay_publishes_only_unpublished(connection, item_id):
    repository = ModerationTaskRepository(connection)
    first = await repository.create(item_id)
    second = await repository.create(item_id)
    await connection.execute(
        "UPDATE outbox SET published_at = now() "
        "WHERE (payload->>'task_id')::int = $1", second,
    )
    producer = AsyncMock()
    count = await publish_batch(connection, producer)
    assert count == 1
    producer.send_and_wait.assert_awaited_once()
    topic, value = producer.send_and_wait.call_args.args
    assert topic == "moderation.requests"
    assert producer.send_and_wait.call_args.kwargs["key"] == str(item_id).encode()
    trace_id = await connection.fetchval(
        "SELECT trace_id FROM outbox WHERE (payload->>'task_id')::int = $1", first,
    )
    assert producer.send_and_wait.call_args.kwargs["headers"] == [
        ("trace_id", trace_id.encode()),
    ]
    assert json.loads(value)["task_id"] == first
    assert await connection.fetchval(
        "SELECT published_at IS NOT NULL FROM outbox "
        "WHERE (payload->>'task_id')::int = $1", first,
    )
    assert await publish_batch(connection, producer) == 0


@pytest.mark.integration
async def test_relay_does_not_mark_failed_send(connection, item_id):
    task_id = await ModerationTaskRepository(connection).create(item_id)
    producer = AsyncMock()
    producer.send_and_wait.side_effect = OSError("broker down")
    with pytest.raises(OSError):
        await publish_batch(connection, producer)
    assert await connection.fetchval(
        "SELECT published_at FROM outbox "
        "WHERE (payload->>'task_id')::int = $1", task_id,
    ) is None
