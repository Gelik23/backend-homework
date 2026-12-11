import time
from uuid import uuid4

import pytest

from database import connect_db
from jobs.outbox_cleanup import LOCK_KEY, cleanup

pytestmark = pytest.mark.anyio


@pytest.mark.integration
async def test_cleanup_removes_only_old_published_and_processed_rows(connection):
    old, recent, unpublished = uuid4(), uuid4(), uuid4()
    for event_id, published_at in (
        (old, "now() - interval '2 days'"),
        (recent, "now() - interval '12 hours'"),
        (unpublished, "NULL"),
    ):
        await connection.execute(
            "INSERT INTO outbox (event_id, topic, key, payload, published_at) "
            f"VALUES ($1, 'test', '1', '{{}}', {published_at})",
            event_id,
        )
    old_processed, recent_processed = uuid4(), uuid4()
    await connection.execute(
        "INSERT INTO processed_events (event_id, processed_at) "
        "VALUES ($1, now() - interval '8 days'), ($2, now())",
        old_processed, recent_processed,
    )

    result = await cleanup(connection)

    assert result is not None
    assert await connection.fetchval("SELECT count(*) FROM outbox WHERE event_id = $1", old) == 0
    assert await connection.fetchval("SELECT count(*) FROM outbox WHERE event_id = $1", recent) == 1
    assert await connection.fetchval("SELECT count(*) FROM outbox WHERE event_id = $1", unpublished) == 1
    assert await connection.fetchval(
        "SELECT count(*) FROM processed_events WHERE event_id = $1", old_processed,
    ) == 0
    assert await connection.fetchval(
        "SELECT count(*) FROM processed_events WHERE event_id = $1", recent_processed,
    ) == 1


@pytest.mark.integration
async def test_cleanup_exits_immediately_if_another_session_holds_lock(connection):
    assert await connection.fetchval("SELECT pg_try_advisory_lock($1)", LOCK_KEY)
    other = await connect_db()
    try:
        started = time.monotonic()
        assert await cleanup(other) is None
        assert time.monotonic() - started < 1
    finally:
        await other.close()
        await connection.execute("SELECT pg_advisory_unlock($1)", LOCK_KEY)
