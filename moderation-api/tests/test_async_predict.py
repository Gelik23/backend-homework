import json

import pytest

from repository import ModerationTaskRepository

pytestmark = pytest.mark.anyio


@pytest.mark.integration
async def test_async_predict_creates_task_and_outbox(db_client, connection, item_id):
    response = await db_client.post("/async_predict", json={"item_id": item_id})
    assert response.status_code == 202
    assert response.json()["status"] == "pending"
    task_id = response.json()["task_id"]
    task = await connection.fetchrow(
        "SELECT item_id, status, is_violation FROM moderation_results WHERE id = $1", task_id,
    )
    assert dict(task) == {"item_id": item_id, "status": "pending", "is_violation": None}
    event = await connection.fetchrow(
        "SELECT event_id, topic, key, payload, published_at "
        "FROM outbox WHERE (payload->>'task_id')::int = $1", task_id,
    )
    assert event["topic"] == "moderation.requests"
    assert event["key"] == str(item_id)
    assert event["published_at"] is None
    payload = json.loads(event["payload"])
    assert payload["event_id"] == str(event["event_id"])
    assert payload["task_id"] == task_id
    assert payload["item_id"] == item_id
    assert payload["created_at"]


@pytest.mark.integration
async def test_async_predict_missing_advertisement(db_client, connection):
    missing_id = 2147483647
    await connection.execute("DELETE FROM advertisements WHERE id = $1", missing_id)
    response = await db_client.post("/async_predict", json={"item_id": missing_id})
    assert response.status_code == 404
    assert response.json() == {"detail": "Advertisement not found"}


@pytest.mark.parametrize("body", [{}, {"item_id": 0}, {"item_id": -1},
                                    {"item_id": 2147483648}, {"item_id": "1"},
                                    {"item_id": True}, {"item_id": 1.5}])
@pytest.mark.integration
async def test_async_predict_invalid_item_id(db_client, body):
    response = await db_client.post("/async_predict", json=body)
    assert response.status_code == 400
    assert response.json()["detail"][0]["loc"] == ["body", "item_id"]


@pytest.mark.parametrize("status,violation,error", [
    ("pending", None, None),
    ("completed", True, None),
    ("failed", None, "PermanentModerationError: missing advertisement"),
])
@pytest.mark.integration
async def test_moderation_result_statuses(
    db_client, connection, item_id, status, violation, error,
):
    task_id = await ModerationTaskRepository(connection).create(item_id)
    if status != "pending":
        await connection.execute(
            "UPDATE moderation_results SET status = $2, is_violation = $3, "
            "error_message = $4, processed_at = now() WHERE id = $1",
            task_id, status, violation, error,
        )
    response = await db_client.get(f"/moderation_result/{task_id}")
    assert response.status_code == 200
    assert response.json() == {
        "task_id": task_id, "status": status,
        "is_violation": violation, "error_message": error,
    }


@pytest.mark.integration
async def test_moderation_result_missing(db_client):
    response = await db_client.get("/moderation_result/2147483647")
    assert response.status_code == 404


@pytest.mark.parametrize("task_id", ["0", "-1", "2147483648", "abc", "1.5"])
@pytest.mark.integration
async def test_moderation_result_invalid_id(db_client, task_id):
    response = await db_client.get(f"/moderation_result/{task_id}")
    assert response.status_code == 400


@pytest.mark.integration
async def test_outbox_failure_rolls_back_task(db_client, connection, item_id):
    await connection.execute(
        """
        CREATE FUNCTION reject_test_outbox() RETURNS trigger AS $$
        BEGIN
            RAISE EXCEPTION 'outbox intentionally unavailable';
        END;
        $$ LANGUAGE plpgsql
        """
    )
    await connection.execute(
        "CREATE TRIGGER reject_test_outbox BEFORE INSERT ON outbox "
        "FOR EACH ROW EXECUTE FUNCTION reject_test_outbox()"
    )
    before = await connection.fetchval(
        "SELECT count(*) FROM moderation_results WHERE item_id = $1", item_id,
    )
    response = await db_client.post("/async_predict", json={"item_id": item_id})
    assert response.status_code == 500
    after = await connection.fetchval(
        "SELECT count(*) FROM moderation_results WHERE item_id = $1", item_id,
    )
    assert before == after
