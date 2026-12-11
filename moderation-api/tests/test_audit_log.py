import json

import pytest

pytestmark = pytest.mark.anyio


@pytest.mark.integration
async def test_simple_predict_background_audit(db_client, item_id, tmp_path, monkeypatch):
    path = tmp_path / "predictions.jsonl"
    monkeypatch.setenv("PREDICTIONS_LOG_PATH", str(path))
    response = await db_client.post("/simple_predict", params={"item_id": item_id})
    assert response.status_code == 200
    records = [json.loads(line) for line in path.read_text().splitlines()]
    assert len(records) == 1
    assert records[0]["item_id"] == item_id
    assert records[0]["result"] is True
    assert records[0]["endpoint"] == "/simple_predict"
    assert records[0]["time"]
