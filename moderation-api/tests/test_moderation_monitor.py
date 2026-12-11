import json

from jobs import moderation_monitor as monitor


def test_monitor_logs_database_failure(tmp_path, monkeypatch):
    async def unavailable():
        raise OSError("database unavailable")

    monkeypatch.setattr(monitor, "collect_metrics", unavailable)
    monkeypatch.setenv("MODERATION_LOG_DIR", str(tmp_path))
    monitor.run_monitor()
    records = [json.loads(line) for line in
               (tmp_path / "moderation_monitor.log").read_text().splitlines()]
    assert len(records) == 1
    assert records[0]["ok"] is False
    assert "database unavailable" in records[0]["error"]
