import fcntl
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


def test_monitor_logs_queue_metrics(tmp_path, monkeypatch):
    metrics = {
        "pending_count": 2,
        "oldest_pending_age_seconds": 601.0,
        "outbox_unpublished_count": 3,
        "oldest_outbox_age_seconds": 42.0,
        "failed_last_hour": 1,
        "alert": True,
    }

    async def collect():
        return metrics

    monkeypatch.setattr(monitor, "collect_metrics", collect)
    monkeypatch.setenv("MODERATION_LOG_DIR", str(tmp_path))
    monitor.run_monitor()

    record = json.loads((tmp_path / "moderation_monitor.log").read_text())
    assert record["ok"] is True
    assert record["time"]
    for key, value in metrics.items():
        assert record[key] == value


def test_monitor_skips_overlapping_run(tmp_path, monkeypatch):
    monkeypatch.setenv("MODERATION_LOG_DIR", str(tmp_path))

    async def must_not_collect():
        raise AssertionError("Overlapping monitor must not query PostgreSQL")

    monkeypatch.setattr(monitor, "collect_metrics", must_not_collect)
    with (tmp_path / "moderation_monitor.lock").open("a") as lock_file:
        fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        monitor.run_monitor()

    assert not (tmp_path / "moderation_monitor.log").exists()
