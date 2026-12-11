import asyncio
import fcntl
import json
import os
from datetime import datetime, timezone
from pathlib import Path

from database import connect_db


async def collect_metrics() -> dict:
    connection = await connect_db()
    try:
        row = await connection.fetchrow(
            """
            SELECT
              (SELECT count(*) FROM moderation_results WHERE status = 'pending')
                AS pending_count,
              (SELECT extract(epoch FROM now() - min(created_at))
                 FROM moderation_results WHERE status = 'pending')
                AS oldest_pending_age_seconds,
              (SELECT count(*) FROM outbox WHERE published_at IS NULL)
                AS outbox_unpublished_count,
              (SELECT extract(epoch FROM now() - min(created_at))
                 FROM outbox WHERE published_at IS NULL)
                AS oldest_outbox_age_seconds,
              (SELECT count(*) FROM moderation_results
                 WHERE status = 'failed'
                   AND processed_at >= now() - interval '1 hour')
                AS failed_last_hour
            """
        )
    finally:
        await connection.close()
    metrics = dict(row)
    for key in ("oldest_pending_age_seconds", "oldest_outbox_age_seconds"):
        if metrics[key] is not None:
            metrics[key] = float(metrics[key])
    metrics["alert"] = (metrics["oldest_pending_age_seconds"] or 0) > 600
    return metrics


def run_monitor() -> None:
    log_dir = Path(os.getenv("MODERATION_LOG_DIR", "logs"))
    log_dir.mkdir(parents=True, exist_ok=True)
    with (log_dir / "moderation_monitor.lock").open("a") as lock_file:
        try:
            fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return
        record = {"time": datetime.now(timezone.utc).isoformat()}
        try:
            record.update(asyncio.run(collect_metrics()))
            record["ok"] = True
        except Exception as exc:
            record.update({"ok": False, "error": str(exc), "alert": False})
        with (log_dir / "moderation_monitor.log").open("a", encoding="utf-8") as file:
            file.write(json.dumps(record, ensure_ascii=False) + "\n")


if __name__ == "__main__":
    run_monitor()
