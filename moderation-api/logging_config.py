"""One JSON object per application log line, with the current trace ID."""

import json
import logging
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

from trace_context import current_trace_id


class JSONFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        entry = {
            "time": datetime.fromtimestamp(record.created, timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
            "trace_id": current_trace_id(),
        }
        for field in ("event_id", "task_id", "item_id", "topic", "status", "method", "path"):
            if hasattr(record, field):
                entry[field] = getattr(record, field)
        if record.exc_info:
            entry["exception"] = self.formatException(record.exc_info)
        return json.dumps(entry, ensure_ascii=False, default=str)


def configure_logging(process: str) -> None:
    root = logging.getLogger()
    if getattr(root, "_moderation_json_logging", False):
        return
    directory = Path(os.getenv("LOG_DIR", "logs"))
    directory.mkdir(parents=True, exist_ok=True)
    formatter = JSONFormatter()
    for handler in (
        logging.FileHandler(directory / f"{process}.jsonl", encoding="utf-8"),
        logging.StreamHandler(sys.stdout),
    ):
        handler.setFormatter(formatter)
        root.addHandler(handler)
    root.setLevel(logging.INFO)
    if process == "api":
        # Route Uvicorn messages through the JSON formatter. An empty access
        # handler list means --no-access-log was requested; preserve that.
        for name in ("uvicorn", "uvicorn.error"):
            server_logger = logging.getLogger(name)
            server_logger.handlers.clear()
            server_logger.propagate = True
        access_logger = logging.getLogger("uvicorn.access")
        if access_logger.handlers:
            access_logger.handlers.clear()
            access_logger.propagate = True
        else:
            access_logger.propagate = False
    root._moderation_json_logging = True
