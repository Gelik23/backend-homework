import json
import logging
import os
from datetime import datetime, timezone
from pathlib import Path

logger = logging.getLogger(__name__)


def write_prediction_audit(item_id: int, result: bool, endpoint: str) -> None:
    record = {
        "time": datetime.now(timezone.utc).isoformat(),
        "item_id": item_id,
        "result": result,
        "endpoint": endpoint,
    }
    path = Path(os.getenv("PREDICTIONS_LOG_PATH", "logs/predictions.jsonl"))
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("a", encoding="utf-8") as file:
            file.write(json.dumps(record, ensure_ascii=False) + "\n")
    except Exception:
        logger.exception("Не удалось записать аудит для объявления %s", item_id)
