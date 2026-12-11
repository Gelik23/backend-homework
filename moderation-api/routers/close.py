import logging
from typing import Annotated

import asyncpg
from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BeforeValidator

from cache_storage import ModerationResultCache, get_result_cache
from database import get_connection
from repository import ModerationTaskRepository

router = APIRouter()
logger = logging.getLogger(__name__)


@router.post("/close")
async def close_advertisement(
    item_id: Annotated[int, BeforeValidator(int), Query(gt=0, le=2147483647)],
    connection: Annotated[asyncpg.Connection, Depends(get_connection)],
    cache: Annotated[ModerationResultCache, Depends(get_result_cache)],
) -> dict[str, int | bool]:
    try:
        found = await ModerationTaskRepository(connection, cache).close_advertisement(item_id)
    except Exception as exc:
        logger.exception("Ошибка при закрытии объявления %s", item_id)
        raise HTTPException(status_code=500, detail="Internal server error") from exc
    if not found:
        raise HTTPException(status_code=404, detail="Advertisement not found")
    return {"item_id": item_id, "is_closed": True}
