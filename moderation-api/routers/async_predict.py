import logging
from typing import Annotated

import asyncpg
from fastapi import APIRouter, Depends, HTTPException, Path
from pydantic import BeforeValidator

from cache_storage import ModerationResultCache, get_result_cache
from database import DatabaseUnavailable, get_connection
from repository import ModerationTaskRepository
from schemas import AsyncPredictRequest, ModerationResultResponse, PendingModerationResponse

router = APIRouter()
logger = logging.getLogger(__name__)


def get_result_repository(
    cache: Annotated[ModerationResultCache, Depends(get_result_cache)],
) -> ModerationTaskRepository:
    # The repository connects to PostgreSQL only after a Redis miss.
    return ModerationTaskRepository(cache=cache)


@router.post("/async_predict", response_model=PendingModerationResponse, status_code=202)
async def async_predict(
    request: AsyncPredictRequest,
    connection: Annotated[asyncpg.Connection, Depends(get_connection)],
) -> PendingModerationResponse:
    try:
        task_id = await ModerationTaskRepository(connection).create(request.item_id)
    except Exception as exc:
        logger.exception("Ошибка при создании задачи для объявления %s", request.item_id)
        raise HTTPException(status_code=500, detail="Internal server error") from exc
    if task_id is None:
        raise HTTPException(status_code=404, detail="Advertisement not found")
    logger.info("moderation_task_created", extra={"task_id": task_id, "item_id": request.item_id})
    return PendingModerationResponse(task_id=task_id)


@router.get("/moderation_result/{task_id}", response_model=ModerationResultResponse)
async def moderation_result(
    task_id: Annotated[int, BeforeValidator(int), Path(gt=0, le=2147483647)],
    repository: Annotated[ModerationTaskRepository, Depends(get_result_repository)],
) -> ModerationResultResponse:
    try:
        result = await repository.get(task_id)
    except DatabaseUnavailable as exc:
        raise HTTPException(status_code=503, detail="PostgreSQL is unavailable") from exc
    except Exception as exc:
        logger.exception("Ошибка при чтении задачи %s", task_id)
        raise HTTPException(status_code=500, detail="Internal server error") from exc
    if result is None:
        raise HTTPException(status_code=404, detail="Moderation task not found")
    return ModerationResultResponse(**result)
