import logging
from typing import Annotated

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Query
from redis.exceptions import RedisError

from pydantic import BeforeValidator

from audit_log import write_prediction_audit
from cache_storage import ModerationResultCache, get_result_cache
from database import DatabaseUnavailable
from metrics import CACHE_REQUESTS
from repository import PooledAdvertisementRepository
from routers.predict import moderation_service
from service import AdvertisementNotFoundError, ModelQueueFull, SimplePredictionService
from trace_context import current_trace_id

router = APIRouter()
logger = logging.getLogger(__name__)


def get_prediction_repository() -> PooledAdvertisementRepository:
    return PooledAdvertisementRepository()


@router.post(
    "/simple_predict", response_model=bool,
    responses={400: {}, 404: {}, "4XX": {}, 500: {}},
)
async def simple_predict(
    item_id: Annotated[int, BeforeValidator(int), Query(gt=0, le=2147483647)],
    repository: Annotated[PooledAdvertisementRepository, Depends(get_prediction_repository)],
    cache: Annotated[ModerationResultCache | None, Depends(get_result_cache)],
    background_tasks: BackgroundTasks,
) -> bool:
    try:
        if cache is not None:
            try:
                cached = await cache.get_prediction(item_id)
                if cached is not None:
                    CACHE_REQUESTS.labels("hit").inc()
                    background_tasks.add_task(
                        write_prediction_audit, item_id, cached, "/simple_predict", current_trace_id(),
                    )
                    return cached
                CACHE_REQUESTS.labels("miss").inc()
            except RedisError:
                logger.warning("Redis unavailable while reading prediction %s", item_id)
                CACHE_REQUESTS.labels("error").inc()
        service = SimplePredictionService(repository, moderation_service)
        result = await service.predict_violation(item_id)
        if cache is not None:
            try:
                await cache.set_prediction(item_id, result)
            except RedisError:
                logger.warning("Redis unavailable while caching prediction %s", item_id)
                CACHE_REQUESTS.labels("error").inc()
        background_tasks.add_task(
            write_prediction_audit, item_id, result, "/simple_predict", current_trace_id(),
        )
        return result
    except AdvertisementNotFoundError as exc:
        raise HTTPException(status_code=404, detail="Advertisement not found") from exc
    except TimeoutError as exc:
        raise HTTPException(
            status_code=503, detail="Model timed out; use /async_predict for a later result",
        ) from exc
    except ModelQueueFull as exc:
        raise HTTPException(
            status_code=503, detail="Model is busy; retry shortly",
            headers={"Retry-After": "1"},
        ) from exc
    except DatabaseUnavailable as exc:
        raise HTTPException(status_code=503, detail="PostgreSQL is unavailable") from exc
    except Exception as exc:
        logger.exception("Ошибка при предсказании для объявления %s", item_id)
        raise HTTPException(status_code=500, detail="Internal server error") from exc
