import logging

from fastapi import APIRouter, BackgroundTasks, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from audit_log import write_prediction_audit
from repository import ModerationPolicyRepository
from schemas import Advertisement
from service import ModelQueueFull, ModerationService, predict_synchronously
from trace_context import current_trace_id

router = APIRouter()
logger = logging.getLogger(__name__)
moderation_service = ModerationService(ModerationPolicyRepository())


async def validation_error(
    _request: Request, exc: RequestValidationError
) -> JSONResponse:
    errors = [
        {"loc": error["loc"], "msg": error["msg"], "type": error["type"]}
        for error in exc.errors()
    ]
    return JSONResponse(status_code=400, content={"detail": errors})


@router.post(
    "/predict",
    response_model=bool,
    responses={400: {}, "4XX": {}, 500: {}},
)
async def predict(advertisement: Advertisement, background_tasks: BackgroundTasks) -> bool:
    try:
        result = await predict_synchronously(moderation_service, advertisement)
        background_tasks.add_task(
            write_prediction_audit, advertisement.item_id, result, "/predict", current_trace_id(),
        )
        return result
    except TimeoutError as exc:
        raise HTTPException(
            status_code=503, detail="Model timed out; use /async_predict for a later result",
        ) from exc
    except ModelQueueFull as exc:
        raise HTTPException(
            status_code=503, detail="Model is busy; retry shortly",
            headers={"Retry-After": "1"},
        ) from exc
    except Exception as exc:
        logger.exception(
            "Ошибка при предсказании для объявления %s", advertisement.item_id
        )
        raise HTTPException(status_code=500, detail="Internal server error") from exc
