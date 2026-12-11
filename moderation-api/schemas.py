from typing import Literal

from pydantic import BaseModel, ConfigDict, Field


class Advertisement(BaseModel):
    model_config = ConfigDict(strict=True)

    seller_id: int
    is_verified_seller: bool
    item_id: int
    name: str
    description: str
    category: int
    images_qty: int = Field(ge=0)


class AsyncPredictRequest(BaseModel):
    model_config = ConfigDict(strict=True)

    item_id: int = Field(gt=0, le=2147483647)


class PendingModerationResponse(BaseModel):
    task_id: int
    status: Literal["pending"] = "pending"


class ModerationResultResponse(BaseModel):
    task_id: int
    status: Literal["pending", "completed", "failed"]
    is_violation: bool | None
    error_message: str | None
