from __future__ import annotations

from datetime import datetime
from uuid import UUID

from pydantic import BaseModel, Field

from db.models import ReturnStatus


class ReturnCreate(BaseModel):
    return_reason: str = Field(min_length=3, max_length=255)


class ReturnStatusUpdate(BaseModel):
    return_status: ReturnStatus


class ReturnResponse(BaseModel):
    return_id: UUID
    order_id: UUID
    return_reason: str
    return_status: ReturnStatus
    request_timestamp: datetime
    inventory_restocked_at: datetime | None
