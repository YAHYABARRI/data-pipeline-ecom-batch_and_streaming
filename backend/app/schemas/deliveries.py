from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from uuid import UUID

from pydantic import BaseModel

from db.models import DeliveryStatus


class DeliveryStatusUpdate(BaseModel):
    status: DeliveryStatus


class DeliveryAttemptCreate(BaseModel):
    failed: bool = True


class DeliveryEventResponse(BaseModel):
    event_id: UUID
    order_id: UUID
    delivery_id: UUID
    previous_status: DeliveryStatus | None
    new_status: DeliveryStatus
    event_timestamp: datetime


class DeliveryResponse(BaseModel):
    delivery_id: UUID
    order_id: UUID
    carrier_id: UUID | None
    shipping_cost: Decimal
    distance: Decimal
    promised_delivery_date: datetime | None
    actual_delivery_date: datetime | None
    status: DeliveryStatus
    number_of_attempts: int


class TrackingResponse(BaseModel):
    delivery: DeliveryResponse
    events: list[DeliveryEventResponse]
