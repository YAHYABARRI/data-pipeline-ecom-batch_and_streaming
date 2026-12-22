from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, model_validator

from db.models import DeliveryStatus, OrderStatus


class OrderItemCreate(BaseModel):
    product_id: UUID
    quantity: int = Field(ge=1, le=1000)


class OrderCreate(BaseModel):
    items: list[OrderItemCreate] = Field(min_length=1, max_length=100)
    currency: str = Field(default="USD", min_length=3, max_length=3, pattern="^[A-Z]{3}$")

    @model_validator(mode="after")
    def unique_products(self) -> OrderCreate:
        product_ids = [item.product_id for item in self.items]
        if len(product_ids) != len(set(product_ids)):
            raise ValueError("Each product may appear only once in an order")
        return self


class OrderItemResponse(BaseModel):
    order_item_id: UUID
    product_id: UUID
    quantity: int
    unit_price: Decimal


class DeliverySummary(BaseModel):
    delivery_id: UUID
    status: DeliveryStatus
    carrier_id: UUID | None
    promised_delivery_date: datetime | None
    actual_delivery_date: datetime | None
    number_of_attempts: int


class OrderResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    order_id: UUID
    order_reference: str
    customer_id: UUID
    order_date: datetime
    total_amount: Decimal
    currency: str
    status: OrderStatus
    idempotency_key: str | None
    items: list[OrderItemResponse]
    delivery: DeliverySummary | None
