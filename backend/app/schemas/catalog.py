from __future__ import annotations

from decimal import Decimal
from uuid import UUID

from pydantic import BaseModel, ConfigDict


class CategoryResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    category_id: UUID
    name: str
    description: str | None


class ProductResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    product_id: UUID
    category_id: UUID
    category_name: str | None = None
    sku: str
    name: str
    description: str | None
    price: Decimal
    weight: Decimal
    stock_quantity: int
    is_active: bool


class ProductPage(BaseModel):
    items: list[ProductResponse]
    page: int
    page_size: int
