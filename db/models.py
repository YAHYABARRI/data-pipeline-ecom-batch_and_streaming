from __future__ import annotations

import uuid
from datetime import datetime
from decimal import Decimal
from enum import Enum

from sqlalchemy import (
    CHAR,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    Numeric,
    String,
    Text,
    Uuid,
    func,
    text,
)
from sqlalchemy.orm import Mapped, mapped_column, relationship

from db.base import Base


class OrderStatus(str, Enum):
    CREATED = "CREATED"
    PROCESSING = "PROCESSING"
    SHIPPED = "SHIPPED"
    OUT_FOR_DELIVERY = "OUT_FOR_DELIVERY"
    DELIVERED = "DELIVERED"
    CANCELLED = "CANCELLED"


class DeliveryStatus(str, Enum):
    PENDING = "PENDING"
    ASSIGNED = "ASSIGNED"
    SHIPPED = "SHIPPED"
    OUT_FOR_DELIVERY = "OUT_FOR_DELIVERY"
    DELIVERED = "DELIVERED"
    FAILED = "FAILED"
    RETURNED = "RETURNED"
    CANCELLED = "CANCELLED"


class ReturnStatus(str, Enum):
    REQUESTED = "REQUESTED"
    APPROVED = "APPROVED"
    COMPLETED = "COMPLETED"
    REJECTED = "REJECTED"
    RECEIVED = "RECEIVED"
    REFUNDED = "REFUNDED"
    CANCELLED = "CANCELLED"


class UserRole(str, Enum):
    CUSTOMER = "CUSTOMER"
    ADMIN = "ADMIN"
    MANAGER = "MANAGER"


def _new_uuid() -> uuid.UUID:
    return uuid.uuid4()


def _live_order_reference() -> str:
    return f"LIVE-{uuid.uuid4().hex[:24].upper()}"


class TimestampMixin:
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
    )


class Customer(TimestampMixin, Base):
    __tablename__ = "customers"

    customer_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True), primary_key=True, default=_new_uuid,
        server_default=text("gen_random_uuid()"),
    )
    name: Mapped[str] = mapped_column(String(160), nullable=False)
    email: Mapped[str] = mapped_column(String(320), nullable=False, unique=True)
    password_hash: Mapped[str] = mapped_column(String(255), nullable=False)
    role: Mapped[str] = mapped_column(
        String(16), nullable=False, default=UserRole.CUSTOMER.value,
        server_default=UserRole.CUSTOMER.value,
    )
    phone: Mapped[str | None] = mapped_column(String(32))
    city: Mapped[str | None] = mapped_column(String(120))
    address: Mapped[str | None] = mapped_column(String(255))

    orders: Mapped[list[Order]] = relationship(back_populates="customer")

    __table_args__ = (
        Index("ix_customers_email_lower", text("lower(email)"), unique=True),
        CheckConstraint(
            "role IN ('CUSTOMER', 'ADMIN', 'MANAGER')",
            name="customer_role_valid",
        ),
    )


class Category(TimestampMixin, Base):
    __tablename__ = "categories"

    category_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True), primary_key=True, default=_new_uuid,
        server_default=text("gen_random_uuid()"),
    )
    name: Mapped[str] = mapped_column(String(100), nullable=False, unique=True)
    description: Mapped[str | None] = mapped_column(Text)

    products: Mapped[list[Product]] = relationship(back_populates="category")


class Product(TimestampMixin, Base):
    __tablename__ = "products"

    product_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True), primary_key=True, default=_new_uuid,
        server_default=text("gen_random_uuid()"),
    )
    category_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("categories.category_id", ondelete="RESTRICT"), nullable=False
    )
    sku: Mapped[str] = mapped_column(String(40), nullable=False, unique=True)
    name: Mapped[str] = mapped_column(String(160), nullable=False)
    description: Mapped[str | None] = mapped_column(Text)
    price: Mapped[Decimal] = mapped_column(Numeric(16, 2), nullable=False)
    weight: Mapped[Decimal] = mapped_column(Numeric(12, 2), nullable=False)
    stock_quantity: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    is_active: Mapped[bool] = mapped_column(
        nullable=False, default=True, server_default=text("true")
    )

    category: Mapped[Category] = relationship(back_populates="products")
    order_items: Mapped[list[OrderItem]] = relationship(back_populates="product")

    __table_args__ = (
        CheckConstraint("price >= 0", name="product_price_nonnegative"),
        CheckConstraint("weight >= 0", name="product_weight_nonnegative"),
        CheckConstraint("stock_quantity >= 0", name="product_stock_nonnegative"),
        Index("ix_products_category_id", "category_id"),
    )


class Order(TimestampMixin, Base):
    __tablename__ = "orders"

    order_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True), primary_key=True, default=_new_uuid,
        server_default=text("gen_random_uuid()"),
    )
    order_reference: Mapped[str] = mapped_column(
        String(40), nullable=False, unique=True, default=_live_order_reference
    )
    customer_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("customers.customer_id", ondelete="RESTRICT"), nullable=False
    )
    order_date: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    total_amount: Mapped[Decimal] = mapped_column(Numeric(16, 2), nullable=False)
    currency: Mapped[str] = mapped_column(CHAR(3), nullable=False, default="USD")
    status: Mapped[str] = mapped_column(
        String(32), nullable=False, default=OrderStatus.CREATED.value
    )
    idempotency_key: Mapped[str | None] = mapped_column(String(128))
    source_system: Mapped[str] = mapped_column(
        String(32), nullable=False, default="operational"
    )

    customer: Mapped[Customer] = relationship(back_populates="orders")
    items: Mapped[list[OrderItem]] = relationship(
        back_populates="order", cascade="all, delete-orphan"
    )
    delivery: Mapped[Delivery | None] = relationship(
        back_populates="order", uselist=False, cascade="all, delete-orphan"
    )
    delivery_events: Mapped[list[DeliveryEvent]] = relationship(
        back_populates="order"
    )
    returns: Mapped[list[ReturnRequest]] = relationship(back_populates="order")

    __table_args__ = (
        CheckConstraint("total_amount >= 0", name="order_total_nonnegative"),
        CheckConstraint(
            "currency = upper(currency) AND length(currency) = 3",
            name="order_currency_iso3",
        ),
        CheckConstraint(
            "status IN ('CREATED', 'PROCESSING', 'SHIPPED', 'OUT_FOR_DELIVERY', 'DELIVERED', 'CANCELLED')",
            name="order_status_valid",
        ),
        Index("ix_orders_customer_id", "customer_id"),
        Index("ix_orders_order_date", "order_date"),
        Index("ix_orders_status", "status"),
        Index(
            "uq_orders_customer_id_idempotency_key",
            "customer_id",
            "idempotency_key",
            unique=True,
            postgresql_where=text("idempotency_key IS NOT NULL"),
        ),
    )


class OrderItem(TimestampMixin, Base):
    __tablename__ = "order_items"

    order_item_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True), primary_key=True, default=_new_uuid,
        server_default=text("gen_random_uuid()"),
    )
    order_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("orders.order_id", ondelete="CASCADE"), nullable=False
    )
    product_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("products.product_id", ondelete="RESTRICT"), nullable=False
    )
    quantity: Mapped[int] = mapped_column(Integer, nullable=False)
    unit_price: Mapped[Decimal] = mapped_column(Numeric(16, 2), nullable=False)

    order: Mapped[Order] = relationship(back_populates="items")
    product: Mapped[Product] = relationship(back_populates="order_items")

    __table_args__ = (
        CheckConstraint("quantity > 0", name="order_item_quantity_positive"),
        CheckConstraint("unit_price >= 0", name="order_item_unit_price_nonnegative"),
        Index("ix_order_items_order_id", "order_id"),
        Index("ix_order_items_product_id", "product_id"),
    )


class Carrier(TimestampMixin, Base):
    __tablename__ = "carriers"

    carrier_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True), primary_key=True, default=_new_uuid,
        server_default=text("gen_random_uuid()"),
    )
    name: Mapped[str] = mapped_column(String(120), nullable=False, unique=True)
    contact_email: Mapped[str | None] = mapped_column(String(320))
    contact_phone: Mapped[str | None] = mapped_column(String(32))

    deliveries: Mapped[list[Delivery]] = relationship(back_populates="carrier")


class Delivery(TimestampMixin, Base):
    __tablename__ = "deliveries"

    delivery_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True), primary_key=True, default=_new_uuid,
        server_default=text("gen_random_uuid()"),
    )
    order_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("orders.order_id", ondelete="CASCADE"), nullable=False, unique=True
    )
    carrier_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("carriers.carrier_id", ondelete="RESTRICT")
    )
    shipping_cost: Mapped[Decimal] = mapped_column(
        Numeric(16, 2), nullable=False, default=Decimal("0.00")
    )
    distance: Mapped[Decimal] = mapped_column(
        Numeric(12, 2), nullable=False, default=Decimal("0.00")
    )
    promised_delivery_date: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True)
    )
    actual_delivery_date: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True)
    )
    status: Mapped[str] = mapped_column(
        String(32), nullable=False, default=DeliveryStatus.PENDING.value
    )
    number_of_attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0)

    order: Mapped[Order] = relationship(back_populates="delivery")
    carrier: Mapped[Carrier | None] = relationship(back_populates="deliveries")
    events: Mapped[list[DeliveryEvent]] = relationship(back_populates="delivery")

    __table_args__ = (
        CheckConstraint("shipping_cost >= 0", name="delivery_shipping_cost_nonnegative"),
        CheckConstraint("distance >= 0", name="delivery_distance_nonnegative"),
        CheckConstraint("number_of_attempts >= 0", name="delivery_attempts_nonnegative"),
        CheckConstraint(
            "status IN ('PENDING', 'ASSIGNED', 'SHIPPED', 'OUT_FOR_DELIVERY', 'DELIVERED', 'FAILED', 'RETURNED', 'CANCELLED')",
            name="delivery_status_valid",
        ),
        Index("ix_deliveries_status", "status"),
        Index("ix_deliveries_promised_date", "promised_delivery_date"),
    )


class DeliveryEvent(Base):
    __tablename__ = "delivery_events"

    event_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True), primary_key=True, default=_new_uuid,
        server_default=text("gen_random_uuid()"),
    )
    order_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("orders.order_id", ondelete="RESTRICT"), nullable=False
    )
    delivery_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("deliveries.delivery_id", ondelete="RESTRICT"), nullable=False
    )
    previous_status: Mapped[str | None] = mapped_column(String(32))
    new_status: Mapped[str] = mapped_column(String(32), nullable=False)
    event_timestamp: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )

    order: Mapped[Order] = relationship(back_populates="delivery_events")
    delivery: Mapped[Delivery] = relationship(back_populates="events")

    __table_args__ = (
        CheckConstraint(
            "new_status IN ('PENDING', 'ASSIGNED', 'SHIPPED', 'OUT_FOR_DELIVERY', 'DELIVERED', 'FAILED', 'RETURNED', 'CANCELLED')",
            name="delivery_event_new_status_valid",
        ),
        CheckConstraint(
            "previous_status IS NULL OR previous_status IN ('PENDING', 'ASSIGNED', 'SHIPPED', 'OUT_FOR_DELIVERY', 'DELIVERED', 'FAILED', 'RETURNED', 'CANCELLED')",
            name="delivery_event_previous_status_valid",
        ),
        Index("ix_delivery_events_order_time", "order_id", "event_timestamp"),
        Index("ix_delivery_events_delivery_time", "delivery_id", "event_timestamp"),
    )


class ReturnRequest(TimestampMixin, Base):
    __tablename__ = "returns"

    return_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True), primary_key=True, default=_new_uuid,
        server_default=text("gen_random_uuid()"),
    )
    order_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("orders.order_id", ondelete="RESTRICT"), nullable=False
    )
    return_reason: Mapped[str] = mapped_column(String(255), nullable=False)
    return_status: Mapped[str] = mapped_column(
        String(32), nullable=False, default=ReturnStatus.REQUESTED.value
    )
    request_timestamp: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    inventory_restocked_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True)
    )

    order: Mapped[Order] = relationship(back_populates="returns")

    __table_args__ = (
        CheckConstraint("length(trim(return_reason)) > 0", name="return_reason_not_blank"),
        CheckConstraint(
            "return_status IN ('REQUESTED', 'APPROVED', 'COMPLETED', 'REJECTED', 'RECEIVED', 'REFUNDED', 'CANCELLED')",
            name="return_status_valid",
        ),
        Index("ix_returns_order_id", "order_id"),
        Index("ix_returns_status", "return_status"),
    )


# Keep the model module importable by Alembic without exposing unused typing
# names in the public API.
__all__: tuple[str, ...] = (
    "Base",
    "Carrier",
    "Category",
    "Customer",
    "Delivery",
    "DeliveryEvent",
    "DeliveryStatus",
    "Order",
    "OrderItem",
    "OrderStatus",
    "Product",
    "ReturnRequest",
    "ReturnStatus",
    "UserRole",
)
