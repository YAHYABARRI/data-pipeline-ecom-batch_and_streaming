from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from db.models import Customer, Delivery, DeliveryEvent, DeliveryStatus, Order, OrderItem, OrderStatus, Product

from backend.app.core.errors import conflict, not_found
from backend.app.repositories.order_repository import (
    get_order,
    get_order_by_idempotency_key,
    list_orders,
)
from backend.app.schemas.orders import OrderCreate


def create_order(
    session: Session,
    customer: Customer,
    data: OrderCreate,
    idempotency_key: str | None,
) -> tuple[Order, bool]:
    key = idempotency_key.strip() if idempotency_key else None
    if key == "":
        key = None
    if key and len(key) > 128:
        raise conflict("invalid_idempotency_key", "Idempotency-Key must be at most 128 characters")

    # Authentication and dependency resolution may leave a read transaction
    # open on the request session. Clear it before starting the atomic order
    # transaction below.
    if session.in_transaction():
        session.rollback()

    try:
        with session.begin():
            if key:
                existing = get_order_by_idempotency_key(session, customer.customer_id, key)
                if existing is not None:
                    return existing, False

            product_ids = [item.product_id for item in data.items]
            products = list(
                session.scalars(
                    select(Product)
                    .where(
                        Product.product_id.in_(product_ids),
                        Product.is_active.is_(True),
                    )
                    .order_by(Product.product_id)
                    .with_for_update()
                ).all()
            )
            product_by_id = {product.product_id: product for product in products}
            missing = [product_id for product_id in product_ids if product_id not in product_by_id]
            if missing:
                raise not_found("One or more products")

            total = Decimal("0.00")
            for item in data.items:
                product = product_by_id[item.product_id]
                if product.stock_quantity < item.quantity:
                    raise conflict(
                        "insufficient_stock",
                        f"Insufficient stock for product {product.sku}",
                    )
                total += product.price * item.quantity

            order = Order(
                customer_id=customer.customer_id,
                total_amount=total,
                currency=data.currency,
                status=OrderStatus.CREATED.value,
                idempotency_key=key,
                source_system="operational",
            )
            session.add(order)
            session.flush()

            for item in data.items:
                product = product_by_id[item.product_id]
                product.stock_quantity -= item.quantity
                session.add(
                    OrderItem(
                        order_id=order.order_id,
                        product_id=product.product_id,
                        quantity=item.quantity,
                        unit_price=product.price,
                    )
                )

            delivery = Delivery(
                order_id=order.order_id,
                shipping_cost=Decimal("0.00"),
                distance=Decimal("0.00"),
                promised_delivery_date=datetime.now(timezone.utc) + timedelta(days=7),
                status=DeliveryStatus.PENDING.value,
                number_of_attempts=0,
            )
            session.add(delivery)
            session.flush()
            session.add(
                DeliveryEvent(
                    order_id=order.order_id,
                    delivery_id=delivery.delivery_id,
                    previous_status=None,
                    new_status=DeliveryStatus.PENDING.value,
                )
            )
            session.flush()
            return order, True
    except IntegrityError as error:
        session.rollback()
        if key:
            existing = session.scalar(
                select(Order).where(
                    Order.customer_id == customer.customer_id,
                    Order.idempotency_key == key,
                )
            )
            if existing is not None:
                return existing, False
        raise conflict("order_creation_failed", "The order could not be created") from error


__all__ = ["create_order", "get_order", "list_orders"]
