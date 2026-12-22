from __future__ import annotations

from uuid import UUID

from sqlalchemy import select
from sqlalchemy.orm import Session, joinedload, selectinload

from db.models import Customer, Order, OrderItem


def get_order(session: Session, order_id: UUID, *, for_update: bool = False) -> Order | None:
    statement = (
        select(Order)
        .options(
            selectinload(Order.items),
            # Keep the optional delivery relationship out of the locking
            # query. PostgreSQL cannot apply FOR UPDATE to the nullable side
            # of the LEFT OUTER JOIN produced by joinedload.
            selectinload(Order.delivery),
        )
        .where(Order.order_id == order_id)
    )
    if for_update:
        statement = statement.with_for_update()
    return session.scalar(statement)


def get_order_by_idempotency_key(
    session: Session, customer_id: UUID, idempotency_key: str
) -> Order | None:
    return session.scalar(
        select(Order)
        .options(selectinload(Order.items), selectinload(Order.delivery))
        .where(
            Order.customer_id == customer_id,
            Order.idempotency_key == idempotency_key,
        )
        .with_for_update()
    )


def list_orders(
    session: Session,
    *,
    customer: Customer,
    offset: int,
    limit: int,
) -> list[Order]:
    statement = (
        select(Order)
        .options(selectinload(Order.items), joinedload(Order.delivery))
        .order_by(Order.order_date.desc())
        .offset(offset)
        .limit(limit)
    )
    if customer.role == "CUSTOMER":
        statement = statement.where(Order.customer_id == customer.customer_id)
    return list(session.scalars(statement).all())


def get_order_items_for_update(session: Session, order_id: UUID) -> list[OrderItem]:
    return list(
        session.scalars(
            select(OrderItem)
            .where(OrderItem.order_id == order_id)
            .options(selectinload(OrderItem.product))
            .with_for_update()
        ).all()
    )
