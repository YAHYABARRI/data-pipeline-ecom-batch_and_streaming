from __future__ import annotations

from uuid import UUID

from sqlalchemy import select
from sqlalchemy.orm import Session, joinedload, selectinload

from db.models import Customer, Delivery, DeliveryEvent


def get_delivery(session: Session, delivery_id: UUID, *, for_update: bool = False) -> Delivery | None:
    statement = (
        select(Delivery)
        .options(joinedload(Delivery.order), selectinload(Delivery.events))
        .where(Delivery.delivery_id == delivery_id)
    )
    if for_update:
        statement = statement.with_for_update(of=Delivery)
    return session.scalar(statement)


def list_deliveries(
    session: Session,
    *,
    customer: Customer,
    offset: int,
    limit: int,
) -> list[Delivery]:
    statement = (
        select(Delivery)
        .options(joinedload(Delivery.order))
        .order_by(Delivery.created_at.desc())
        .offset(offset)
        .limit(limit)
    )
    if customer.role == "CUSTOMER":
        statement = statement.where(Delivery.order.has(customer_id=customer.customer_id))
    return list(session.scalars(statement).all())


def list_delivery_events(session: Session, delivery_id: UUID) -> list[DeliveryEvent]:
    return list(
        session.scalars(
            select(DeliveryEvent)
            .where(DeliveryEvent.delivery_id == delivery_id)
            .order_by(DeliveryEvent.event_timestamp, DeliveryEvent.event_id)
        ).all()
    )
