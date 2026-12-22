from __future__ import annotations

from datetime import datetime, timezone
from uuid import UUID

from sqlalchemy.orm import Session

from db.models import Delivery, DeliveryEvent, DeliveryStatus, OrderStatus

from backend.app.core.errors import conflict, not_found
from backend.app.repositories.delivery_repository import get_delivery


VALID_DELIVERY_TRANSITIONS: dict[str, set[str]] = {
    DeliveryStatus.PENDING.value: {
        DeliveryStatus.ASSIGNED.value,
        DeliveryStatus.SHIPPED.value,
        DeliveryStatus.FAILED.value,
        DeliveryStatus.CANCELLED.value,
    },
    DeliveryStatus.ASSIGNED.value: {
        DeliveryStatus.SHIPPED.value,
        DeliveryStatus.FAILED.value,
        DeliveryStatus.CANCELLED.value,
    },
    DeliveryStatus.SHIPPED.value: {
        DeliveryStatus.OUT_FOR_DELIVERY.value,
        DeliveryStatus.FAILED.value,
        DeliveryStatus.CANCELLED.value,
    },
    DeliveryStatus.OUT_FOR_DELIVERY.value: {
        DeliveryStatus.DELIVERED.value,
        DeliveryStatus.FAILED.value,
    },
    DeliveryStatus.FAILED.value: {
        DeliveryStatus.ASSIGNED.value,
        DeliveryStatus.SHIPPED.value,
        DeliveryStatus.CANCELLED.value,
    },
    DeliveryStatus.DELIVERED.value: {DeliveryStatus.RETURNED.value},
    DeliveryStatus.RETURNED.value: set(),
    DeliveryStatus.CANCELLED.value: set(),
}


def _sync_order_status(delivery: Delivery, new_status: str) -> None:
    if new_status == DeliveryStatus.ASSIGNED.value:
        delivery.order.status = OrderStatus.PROCESSING.value
    elif new_status == DeliveryStatus.SHIPPED.value:
        delivery.order.status = OrderStatus.SHIPPED.value
    elif new_status == DeliveryStatus.OUT_FOR_DELIVERY.value:
        delivery.order.status = OrderStatus.OUT_FOR_DELIVERY.value
    elif new_status == DeliveryStatus.DELIVERED.value:
        delivery.order.status = OrderStatus.DELIVERED.value
        delivery.actual_delivery_date = datetime.now(timezone.utc)
    elif new_status == DeliveryStatus.CANCELLED.value:
        delivery.order.status = OrderStatus.CANCELLED.value


def transition_delivery(session: Session, delivery: Delivery, new_status: str) -> Delivery:
    previous_status = delivery.status
    if previous_status == new_status:
        raise conflict("delivery_status_unchanged", "The delivery already has this status")
    if new_status not in VALID_DELIVERY_TRANSITIONS.get(previous_status, set()):
        raise conflict(
            "invalid_delivery_transition",
            f"Cannot transition delivery from {previous_status} to {new_status}",
        )
    delivery.status = new_status
    _sync_order_status(delivery, new_status)
    session.add(
        DeliveryEvent(
            order_id=delivery.order_id,
            delivery_id=delivery.delivery_id,
            previous_status=previous_status,
            new_status=new_status,
            event_timestamp=datetime.now(timezone.utc),
        )
    )
    return delivery


def update_delivery_status(session: Session, delivery_id: UUID, new_status: DeliveryStatus) -> Delivery:
    with session.begin():
        delivery = get_delivery(session, delivery_id, for_update=True)
        if delivery is None:
            raise not_found("Delivery")
        transition_delivery(session, delivery, new_status.value)
        session.flush()
    return delivery


def record_delivery_attempt(session: Session, delivery_id: UUID, failed: bool) -> Delivery:
    with session.begin():
        delivery = get_delivery(session, delivery_id, for_update=True)
        if delivery is None:
            raise not_found("Delivery")
        if delivery.status in {
            DeliveryStatus.DELIVERED.value,
            DeliveryStatus.RETURNED.value,
            DeliveryStatus.CANCELLED.value,
        }:
            raise conflict("delivery_not_active", "No attempt can be recorded for this delivery")
        delivery.number_of_attempts += 1
        if failed and delivery.status != DeliveryStatus.FAILED.value:
            transition_delivery(session, delivery, DeliveryStatus.FAILED.value)
        session.flush()
    return delivery
