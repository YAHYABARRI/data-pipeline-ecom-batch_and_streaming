from __future__ import annotations

from datetime import datetime, timezone
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.orm import Session

from db.models import Customer, DeliveryStatus, ReturnRequest, ReturnStatus

from backend.app.core.errors import conflict, forbidden, not_found
from backend.app.repositories.order_repository import get_order_items_for_update
from backend.app.repositories.return_repository import get_return
from backend.app.schemas.returns import ReturnCreate


ACTIVE_RETURN_STATUSES = {ReturnStatus.REQUESTED.value, ReturnStatus.APPROVED.value}
VALID_RETURN_TRANSITIONS: dict[str, set[str]] = {
    ReturnStatus.REQUESTED.value: {
        ReturnStatus.APPROVED.value,
        ReturnStatus.REJECTED.value,
        ReturnStatus.CANCELLED.value,
    },
    ReturnStatus.APPROVED.value: {
        ReturnStatus.COMPLETED.value,
        ReturnStatus.REJECTED.value,
    },
    ReturnStatus.COMPLETED.value: set(),
    ReturnStatus.REJECTED.value: set(),
    ReturnStatus.CANCELLED.value: set(),
    ReturnStatus.RECEIVED.value: {ReturnStatus.COMPLETED.value},
    ReturnStatus.REFUNDED.value: set(),
}


def create_return(session: Session, customer: Customer, order_id: UUID, data: ReturnCreate) -> ReturnRequest:
    with session.begin():
        from backend.app.repositories.order_repository import get_order

        order = get_order(session, order_id, for_update=True)
        if order is None:
            raise not_found("Order")
        if customer.role == "CUSTOMER" and order.customer_id != customer.customer_id:
            raise forbidden()
        if order.status != "DELIVERED" or not order.delivery or order.delivery.status != DeliveryStatus.DELIVERED.value:
            raise conflict("return_not_allowed", "Returns can only be requested for delivered orders")
        existing = session.scalar(
            select(ReturnRequest)
            .where(ReturnRequest.order_id == order_id)
            .where(ReturnRequest.return_status.not_in({ReturnStatus.REJECTED.value, ReturnStatus.CANCELLED.value}))
            .with_for_update()
        )
        if existing is not None:
            raise conflict("active_return_exists", "An active or completed return already exists for this order")
        return_request = ReturnRequest(
            order_id=order_id,
            return_reason=data.return_reason.strip(),
            return_status=ReturnStatus.REQUESTED.value,
        )
        session.add(return_request)
        session.flush()
    return return_request


def update_return_status(
    session: Session, return_id: UUID, new_status: ReturnStatus
) -> ReturnRequest:
    with session.begin():
        return_request = get_return(session, return_id, for_update=True)
        if return_request is None:
            raise not_found("Return")
        current = return_request.return_status
        if new_status.value not in VALID_RETURN_TRANSITIONS.get(current, set()):
            raise conflict(
                "invalid_return_transition",
                f"Cannot transition return from {current} to {new_status.value}",
            )
        if new_status.value == ReturnStatus.COMPLETED.value:
            if return_request.order.status != "DELIVERED":
                raise conflict("return_not_completeable", "Only delivered orders can be completed as returned")
            items = get_order_items_for_update(session, return_request.order_id)
            if return_request.inventory_restocked_at is None:
                for item in items:
                    item.product.stock_quantity += item.quantity
                return_request.inventory_restocked_at = datetime.now(timezone.utc)
            if return_request.order.delivery and return_request.order.delivery.status == DeliveryStatus.DELIVERED.value:
                from backend.app.services.delivery_service import transition_delivery

                transition_delivery(session, return_request.order.delivery, DeliveryStatus.RETURNED.value)
        return_request.return_status = new_status.value
        session.flush()
    return return_request
