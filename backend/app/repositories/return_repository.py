from __future__ import annotations

from uuid import UUID

from sqlalchemy import select
from sqlalchemy.orm import Session, joinedload

from db.models import Customer, ReturnRequest


def get_return(
    session: Session, return_id: UUID, *, for_update: bool = False
) -> ReturnRequest | None:
    statement = (
        select(ReturnRequest)
        .options(joinedload(ReturnRequest.order))
        .where(ReturnRequest.return_id == return_id)
    )
    if for_update:
        statement = statement.with_for_update(of=ReturnRequest)
    return session.scalar(statement)


def list_returns(
    session: Session,
    *,
    customer: Customer,
    offset: int,
    limit: int,
) -> list[ReturnRequest]:
    statement = (
        select(ReturnRequest)
        .options(joinedload(ReturnRequest.order))
        .order_by(ReturnRequest.request_timestamp.desc())
        .offset(offset)
        .limit(limit)
    )
    if customer.role == "CUSTOMER":
        statement = statement.where(ReturnRequest.order.has(customer_id=customer.customer_id))
    return list(session.scalars(statement).all())
