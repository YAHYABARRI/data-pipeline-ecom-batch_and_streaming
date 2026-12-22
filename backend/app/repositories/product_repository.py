from __future__ import annotations

from uuid import UUID

from sqlalchemy import or_, select
from sqlalchemy.orm import Session, joinedload

from db.models import Category, Product


def get_product(session: Session, product_id: UUID, include_inactive: bool = False) -> Product | None:
    statement = (
        select(Product)
        .options(joinedload(Product.category))
        .where(Product.product_id == product_id)
    )
    if not include_inactive:
        statement = statement.where(Product.is_active.is_(True))
    return session.scalar(statement)


def list_products(
    session: Session,
    *,
    category_id: UUID | None,
    search: str | None,
    offset: int,
    limit: int,
    include_inactive: bool = False,
) -> list[Product]:
    statement = select(Product).options(joinedload(Product.category))
    if not include_inactive:
        statement = statement.where(Product.is_active.is_(True))
    if category_id:
        statement = statement.where(Product.category_id == category_id)
    if search:
        pattern = f"%{search.strip()}%"
        statement = statement.where(
            or_(Product.name.ilike(pattern), Product.sku.ilike(pattern))
        )
    return list(
        session.scalars(
            statement.order_by(Product.name).offset(offset).limit(limit)
        ).all()
    )


def list_categories(session: Session) -> list[Category]:
    return list(session.scalars(select(Category).order_by(Category.name)).all())
