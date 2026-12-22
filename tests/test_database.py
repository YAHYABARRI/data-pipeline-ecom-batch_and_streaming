from __future__ import annotations

from uuid import uuid4

import pytest
from sqlalchemy import inspect, text
from sqlalchemy.exc import IntegrityError

from db.models import Customer, Product
from db.seed import database_counts, seed_database
from db.session import SessionLocal, engine


pytestmark = pytest.mark.integration


REQUIRED_TABLES = {
    "customers",
    "categories",
    "products",
    "orders",
    "order_items",
    "carriers",
    "deliveries",
    "delivery_events",
    "returns",
}


@pytest.fixture(scope="session", autouse=True)
def require_database() -> None:
    try:
        with engine.connect() as connection:
            connection.execute(text("SELECT 1"))
    except Exception as error:  # pragma: no cover - environment-dependent
        pytest.skip(f"PostgreSQL is not available: {error}")


def test_all_operational_tables_exist() -> None:
    assert REQUIRED_TABLES.issubset(set(inspect(engine).get_table_names()))


def test_required_foreign_keys_exist() -> None:
    inspector = inspect(engine)
    assert {fk["referred_table"] for fk in inspector.get_foreign_keys("orders")} >= {
        "customers"
    }
    assert {fk["referred_table"] for fk in inspector.get_foreign_keys("products")} >= {
        "categories"
    }
    assert {fk["referred_table"] for fk in inspector.get_foreign_keys("delivery_events")} >= {
        "orders",
        "deliveries",
    }


def test_negative_product_price_is_rejected() -> None:
    with SessionLocal() as session:
        product = Product(
            category_id=uuid4(),
            sku=f"INVALID-{uuid4().hex[:8]}",
            name="Invalid product",
            price=-1,
            weight=1,
            stock_quantity=1,
        )
        session.add(product)
        with pytest.raises(IntegrityError):
            session.flush()


def test_duplicate_customer_email_is_rejected() -> None:
    email = f"duplicate-{uuid4().hex}@example.test"
    with SessionLocal() as session:
        session.add(
            Customer(
                name="First Customer",
                email=email,
                password_hash="test-hash",
            )
        )
        session.add(
            Customer(
                name="Second Customer",
                email=email,
                password_hash="test-hash",
            )
        )
        with pytest.raises(IntegrityError):
            session.flush()


def test_seed_is_idempotent() -> None:
    seed_database()
    before = database_counts()
    seed_database()
    after = database_counts()
    assert before == after
    assert after["customers"] >= 20
    assert after["categories"] >= 5
    assert after["products"] >= 50
    assert after["carriers"] >= 5


def test_delivery_events_is_append_only() -> None:
    with engine.connect() as connection:
        trigger_exists = connection.execute(
            text(
                """
                SELECT 1
                FROM pg_trigger
                WHERE tgname = 'delivery_events_append_only'
                """
            )
        ).scalar()
    assert trigger_exists == 1


def test_logical_replication_and_publication_are_configured() -> None:
    with engine.connect() as connection:
        assert connection.execute(text("SHOW wal_level")).scalar() == "logical"
        assert connection.execute(
            text("SELECT 1 FROM pg_publication WHERE pubname = 'ecommerce_cdc'")
        ).scalar() == 1
        tables = {
            row[0]
            for row in connection.execute(
                text(
                    """
                    SELECT tablename
                    FROM pg_publication_tables
                    WHERE pubname = 'ecommerce_cdc'
                    """
                )
            )
        }
    assert {
        "orders",
        "order_items",
        "products",
        "deliveries",
        "delivery_events",
        "carriers",
        "returns",
    }.issubset(tables)
