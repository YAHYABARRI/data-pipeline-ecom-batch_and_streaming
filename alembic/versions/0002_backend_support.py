"""Add backend roles, soft deletion, idempotency, and return states.

Revision ID: 0002_backend_support
Revises: 0001_initial_operational_schema
Create Date: 2026-12-15
"""

from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


revision: str = "0002_backend_support"
down_revision: Union[str, None] = "0001_initial_operational_schema"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "customers",
        sa.Column(
            "role",
            sa.String(length=16),
            server_default=sa.text("'CUSTOMER'"),
            nullable=False,
        ),
    )
    op.create_check_constraint(
        "ck_customers_customer_role_valid",
        "customers",
        "role IN ('CUSTOMER', 'ADMIN', 'MANAGER')",
    )

    op.add_column(
        "products",
        sa.Column("is_active", sa.Boolean(), server_default=sa.text("true"), nullable=False),
    )

    op.add_column("orders", sa.Column("idempotency_key", sa.String(length=128)))
    op.create_index(
        "uq_orders_customer_id_idempotency_key",
        "orders",
        ["customer_id", "idempotency_key"],
        unique=True,
        postgresql_where=sa.text("idempotency_key IS NOT NULL"),
    )

    op.drop_constraint(
        "ck_deliveries_delivery_status_valid", "deliveries", type_="check"
    )
    op.create_check_constraint(
        "ck_deliveries_delivery_status_valid",
        "deliveries",
        "status IN ('PENDING', 'ASSIGNED', 'SHIPPED', 'OUT_FOR_DELIVERY', 'DELIVERED', 'FAILED', 'RETURNED', 'CANCELLED')",
    )

    op.drop_constraint(
        "ck_delivery_events_delivery_event_new_status_valid",
        "delivery_events",
        type_="check",
    )
    op.drop_constraint(
        "ck_delivery_events_delivery_event_previous_status_valid",
        "delivery_events",
        type_="check",
    )
    op.create_check_constraint(
        "ck_delivery_events_delivery_event_new_status_valid",
        "delivery_events",
        "new_status IN ('PENDING', 'ASSIGNED', 'SHIPPED', 'OUT_FOR_DELIVERY', 'DELIVERED', 'FAILED', 'RETURNED', 'CANCELLED')",
    )
    op.create_check_constraint(
        "ck_delivery_events_delivery_event_previous_status_valid",
        "delivery_events",
        "previous_status IS NULL OR previous_status IN ('PENDING', 'ASSIGNED', 'SHIPPED', 'OUT_FOR_DELIVERY', 'DELIVERED', 'FAILED', 'RETURNED', 'CANCELLED')",
    )

    op.add_column(
        "returns",
        sa.Column("inventory_restocked_at", sa.DateTime(timezone=True)),
    )
    op.drop_constraint("ck_returns_return_status_valid", "returns", type_="check")
    op.create_check_constraint(
        "ck_returns_return_status_valid",
        "returns",
        "return_status IN ('REQUESTED', 'APPROVED', 'COMPLETED', 'REJECTED', 'RECEIVED', 'REFUNDED', 'CANCELLED')",
    )
    op.create_index(
        "uq_returns_active_order_id",
        "returns",
        ["order_id"],
        unique=True,
        postgresql_where=sa.text("return_status IN ('REQUESTED', 'APPROVED')"),
    )


def downgrade() -> None:
    op.drop_index("uq_returns_active_order_id", table_name="returns")
    op.drop_constraint("ck_returns_return_status_valid", "returns", type_="check")
    op.create_check_constraint(
        "ck_returns_return_status_valid",
        "returns",
        "return_status IN ('REQUESTED', 'APPROVED', 'REJECTED', 'RECEIVED', 'REFUNDED', 'CANCELLED')",
    )
    op.drop_column("returns", "inventory_restocked_at")

    op.drop_constraint(
        "ck_delivery_events_delivery_event_new_status_valid",
        "delivery_events",
        type_="check",
    )
    op.drop_constraint(
        "ck_delivery_events_delivery_event_previous_status_valid",
        "delivery_events",
        type_="check",
    )
    op.create_check_constraint(
        "ck_delivery_events_delivery_event_new_status_valid",
        "delivery_events",
        "new_status IN ('PENDING', 'ASSIGNED', 'SHIPPED', 'OUT_FOR_DELIVERY', 'DELIVERED', 'FAILED', 'CANCELLED')",
    )
    op.create_check_constraint(
        "ck_delivery_events_delivery_event_previous_status_valid",
        "delivery_events",
        "previous_status IS NULL OR previous_status IN ('PENDING', 'ASSIGNED', 'SHIPPED', 'OUT_FOR_DELIVERY', 'DELIVERED', 'FAILED', 'CANCELLED')",
    )

    op.drop_constraint("ck_deliveries_delivery_status_valid", "deliveries", type_="check")
    op.create_check_constraint(
        "ck_deliveries_delivery_status_valid",
        "deliveries",
        "status IN ('PENDING', 'ASSIGNED', 'SHIPPED', 'OUT_FOR_DELIVERY', 'DELIVERED', 'FAILED', 'CANCELLED')",
    )

    op.drop_index("uq_orders_customer_id_idempotency_key", table_name="orders")
    op.drop_column("orders", "idempotency_key")
    op.drop_column("products", "is_active")
    op.drop_constraint("ck_customers_customer_role_valid", "customers", type_="check")
    op.drop_column("customers", "role")
