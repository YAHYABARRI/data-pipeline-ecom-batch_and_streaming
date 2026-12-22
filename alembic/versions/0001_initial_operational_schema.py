"""Create the operational e-commerce schema.

Revision ID: 0001_initial_operational_schema
Revises:
Create Date: 2026-12-15
"""

from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql


revision: str = "0001_initial_operational_schema"
down_revision: Union[str, None] = None
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


ORDER_STATUSES = (
    "CREATED",
    "PROCESSING",
    "SHIPPED",
    "OUT_FOR_DELIVERY",
    "DELIVERED",
    "CANCELLED",
)
DELIVERY_STATUSES = (
    "PENDING",
    "ASSIGNED",
    "SHIPPED",
    "OUT_FOR_DELIVERY",
    "DELIVERED",
    "FAILED",
    "CANCELLED",
)
RETURN_STATUSES = (
    "REQUESTED",
    "APPROVED",
    "REJECTED",
    "RECEIVED",
    "REFUNDED",
    "CANCELLED",
)


def _in_list(column: str, values: tuple[str, ...]) -> str:
    escaped = ", ".join(f"'{value}'" for value in values)
    return f"{column} IN ({escaped})"


def upgrade() -> None:
    op.execute("CREATE EXTENSION IF NOT EXISTS pgcrypto")

    op.create_table(
        "customers",
        sa.Column("customer_id", postgresql.UUID(as_uuid=True), server_default=sa.text("gen_random_uuid()"), nullable=False),
        sa.Column("name", sa.String(length=160), nullable=False),
        sa.Column("email", sa.String(length=320), nullable=False),
        sa.Column("password_hash", sa.String(length=255), nullable=False),
        sa.Column("phone", sa.String(length=32), nullable=True),
        sa.Column("city", sa.String(length=120), nullable=True),
        sa.Column("address", sa.String(length=255), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.PrimaryKeyConstraint("customer_id", name="pk_customers"),
        sa.UniqueConstraint("email", name="uq_customers_email"),
    )
    op.create_index("ix_customers_email_lower", "customers", [sa.text("lower(email)")], unique=True)

    op.create_table(
        "categories",
        sa.Column("category_id", postgresql.UUID(as_uuid=True), server_default=sa.text("gen_random_uuid()"), nullable=False),
        sa.Column("name", sa.String(length=100), nullable=False),
        sa.Column("description", sa.Text(), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.PrimaryKeyConstraint("category_id", name="pk_categories"),
        sa.UniqueConstraint("name", name="uq_categories_name"),
    )

    op.create_table(
        "carriers",
        sa.Column("carrier_id", postgresql.UUID(as_uuid=True), server_default=sa.text("gen_random_uuid()"), nullable=False),
        sa.Column("name", sa.String(length=120), nullable=False),
        sa.Column("contact_email", sa.String(length=320), nullable=True),
        sa.Column("contact_phone", sa.String(length=32), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.PrimaryKeyConstraint("carrier_id", name="pk_carriers"),
        sa.UniqueConstraint("name", name="uq_carriers_name"),
    )

    op.create_table(
        "products",
        sa.Column("product_id", postgresql.UUID(as_uuid=True), server_default=sa.text("gen_random_uuid()"), nullable=False),
        sa.Column("category_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("sku", sa.String(length=40), nullable=False),
        sa.Column("name", sa.String(length=160), nullable=False),
        sa.Column("description", sa.Text(), nullable=True),
        sa.Column("price", sa.Numeric(precision=16, scale=2), nullable=False),
        sa.Column("weight", sa.Numeric(precision=12, scale=2), nullable=False),
        sa.Column("stock_quantity", sa.Integer(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.CheckConstraint("price >= 0", name="ck_products_product_price_nonnegative"),
        sa.CheckConstraint("weight >= 0", name="ck_products_product_weight_nonnegative"),
        sa.CheckConstraint("stock_quantity >= 0", name="ck_products_product_stock_nonnegative"),
        sa.ForeignKeyConstraint(["category_id"], ["categories.category_id"], name="fk_products_category_id_categories", ondelete="RESTRICT"),
        sa.PrimaryKeyConstraint("product_id", name="pk_products"),
        sa.UniqueConstraint("sku", name="uq_products_sku"),
    )
    op.create_index("ix_products_category_id", "products", ["category_id"])

    op.create_table(
        "orders",
        sa.Column("order_id", postgresql.UUID(as_uuid=True), server_default=sa.text("gen_random_uuid()"), nullable=False),
        sa.Column("order_reference", sa.String(length=40), nullable=False),
        sa.Column("customer_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("order_date", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.Column("total_amount", sa.Numeric(precision=16, scale=2), nullable=False),
        sa.Column("currency", sa.CHAR(length=3), nullable=False),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("source_system", sa.String(length=32), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.CheckConstraint("total_amount >= 0", name="ck_orders_order_total_nonnegative"),
        sa.CheckConstraint("currency = upper(currency) AND length(currency) = 3", name="ck_orders_order_currency_iso3"),
        sa.CheckConstraint(_in_list("status", ORDER_STATUSES), name="ck_orders_order_status_valid"),
        sa.ForeignKeyConstraint(["customer_id"], ["customers.customer_id"], name="fk_orders_customer_id_customers", ondelete="RESTRICT"),
        sa.PrimaryKeyConstraint("order_id", name="pk_orders"),
        sa.UniqueConstraint("order_reference", name="uq_orders_order_reference"),
    )
    op.create_index("ix_orders_customer_id", "orders", ["customer_id"])
    op.create_index("ix_orders_order_date", "orders", ["order_date"])
    op.create_index("ix_orders_status", "orders", ["status"])

    op.create_table(
        "order_items",
        sa.Column("order_item_id", postgresql.UUID(as_uuid=True), server_default=sa.text("gen_random_uuid()"), nullable=False),
        sa.Column("order_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("product_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("quantity", sa.Integer(), nullable=False),
        sa.Column("unit_price", sa.Numeric(precision=16, scale=2), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.CheckConstraint("quantity > 0", name="ck_order_items_order_item_quantity_positive"),
        sa.CheckConstraint("unit_price >= 0", name="ck_order_items_order_item_unit_price_nonnegative"),
        sa.ForeignKeyConstraint(["order_id"], ["orders.order_id"], name="fk_order_items_order_id_orders", ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["product_id"], ["products.product_id"], name="fk_order_items_product_id_products", ondelete="RESTRICT"),
        sa.PrimaryKeyConstraint("order_item_id", name="pk_order_items"),
    )
    op.create_index("ix_order_items_order_id", "order_items", ["order_id"])
    op.create_index("ix_order_items_product_id", "order_items", ["product_id"])

    op.create_table(
        "deliveries",
        sa.Column("delivery_id", postgresql.UUID(as_uuid=True), server_default=sa.text("gen_random_uuid()"), nullable=False),
        sa.Column("order_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("carrier_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("shipping_cost", sa.Numeric(precision=16, scale=2), nullable=False),
        sa.Column("distance", sa.Numeric(precision=12, scale=2), nullable=False),
        sa.Column("promised_delivery_date", sa.DateTime(timezone=True), nullable=True),
        sa.Column("actual_delivery_date", sa.DateTime(timezone=True), nullable=True),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("number_of_attempts", sa.Integer(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.CheckConstraint("shipping_cost >= 0", name="ck_deliveries_delivery_shipping_cost_nonnegative"),
        sa.CheckConstraint("distance >= 0", name="ck_deliveries_delivery_distance_nonnegative"),
        sa.CheckConstraint("number_of_attempts >= 0", name="ck_deliveries_delivery_attempts_nonnegative"),
        sa.CheckConstraint(_in_list("status", DELIVERY_STATUSES), name="ck_deliveries_delivery_status_valid"),
        sa.ForeignKeyConstraint(["carrier_id"], ["carriers.carrier_id"], name="fk_deliveries_carrier_id_carriers", ondelete="RESTRICT"),
        sa.ForeignKeyConstraint(["order_id"], ["orders.order_id"], name="fk_deliveries_order_id_orders", ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("delivery_id", name="pk_deliveries"),
        sa.UniqueConstraint("order_id", name="uq_deliveries_order_id"),
    )
    op.create_index("ix_deliveries_status", "deliveries", ["status"])
    op.create_index("ix_deliveries_promised_date", "deliveries", ["promised_delivery_date"])

    op.create_table(
        "delivery_events",
        sa.Column("event_id", postgresql.UUID(as_uuid=True), server_default=sa.text("gen_random_uuid()"), nullable=False),
        sa.Column("order_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("delivery_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("previous_status", sa.String(length=32), nullable=True),
        sa.Column("new_status", sa.String(length=32), nullable=False),
        sa.Column("event_timestamp", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.CheckConstraint(_in_list("new_status", DELIVERY_STATUSES), name="ck_delivery_events_delivery_event_new_status_valid"),
        sa.CheckConstraint(
            "previous_status IS NULL OR " + _in_list("previous_status", DELIVERY_STATUSES),
            name="ck_delivery_events_delivery_event_previous_status_valid",
        ),
        sa.ForeignKeyConstraint(["delivery_id"], ["deliveries.delivery_id"], name="fk_delivery_events_delivery_id_deliveries", ondelete="RESTRICT"),
        sa.ForeignKeyConstraint(["order_id"], ["orders.order_id"], name="fk_delivery_events_order_id_orders", ondelete="RESTRICT"),
        sa.PrimaryKeyConstraint("event_id", name="pk_delivery_events"),
    )
    op.create_index("ix_delivery_events_order_time", "delivery_events", ["order_id", "event_timestamp"])
    op.create_index("ix_delivery_events_delivery_time", "delivery_events", ["delivery_id", "event_timestamp"])

    op.create_table(
        "returns",
        sa.Column("return_id", postgresql.UUID(as_uuid=True), server_default=sa.text("gen_random_uuid()"), nullable=False),
        sa.Column("order_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("return_reason", sa.String(length=255), nullable=False),
        sa.Column("return_status", sa.String(length=32), nullable=False),
        sa.Column("request_timestamp", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.CheckConstraint("length(trim(return_reason)) > 0", name="ck_returns_return_reason_not_blank"),
        sa.CheckConstraint(_in_list("return_status", RETURN_STATUSES), name="ck_returns_return_status_valid"),
        sa.ForeignKeyConstraint(["order_id"], ["orders.order_id"], name="fk_returns_order_id_orders", ondelete="RESTRICT"),
        sa.PrimaryKeyConstraint("return_id", name="pk_returns"),
    )
    op.create_index("ix_returns_order_id", "returns", ["order_id"])
    op.create_index("ix_returns_status", "returns", ["return_status"])

    op.execute(
        """
        CREATE OR REPLACE FUNCTION set_updated_at()
        RETURNS TRIGGER AS $$
        BEGIN
            NEW.updated_at = now();
            RETURN NEW;
        END;
        $$ LANGUAGE plpgsql;
        """
    )
    for table in ("customers", "categories", "products", "orders", "order_items", "carriers", "deliveries", "returns"):
        op.execute(
            f"CREATE TRIGGER {table}_set_updated_at "
            f"BEFORE UPDATE ON {table} FOR EACH ROW EXECUTE FUNCTION set_updated_at()"
        )

    op.execute(
        """
        CREATE OR REPLACE FUNCTION prevent_delivery_event_mutation()
        RETURNS TRIGGER AS $$
        BEGIN
            RAISE EXCEPTION 'delivery_events is append-only; % is not allowed', TG_OP;
        END;
        $$ LANGUAGE plpgsql;
        """
    )
    op.execute(
        """
        CREATE TRIGGER delivery_events_append_only
        BEFORE UPDATE OR DELETE ON delivery_events
        FOR EACH ROW EXECUTE FUNCTION prevent_delivery_event_mutation()
        """
    )


def downgrade() -> None:
    op.execute("DROP TRIGGER IF EXISTS delivery_events_append_only ON delivery_events")
    op.execute("DROP FUNCTION IF EXISTS prevent_delivery_event_mutation()")
    for table in ("customers", "categories", "products", "orders", "order_items", "carriers", "deliveries", "returns"):
        op.execute(f"DROP TRIGGER IF EXISTS {table}_set_updated_at ON {table}")
    op.execute("DROP FUNCTION IF EXISTS set_updated_at()")

    op.drop_index("ix_returns_status", table_name="returns")
    op.drop_index("ix_returns_order_id", table_name="returns")
    op.drop_table("returns")
    op.drop_index("ix_delivery_events_delivery_time", table_name="delivery_events")
    op.drop_index("ix_delivery_events_order_time", table_name="delivery_events")
    op.drop_table("delivery_events")
    op.drop_index("ix_deliveries_promised_date", table_name="deliveries")
    op.drop_index("ix_deliveries_status", table_name="deliveries")
    op.drop_table("deliveries")
    op.drop_index("ix_order_items_product_id", table_name="order_items")
    op.drop_index("ix_order_items_order_id", table_name="order_items")
    op.drop_table("order_items")
    op.drop_index("ix_orders_status", table_name="orders")
    op.drop_index("ix_orders_order_date", table_name="orders")
    op.drop_index("ix_orders_customer_id", table_name="orders")
    op.drop_table("orders")
    op.drop_index("ix_products_category_id", table_name="products")
    op.drop_table("products")
    op.drop_table("carriers")
    op.drop_table("categories")
    op.drop_index("ix_customers_email_lower", table_name="customers")
    op.drop_table("customers")
    op.execute("DROP EXTENSION IF EXISTS pgcrypto")
