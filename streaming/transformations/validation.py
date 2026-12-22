from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    array,
    array_join,
    col,
    element_at,
    lit,
    when,
)

from streaming.schemas.cdc_schema import VALID_OPERATIONS


ORDER_STATUSES = ("CREATED", "PROCESSING", "SHIPPED", "OUT_FOR_DELIVERY", "DELIVERED", "CANCELLED")
DELIVERY_STATUSES = ("PENDING", "ASSIGNED", "SHIPPED", "OUT_FOR_DELIVERY", "DELIVERED", "FAILED", "RETURNED", "CANCELLED")
RETURN_STATUSES = ("REQUESTED", "APPROVED", "COMPLETED", "REJECTED", "RECEIVED", "REFUNDED", "CANCELLED")


def _row_for_operation() -> str:
    return "before_row"


def add_validation_columns(events: DataFrame) -> DataFrame:
    row = when(col("operation") == "d", col("before_row")).otherwise(col("after_row"))
    identifier = (
        when(col("source_topic").endswith("orders"), element_at(row, "order_id"))
        .when(col("source_topic").endswith("order_items"), element_at(row, "order_item_id"))
        .when(col("source_topic").endswith("products"), element_at(row, "product_id"))
        .when(col("source_topic").endswith("deliveries"), element_at(row, "delivery_id"))
        .when(col("source_topic").endswith("delivery_events"), element_at(row, "event_id"))
        .when(col("source_topic").endswith("carriers"), element_at(row, "carrier_id"))
        .when(col("source_topic").endswith("returns"), element_at(row, "return_id"))
    )
    requires_after = col("operation").isin("c", "u", "r")
    invalid_reasons = array(
        when(~col("json_valid") & ~col("is_tombstone"), lit("malformed_json")),
        when(~col("is_tombstone") & col("operation").isNull(), lit("missing_operation")),
        when(~col("is_tombstone") & ~col("operation").isin(*VALID_OPERATIONS), lit("invalid_operation")),
        when(~col("is_tombstone") & requires_after & col("after_row").isNull(), lit("missing_after_image")),
        when(~col("is_tombstone") & (col("operation") == "d") & col("before_row").isNull(), lit("missing_before_image")),
        when(~col("is_tombstone") & identifier.isNull(), lit("missing_primary_identifier")),
        when(~col("is_tombstone") & col("debezium_ts_ms").isNull(), lit("missing_database_timestamp")),
        when(col("source_topic").endswith("orders") & ~element_at(row, "status").isin(*ORDER_STATUSES), lit("invalid_order_status")),
        when(col("source_topic").endswith("deliveries") & ~element_at(row, "status").isin(*DELIVERY_STATUSES), lit("invalid_delivery_status")),
        when(col("source_topic").endswith("returns") & ~element_at(row, "return_status").isin(*RETURN_STATUSES), lit("invalid_return_status")),
        when(col("source_topic").endswith("order_items") & (element_at(row, "quantity").cast("int") <= 0), lit("non_positive_quantity")),
        when(col("source_topic").endswith("products") & (element_at(row, "price").cast("decimal(18,2)") < 0), lit("negative_product_price")),
        when(col("source_topic").endswith("products") & (element_at(row, "weight").cast("decimal(18,2)") < 0), lit("negative_product_weight")),
        when(col("source_topic").endswith("products") & (element_at(row, "stock_quantity").cast("int") < 0), lit("negative_stock_quantity")),
        when(col("source_topic").endswith("deliveries") & (element_at(row, "shipping_cost").cast("decimal(18,2)") < 0), lit("negative_shipping_cost")),
        when(col("source_topic").endswith("deliveries") & (element_at(row, "number_of_attempts").cast("int") < 0), lit("negative_delivery_attempts")),
    )
    reasons = array_join(invalid_reasons, ",")
    return (
        events
        .withColumn("entity_id", identifier)
        .withColumn("validation_reason", reasons)
        .withColumn("is_valid", (~col("is_tombstone")) & (reasons == ""))
    )
