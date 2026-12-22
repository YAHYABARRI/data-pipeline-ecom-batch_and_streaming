from __future__ import annotations

import json

import pytest


pyspark = pytest.importorskip("pyspark")
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql.types import LongType, StringType, StructField, StructType  # noqa: E402

from streaming.transformations.cdc_parser import parse_cdc_messages  # noqa: E402
from streaming.transformations.deduplication import add_event_identity  # noqa: E402
from streaming.transformations.normalization import normalize_events  # noqa: E402
from streaming.transformations.validation import add_validation_columns  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .appName("streaming-unit-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield session
    session.stop()


def _event(operation: str = "c", after: dict | None = None, before: dict | None = None) -> str:
    return json.dumps({
        "schema": {"type": "struct"},
        "payload": {
            "before": before,
            "after": after,
            "source": {"table": "orders", "lsn": 123, "txId": 9, "snapshot": "false"},
            "op": operation,
            "ts_ms": 1760000000000,
            "transaction": {"id": "9:123", "total_order": 1, "data_collection_order": 1},
        },
    })


def _raw(spark: SparkSession, values: list[str | None]):
    schema = StructType([
        StructField("raw_key", StringType(), True),
        StructField("raw_value", StringType(), True),
        StructField("source_topic", StringType(), False),
        StructField("source_partition", LongType(), False),
        StructField("source_offset", LongType(), False),
        StructField("kafka_timestamp", StringType(), True),
        StructField("kafka_timestamp_type", LongType(), True),
    ])
    return spark.createDataFrame(
        [(None, value, "ecommerce.public.orders", 0, index, "2026-01-01T00:00:00Z", None) for index, value in enumerate(values)],
        schema,
    )


def test_cdc_parser_supports_insert_update_delete_snapshot_and_tombstone(spark: SparkSession) -> None:
    row = {"order_id": "o-1", "order_date": "2026-01-01T00:00:00Z", "total_amount": "12.50", "currency": "EUR", "status": "CREATED"}
    messages = [_event("c", row), _event("u", {**row, "status": "PROCESSING"}, row), _event("d", None, row), _event("r", row), None]
    parsed = parse_cdc_messages(_raw(spark, messages)).collect()
    assert [item.operation for item in parsed[:4]] == ["c", "u", "d", "r"]
    assert parsed[-1].is_tombstone is True


def test_validation_rejects_negative_order_quantity(spark: SparkSession) -> None:
    raw = _raw(spark, [_event("c", {"order_id": "o-1", "status": "CREATED", "total_amount": "12.50"})])
    validated = add_validation_columns(parse_cdc_messages(raw)).collect()[0]
    assert validated.is_valid is True

    bad = _raw(spark, [json.dumps({
        "payload": {
            "before": None,
            "after": {"order_item_id": "i-1", "order_id": "o-1", "product_id": "p-1", "quantity": "0", "unit_price": "1.00"},
            "source": {"table": "order_items", "lsn": 124, "txId": 9, "snapshot": "false"},
            "op": "c",
            "ts_ms": 1760000000000,
        }
    })])
    rejected = add_validation_columns(parse_cdc_messages(bad)).collect()[0]
    assert rejected.is_valid is False
    assert "non_positive_quantity" in rejected.validation_reason


def test_normalization_and_bounded_identity_are_stable(spark: SparkSession) -> None:
    events = add_validation_columns(parse_cdc_messages(_raw(spark, [_event("c", {"order_id": "o-1", "order_date": "2026-01-01T00:00:00Z", "total_amount": "12.50", "currency": "EUR", "status": "CREATED"})])))
    normalized = normalize_events(add_event_identity(events.filter("is_valid")))
    result = normalized.collect()[0]
    assert result.id_commande == "o-1"
    assert str(result.montant_commande) == "12.50"
    assert result.source_system == "operational"
