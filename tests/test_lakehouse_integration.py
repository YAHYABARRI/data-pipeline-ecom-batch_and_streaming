"""Opt-in local Delta tests; MinIO/Kafka tests require the Docker stack."""

import os

import pytest


pytestmark = pytest.mark.integration

if os.getenv("LAKEHOUSE_TESTS_ENABLED") != "1":
    pytest.skip("set LAKEHOUSE_TESTS_ENABLED=1 to run local Delta integration tests", allow_module_level=True)

pyspark = pytest.importorskip("pyspark")
pytest.importorskip("delta")

from delta.tables import DeltaTable  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402

from streaming.lakehouse.delta_utils import insert_only, upsert_current_state  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder
        .master("local[2]")
        .appName("phase7-local-delta-tests")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )
    yield session
    session.stop()


def test_delta_insert_only_is_replay_safe(spark, tmp_path):
    path = str(tmp_path / "events")
    frame = spark.createDataFrame([("event-1", "orders")], ["event_id", "source_table"])

    insert_only(frame, path, ("event_id",))
    insert_only(frame, path, ("event_id",))

    assert DeltaTable.forPath(spark, path).toDF().count() == 1


def test_current_state_merge_keeps_newer_source_order(spark, tmp_path):
    path = str(tmp_path / "current_state")
    columns = ["entity_id", "source_lsn", "source_offset", "status"]
    newer = spark.createDataFrame([("order-1", 20, 20, "DELIVERED")], columns)
    older = spark.createDataFrame([("order-1", 10, 10, "CREATED")], columns)

    upsert_current_state(newer, path)
    upsert_current_state(older, path)

    row = DeltaTable.forPath(spark, path).toDF().first()
    assert row.status == "DELIVERED"
