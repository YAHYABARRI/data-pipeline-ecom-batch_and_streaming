from __future__ import annotations


from pyspark.sql import SparkSession

from reconciliation.config import ReconciliationConfig
from reconciliation.delta_helpers import is_delta_table
from reconciliation.paths import ReconciliationPaths


def check_sources(
    spark: SparkSession,
    config: ReconciliationConfig,
    paths: ReconciliationPaths,
) -> dict[str, object]:
    """Check source availability without changing any source or target table."""
    historical = {"path": config.historical_silver_path, "available": False, "rows": 0}
    try:
        frame = (
            spark.read.option("recursiveFileLookup", "true")
            .option("pathGlobFilter", "*.parquet")
            .parquet(config.historical_silver_path)
        )
        historical["available"] = True
        historical["rows"] = frame.count()
    except Exception as error:
        historical["error"] = str(error)

    operational_tables = {}
    for table in ("orders", "order_items", "products", "deliveries", "delivery_events", "carriers", "returns"):
        path = f"{config.operational_event_root.rstrip('/')}/{table}/events"
        operational_tables[table] = {
            "path": path,
            "available": is_delta_table(spark, path),
        }
    operational_available = any(value["available"] for value in operational_tables.values())
    status = "ready" if historical["available"] else "historical_source_missing"
    if historical["available"] and not operational_available:
        status = "ready_streaming_idle"
    return {
        "status": status,
        "historical": historical,
        "operational": operational_tables,
        "unified_orders_initialized": is_delta_table(spark, paths.fact("fact_orders")),
    }
