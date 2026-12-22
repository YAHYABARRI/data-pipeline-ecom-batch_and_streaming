from __future__ import annotations

import logging
from decimal import Decimal
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, count, count_distinct, sum as spark_sum, when

from reconciliation.config import ReconciliationConfig
from reconciliation.delta_helpers import is_delta_table
from reconciliation.paths import ReconciliationPaths


LOGGER = logging.getLogger("ecommerce.reconciliation.quality")


FACT_KEYS = {
    "fact_orders": "id_commande_global",
    "fact_order_items": "id_ligne_commande_global",
    "fact_deliveries": "id_livraison_global",
    "fact_delivery_events": "id_evenement_global",
    "fact_returns": "id_retour_global",
}


def _decimal(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, Decimal):
        return format(value, "f")
    return str(value)


def fact_quality(spark: SparkSession, paths: ReconciliationPaths) -> dict[str, dict[str, Any]]:
    result: dict[str, dict[str, Any]] = {}
    for fact_name, key in FACT_KEYS.items():
        path = paths.fact(fact_name)
        if not is_delta_table(spark, path):
            result[fact_name] = {"status": "missing", "rows": 0, "duplicates": 0}
            continue
        frame = spark.read.format("delta").load(path)
        mapping_columns = [column for column in frame.columns if column.endswith("_mapping_status")]
        counts = frame.agg(
            count("*").alias("rows"),
            count(when(~col("is_deleted"), 1)).alias("active_rows"),
            count_distinct(key).alias("distinct_business_keys"),
            count(when(col(key).isNull(), 1)).alias("missing_business_keys"),
            *(count(when(col(column) == "unmapped", 1)).alias(column) for column in mapping_columns),
        ).first()
        result[fact_name] = {
            "status": "ok",
            "rows": counts.rows,
            "active_rows": counts.active_rows,
            "distinct_business_keys": counts.distinct_business_keys,
            "duplicates": max(counts.rows - counts.distinct_business_keys, 0),
            "missing_business_keys": counts.missing_business_keys,
            "unmapped_status_or_category_rows": sum(counts[column] for column in mapping_columns),
        }
    return result


def referential_integrity(spark: SparkSession, paths: ReconciliationPaths) -> dict[str, int]:
    orders = spark.read.format("delta").load(paths.fact("fact_orders")).filter(~col("is_deleted")).select("id_commande_global").distinct()
    checks = {
        "order_items_without_order": ("fact_order_items", "id_commande_global"),
        "deliveries_without_order": ("fact_deliveries", "id_commande_global"),
        "delivery_events_without_order": ("fact_delivery_events", "id_commande_global"),
        "returns_without_order": ("fact_returns", "id_commande_global"),
    }
    results = {}
    for name, (fact_name, key) in checks.items():
        frame = spark.read.format("delta").load(paths.fact(fact_name)).filter((~col("is_deleted")) & col(key).isNotNull())
        results[name] = frame.join(orders, frame[key] == orders.id_commande_global, "leftanti").count()
    return results


def source_quality(frame: DataFrame, key: str) -> dict[str, Any]:
    return {
        "rows": frame.count(),
        "distinct_keys": frame.select(key).where(col(key).isNotNull()).distinct().count(),
        "null_keys": frame.filter(col(key).isNull()).count(),
    }


def _jdbc_query(spark: SparkSession, config: ReconciliationConfig, sql: str) -> DataFrame:
    return (
        spark.read.format("jdbc")
        .option("url", config.postgres_jdbc_url)
        .option("dbtable", f"({sql}) AS reconciliation_snapshot")
        .option("user", config.postgres_user)
        .option("password", config.postgres_password)
        .option("driver", "org.postgresql.Driver")
        .option("fetchsize", "1000")
        .load()
    )


def postgres_snapshot(spark: SparkSession, config: ReconciliationConfig) -> dict[str, Any]:
    """Read PostgreSQL through JDBC only; this module never writes to the DB."""
    queries = {
        "orders": "SELECT COUNT(*) AS row_count, COALESCE(SUM(total_amount), 0) AS amount_total FROM orders",
        "deliveries": "SELECT COUNT(*) AS row_count FROM deliveries",
        "returns": "SELECT COUNT(*) AS row_count FROM returns",
    }
    snapshot: dict[str, Any] = {}
    try:
        for name, query in queries.items():
            row = _jdbc_query(spark, config, query).first().asDict()
            snapshot[name] = {
                key: (_decimal(value) if key == "amount_total" else value)
                for key, value in row.items()
            }
        snapshot["status"] = "ok"
    except Exception as error:  # pragma: no cover - depends on external services
        LOGGER.warning("PostgreSQL reconciliation snapshot unavailable: %s", error)
        snapshot = {"status": "unavailable", "error": str(error)}
    return snapshot


def compare_operational_postgres(
    spark: SparkSession,
    config: ReconciliationConfig,
    paths: ReconciliationPaths,
) -> dict[str, Any]:
    postgres = postgres_snapshot(spark, config)
    if postgres.get("status") != "ok":
        return {"postgres": postgres, "comparisons": [], "status": "unavailable"}
    orders = spark.read.format("delta").load(paths.fact("fact_orders")).filter((col("source_system") == "operational") & (~col("is_deleted")))
    deliveries = spark.read.format("delta").load(paths.fact("fact_deliveries")).filter((col("source_system") == "operational") & (~col("is_deleted")))
    returns = spark.read.format("delta").load(paths.fact("fact_returns")).filter((col("source_system") == "operational") & (~col("is_deleted")))
    order_row = orders.agg(count("id_commande_global").alias("row_count"), spark_sum("montant_commande").alias("amount_total")).first().asDict()
    target_amount = order_row["amount_total"] or Decimal("0")
    postgres_amount = Decimal(postgres["orders"]["amount_total"])
    delivery_count = deliveries.count()
    return_count = returns.count()
    comparisons = [
        {
            "table": "orders",
            "target_count": order_row["row_count"],
            "postgres_count": postgres["orders"]["row_count"],
            "count_difference": order_row["row_count"] - postgres["orders"]["row_count"],
            "target_amount_total": _decimal(order_row["amount_total"]),
            "postgres_amount_total": postgres["orders"]["amount_total"],
            "amount_difference": _decimal(target_amount - postgres_amount),
        },
        {
            "table": "deliveries",
            "target_count": delivery_count,
            "postgres_count": postgres["deliveries"]["row_count"],
            "count_difference": delivery_count - postgres["deliveries"]["row_count"],
        },
        {
            "table": "returns",
            "target_count": return_count,
            "postgres_count": postgres["returns"]["row_count"],
            "count_difference": return_count - postgres["returns"]["row_count"],
        },
    ]
    return {"postgres": postgres, "comparisons": comparisons, "status": "ok"}
