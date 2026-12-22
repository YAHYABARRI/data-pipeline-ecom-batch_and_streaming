from __future__ import annotations

import logging

from pyspark.sql import SparkSession

from reconciliation.delta_helpers import ensure_delta, is_delta_table
from reconciliation.paths import ReconciliationPaths
from reconciliation.unified_transformations import historical_facts


LOGGER = logging.getLogger("ecommerce.reconciliation.historical")


def _merge_historical(frame, path: str, key: str) -> None:
    """Merge a source-file version without touching operational LIVE keys."""
    from delta.tables import DeltaTable

    if frame.limit(1).count() == 0:
        ensure_delta(frame, path)
        return
    spark = frame.sparkSession
    if not is_delta_table(spark, path):
        frame.write.format("delta").mode("overwrite").save(path)
        return
    (
        DeltaTable.forPath(spark, path)
        .alias("target")
        .merge(frame.alias("source"), f"target.`{key}` <=> source.`{key}`")
        .whenMatchedUpdateAll(
            condition="target.`source_sha256` IS NULL OR source.`source_sha256` <> target.`source_sha256`"
        )
        .whenNotMatchedInsertAll()
        .execute()
    )


def initialize_historical(
    spark: SparkSession,
    paths: ReconciliationPaths,
    historical_silver_path: str,
    execution_id: str,
) -> dict[str, int]:
    facts = historical_facts(spark, historical_silver_path, execution_id)
    keys = {
        "fact_orders": "id_commande_global",
        "fact_order_items": "id_ligne_commande_global",
        "fact_deliveries": "id_livraison_global",
        "fact_delivery_events": "id_evenement_global",
        "fact_returns": "id_retour_global",
    }
    counts: dict[str, int] = {}
    for name, frame in facts.items():
        _merge_historical(frame, paths.fact(name), keys[name])
        counts[name] = frame.count()
        LOGGER.info("Historical initialization %s rows=%s", name, counts[name])
    return counts
