from __future__ import annotations

import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, current_timestamp, lit, max as spark_max, row_number
from pyspark.sql.window import Window

from reconciliation.delta_helpers import insert_only, is_delta_table, merge_latest
from reconciliation.paths import ReconciliationPaths
from reconciliation.unified_transformations import operational_facts


LOGGER = logging.getLogger("ecommerce.reconciliation.operational")

EVENT_TABLES = (
    "orders", "order_items", "products", "deliveries", "delivery_events", "carriers", "returns",
)


def _event_path(root: str, table: str) -> str:
    return f"{root.rstrip('/')}/{table}/events"


def _read_events(spark: SparkSession, root: str) -> DataFrame | None:
    frames = []
    for table in EVENT_TABLES:
        path = _event_path(root, table)
        if is_delta_table(spark, path):
            frames.append(spark.read.format("delta").load(path))
    if not frames:
        return None
    result = frames[0]
    for frame in frames[1:]:
        result = result.unionByName(frame, allowMissingColumns=True)
    return result


def _ledger_frame(events: DataFrame, execution_id: str) -> DataFrame:
    return events.select(
        col("event_id").alias("cdc_event_id"),
        "source_table", "source_lsn", "source_topic", "source_partition", "source_offset",
        lit(execution_id).alias("sync_execution_id"),
        current_timestamp().alias("processed_timestamp"),
    )


def _unseen_events(spark: SparkSession, events: DataFrame, paths: ReconciliationPaths) -> DataFrame:
    if not is_delta_table(spark, paths.sync_ledger):
        return events
    ledger = spark.read.format("delta").load(paths.sync_ledger).select("cdc_event_id").dropDuplicates()
    return events.join(ledger, events.event_id == ledger.cdc_event_id, "leftanti")


def _latest(frame: DataFrame, key: str) -> DataFrame:
    ranking = Window.partitionBy(key).orderBy(
        col("source_lsn").desc_nulls_last(),
        col("kafka_offset").desc_nulls_last(),
        col("last_updated_timestamp").desc_nulls_last(),
        col("cdc_event_id").desc_nulls_last(),
    )
    return frame.withColumn("_rank", row_number().over(ranking)).filter(col("_rank") == 1).drop("_rank")


def _ordering_condition() -> str:
    return (
        "(target.`source_lsn` IS NULL AND source.`source_lsn` IS NOT NULL) OR "
        "(source.`source_lsn` IS NOT NULL AND target.`source_lsn` IS NOT NULL AND source.`source_lsn` > target.`source_lsn`) OR "
        "(source.`source_lsn` = target.`source_lsn` AND source.`kafka_offset` > target.`kafka_offset`) OR "
        "(target.`source_lsn` IS NULL AND source.`source_lsn` IS NULL AND source.`last_updated_timestamp` > target.`last_updated_timestamp`)"
    )


def synchronize_operational(
    spark: SparkSession,
    paths: ReconciliationPaths,
    operational_event_root: str,
    execution_id: str,
) -> dict[str, int | str | None]:
    events = _read_events(spark, operational_event_root)
    if events is None:
        LOGGER.info("No operational Silver event tables are available")
        return {"events_seen": 0, "events_new": 0, "events_skipped_replay": 0, "max_source_lsn": None}

    new_events = _unseen_events(spark, events, paths).persist()
    try:
        seen_count = events.select("event_id").dropDuplicates().count()
        new_count = new_events.select("event_id").dropDuplicates().count()
        facts = operational_facts(new_events, execution_id)
        merge_latest(_latest(facts["fact_orders"], "id_commande_global"), paths.fact("fact_orders"), ("id_commande_global",), _ordering_condition())
        merge_latest(_latest(facts["fact_order_items"], "id_ligne_commande_global"), paths.fact("fact_order_items"), ("id_ligne_commande_global",), _ordering_condition())
        insert_only(facts["fact_delivery_events"], paths.fact("fact_delivery_events"), ("id_evenement_global",))
        merge_latest(_latest(facts["fact_deliveries"], "id_livraison_global"), paths.fact("fact_deliveries"), ("id_livraison_global",), _ordering_condition())
        merge_latest(_latest(facts["fact_returns"], "id_retour_global"), paths.fact("fact_returns"), ("id_retour_global",), _ordering_condition())

        ledger = _ledger_frame(new_events, execution_id)
        insert_only(ledger, paths.sync_ledger, ("cdc_event_id",))
        max_lsn = new_events.agg(spark_max("source_lsn")).first()[0]
        LOGGER.info("Operational synchronization events_seen=%s events_new=%s", seen_count, new_count)
        return {
            "events_seen": seen_count,
            "events_new": new_count,
            "events_skipped_replay": seen_count - new_count,
            "max_source_lsn": max_lsn,
        }
    finally:
        new_events.unpersist()
