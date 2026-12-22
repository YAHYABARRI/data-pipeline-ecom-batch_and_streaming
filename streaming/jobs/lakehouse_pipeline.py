from __future__ import annotations

import logging
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql.functions import col

from streaming.config import StreamingConfig
from streaming.consumers.kafka_consumer import read_cdc_stream
from streaming.lakehouse.bronze import to_bronze_events
from streaming.lakehouse.delta_utils import insert_only, upsert_current_state
from streaming.lakehouse.gold import recompute_gold
from streaming.lakehouse.paths import LakehousePaths
from streaming.lakehouse.silver import (
    SOURCE_TABLES,
    batch_deduplicate,
    current_state_batch,
    lineage_columns,
    rejection_records,
)
from streaming.spark_session import create_spark_session
from streaming.transformations.cdc_parser import parse_cdc_messages
from streaming.transformations.deduplication import add_event_identity
from streaming.transformations.normalization import normalize_events
from streaming.transformations.validation import add_validation_columns


LOGGER = logging.getLogger("ecommerce.lakehouse")


def _write_batch(spark, raw_batch: DataFrame, batch_id: int, paths: LakehousePaths, config: StreamingConfig) -> None:
    if raw_batch.limit(1).count() == 0:
        return
    parsed = parse_cdc_messages(raw_batch)

    # The first commit is the raw audit record. It includes malformed JSON and
    # tombstones, so every later layer can be traced back to Kafka coordinates.
    insert_only(
        to_bronze_events(parsed),
        paths.bronze_cdc_events,
        ("bronze_event_id",),
        ("ingestion_date",),
    )

    validated = add_validation_columns(parsed)
    insert_only(
        rejection_records(validated),
        paths.rejected_events,
        ("rejection_event_id",),
        (),
    )

    valid = validated.filter(col("is_valid"))
    normalized = batch_deduplicate(normalize_events(add_event_identity(valid))).persist()
    try:
        state = current_state_batch(normalized).persist()
        try:
            for source_table in SOURCE_TABLES:
                table_events = lineage_columns(normalized.filter(col("source_table") == source_table))
                insert_only(
                    table_events,
                    paths.silver_events(source_table),
                    ("event_id",),
                    ("ingestion_date",),
                )
                upsert_current_state(
                    state.filter(col("source_table") == source_table),
                    paths.silver_current_state(source_table),
                )
        finally:
            state.unpersist()

        # Gold is calculated from idempotent Silver event history, not mutable
        # current-state tables. Late events can therefore update old windows.
        recompute_gold(spark, paths, config)
        LOGGER.info("Committed lakehouse batch_id=%s", batch_id)
    finally:
        normalized.unpersist()


def start_lakehouse_query(spark, config: StreamingConfig):
    paths = LakehousePaths(config.lakehouse_root)
    raw = read_cdc_stream(spark, config)
    return (
        raw.writeStream
        .queryName("phase7-kafka-to-delta-lakehouse")
        .foreachBatch(lambda batch, batch_id: _write_batch(spark, batch, batch_id, paths, config))
        .option("checkpointLocation", config.lakehouse_checkpoint_root.rstrip("/") + "/raw-to-lakehouse")
        .trigger(processingTime=config.trigger)
        .start()
    )


def main() -> None:
    config = StreamingConfig()
    logging.basicConfig(
        level=getattr(logging, config.log_level.upper(), logging.WARN),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    spark = create_spark_session(config, enable_delta=True)
    spark.sparkContext.setLogLevel(config.log_level)
    ready_path = Path("/tmp/spark-lakehouse.ready")
    LOGGER.info(
        "Starting Kafka-to-Delta lakehouse topics=%s root=%s checkpoint=%s",
        config.topics, config.lakehouse_root, config.lakehouse_checkpoint_root,
    )
    query = None
    try:
        query = start_lakehouse_query(spark, config)
        ready_path.touch()
        query.awaitTermination()
    finally:
        ready_path.unlink(missing_ok=True)
        if query is not None and query.isActive:
            query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
