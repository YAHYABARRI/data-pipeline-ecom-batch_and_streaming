from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    concat_ws,
    current_timestamp,
    sha2,
    to_date,
)


def to_bronze_events(parsed: DataFrame) -> DataFrame:
    """Project raw Kafka and available Debezium metadata without dropping bad data."""
    ingested = current_timestamp()
    return (
        parsed
        .withColumn("bronze_event_id", sha2(concat_ws("||", "source_topic", "source_partition", "source_offset"), 256))
        .withColumn("ingestion_timestamp", ingested)
        .withColumn("ingestion_date", to_date(ingested))
        .select(
            "bronze_event_id", "raw_key", "raw_value", "source_topic", "source_partition", "source_offset",
            "kafka_timestamp", "kafka_timestamp_type", "ingestion_timestamp", "ingestion_date",
            "is_tombstone", "json_valid", "operation", "source_table", "source_lsn", "source_tx_id",
            "source_snapshot", "transaction_id", "transaction_total_order", "transaction_collection_order",
        )
    )
