from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, concat_ws, sha2, to_json, when


def add_event_identity(events: DataFrame) -> DataFrame:
    payload_hash = sha2(to_json(col("after_row")), 256)
    source_identity = when(
        col("source_lsn").isNotNull(),
        concat_ws(
            "||", col("source_table"), col("source_lsn").cast("string"),
            col("source_tx_id").cast("string"), col("entity_id"),
            col("operation"), payload_hash,
        ),
    ).otherwise(
        concat_ws(
            "||", col("source_topic"), col("source_partition").cast("string"),
            col("source_offset").cast("string"),
        )
    )
    identity = sha2(source_identity, 256)
    return events.withColumn("event_identity", identity)


