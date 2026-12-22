from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, from_json, lit, when

from streaming.schemas.cdc_schema import CDC_ENVELOPE_SCHEMA


def parse_cdc_messages(raw: DataFrame) -> DataFrame:
    parsed = raw.withColumn(
        "cdc_envelope",
        when(col("raw_value").isNotNull(), from_json(col("raw_value"), CDC_ENVELOPE_SCHEMA)),
    )
    return (
        parsed
        .withColumn("is_tombstone", col("raw_value").isNull())
        .withColumn("json_valid", col("is_tombstone") | col("cdc_envelope.payload").isNotNull())
        .withColumn("before_row", col("cdc_envelope.payload.before"))
        .withColumn("after_row", col("cdc_envelope.payload.after"))
        .withColumn("operation", col("cdc_envelope.payload.op"))
        .withColumn("source_table", col("cdc_envelope.payload.source.table"))
        .withColumn("source_lsn", col("cdc_envelope.payload.source.lsn"))
        .withColumn("source_tx_id", col("cdc_envelope.payload.source.txId"))
        .withColumn("source_snapshot", col("cdc_envelope.payload.source.snapshot"))
        .withColumn("debezium_ts_ms", col("cdc_envelope.payload.ts_ms"))
        .withColumn("transaction_id", col("cdc_envelope.payload.transaction.id"))
        .withColumn("transaction_total_order", col("cdc_envelope.payload.transaction.total_order"))
        .withColumn("transaction_collection_order", col("cdc_envelope.payload.transaction.data_collection_order"))
        .withColumn("processing_time", lit(None).cast("timestamp"))
    )
