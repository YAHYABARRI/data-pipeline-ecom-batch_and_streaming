from __future__ import annotations

import re

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col

from streaming.config import StreamingConfig


def read_cdc_stream(spark: SparkSession, config: StreamingConfig) -> DataFrame:
    # Debezium creates a CDC topic when its table first emits an event.
    topic_pattern = "^(?:" + "|".join(map(re.escape, config.topics)) + ")$"
    return (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", config.kafka_bootstrap_servers)
        .option("subscribePattern", topic_pattern)
        .option("startingOffsets", config.starting_offsets)
        .option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", str(config.max_offsets_per_trigger))
        .load()
        .select(
            col("key").cast("string").alias("raw_key"),
            col("value").cast("string").alias("raw_value"),
            col("topic").alias("source_topic"),
            col("partition").alias("source_partition"),
            col("offset").alias("source_offset"),
            col("timestamp").alias("kafka_timestamp"),
            col("timestampType").alias("kafka_timestamp_type"),
        )
    )
