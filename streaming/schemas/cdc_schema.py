from __future__ import annotations

from pyspark.sql.types import (
    ArrayType,
    LongType,
    MapType,
    StringType,
    StructField,
    StructType,
)


SOURCE_SCHEMA = StructType([
    StructField("version", StringType(), True),
    StructField("connector", StringType(), True),
    StructField("name", StringType(), True),
    StructField("db", StringType(), True),
    StructField("schema", StringType(), True),
    StructField("table", StringType(), True),
    StructField("commit_lsn", LongType(), True),
    StructField("lsn", LongType(), True),
    StructField("txId", LongType(), True),
    StructField("snapshot", StringType(), True),
    StructField("ts_ms", LongType(), True),
])

TRANSACTION_SCHEMA = StructType([
    StructField("id", StringType(), True),
    StructField("total_order", LongType(), True),
    StructField("data_collection_order", LongType(), True),
])

CDC_PAYLOAD_SCHEMA = StructType([
    StructField("before", MapType(StringType(), StringType(), True), True),
    StructField("after", MapType(StringType(), StringType(), True), True),
    StructField("source", SOURCE_SCHEMA, True),
    StructField("op", StringType(), True),
    StructField("ts_ms", LongType(), True),
    StructField("transaction", TRANSACTION_SCHEMA, True),
])

CDC_ENVELOPE_SCHEMA = StructType([
    StructField("payload", CDC_PAYLOAD_SCHEMA, True),
])

VALID_OPERATIONS = ("c", "u", "d", "r")
SNAPSHOT_VALUES = ("true", "last", "incremental")


def string_array_schema() -> ArrayType:
    return ArrayType(StringType(), containsNull=False)
