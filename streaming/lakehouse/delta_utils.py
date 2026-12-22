from __future__ import annotations

from collections.abc import Iterable

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession


def is_delta_table(spark: SparkSession, path: str) -> bool:
    return DeltaTable.isDeltaTable(spark, path)


def has_rows(frame: DataFrame) -> bool:
    return frame.limit(1).count() > 0


def _merge_condition(keys: Iterable[str]) -> str:
    return " AND ".join(f"target.`{key}` <=> source.`{key}`" for key in keys)


def insert_only(
    frame: DataFrame,
    path: str,
    keys: tuple[str, ...],
    partition_columns: tuple[str, ...] = (),
) -> None:
    """Create a Delta table or insert only unseen keys.

    This is logically append-only while remaining safe when foreachBatch retries
    the same Spark batch after a driver or executor failure.
    """
    if not has_rows(frame):
        return
    spark = frame.sparkSession
    if not is_delta_table(spark, path):
        writer = frame.write.format("delta").mode("overwrite")
        if partition_columns:
            writer = writer.partitionBy(*partition_columns)
        writer.save(path)
        return
    (
        DeltaTable.forPath(spark, path)
        .alias("target")
        .merge(frame.alias("source"), _merge_condition(keys))
        .whenNotMatchedInsertAll()
        .execute()
    )


def upsert_current_state(frame: DataFrame, path: str, key: str = "entity_id") -> None:
    """Upsert the latest version and retain deletes as tombstoned state rows."""
    if not has_rows(frame):
        return
    spark = frame.sparkSession
    if not is_delta_table(spark, path):
        frame.write.format("delta").mode("overwrite").save(path)
        return
    match_condition = f"target.`{key}` <=> source.`{key}`"
    ordering_condition = (
        "(target.`source_lsn` IS NULL OR source.`source_lsn` > target.`source_lsn` OR "
        "(source.`source_lsn` = target.`source_lsn` AND source.`source_offset` > target.`source_offset`))"
    )
    (
        DeltaTable.forPath(spark, path)
        .alias("target")
        .merge(frame.alias("source"), match_condition)
        .whenMatchedUpdateAll(condition=ordering_condition)
        .whenNotMatchedInsertAll()
        .execute()
    )


def merge_metrics(frame: DataFrame, path: str, key: str = "metric_record_key") -> None:
    """Replace recomputed windows by key, allowing late events to update Gold."""
    if not has_rows(frame):
        return
    spark = frame.sparkSession
    if not is_delta_table(spark, path):
        frame.write.format("delta").mode("overwrite").save(path)
        return
    (
        DeltaTable.forPath(spark, path)
        .alias("target")
        .merge(frame.alias("source"), _merge_condition((key,)))
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
