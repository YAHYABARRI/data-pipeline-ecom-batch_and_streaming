from __future__ import annotations

from collections.abc import Iterable

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession


def is_delta_table(spark: SparkSession, path: str) -> bool:
    return DeltaTable.isDeltaTable(spark, path)


def _has_rows(frame: DataFrame) -> bool:
    return frame.limit(1).count() > 0


def _condition(keys: Iterable[str], left: str = "target", right: str = "source") -> str:
    return " AND ".join(f"{left}.`{key}` <=> {right}.`{key}`" for key in keys)


def ensure_delta(frame: DataFrame, path: str) -> None:
    """Create a Delta table, including an empty table with the declared schema."""
    if is_delta_table(frame.sparkSession, path):
        return
    frame.write.format("delta").mode("overwrite").save(path)


def insert_only(frame: DataFrame, path: str, keys: tuple[str, ...]) -> None:
    if not _has_rows(frame):
        ensure_delta(frame, path)
        return
    spark = frame.sparkSession
    if not is_delta_table(spark, path):
        frame.write.format("delta").mode("overwrite").save(path)
        return
    (
        DeltaTable.forPath(spark, path)
        .alias("target")
        .merge(frame.alias("source"), _condition(keys))
        .whenNotMatchedInsertAll()
        .execute()
    )


def merge_latest(
    frame: DataFrame,
    path: str,
    keys: tuple[str, ...],
    ordering_condition: str,
) -> None:
    """Upsert without allowing an older replay to become a new unmatched row."""
    if not _has_rows(frame):
        ensure_delta(frame, path)
        return
    spark = frame.sparkSession
    if not is_delta_table(spark, path):
        frame.write.format("delta").mode("overwrite").save(path)
        return
    (
        DeltaTable.forPath(spark, path)
        .alias("target")
        .merge(frame.alias("source"), _condition(keys))
        .whenMatchedUpdateAll(condition=ordering_condition)
        .whenNotMatchedInsertAll()
        .execute()
    )


def replace_metrics(frame: DataFrame, path: str, key: str = "metric_record_key") -> None:
    """Replace a fully recomputed Gold table, including removed metric rows."""
    spark = frame.sparkSession
    if not _has_rows(frame):
        if is_delta_table(spark, path):
            DeltaTable.forPath(spark, path).delete()
        else:
            ensure_delta(frame, path)
        return
    if not is_delta_table(spark, path):
        frame.write.format("delta").mode("overwrite").save(path)
        return
    (
        DeltaTable.forPath(spark, path)
        .alias("target")
        .merge(frame.alias("source"), _condition((key,)))
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .whenNotMatchedBySourceDelete()
        .execute()
    )
