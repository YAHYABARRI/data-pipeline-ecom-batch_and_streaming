from __future__ import annotations

from pyspark.sql import SparkSession

from reconciliation.paths import ReconciliationPaths
from reconciliation.schema_mapping import CATEGORY_MAP, DELIVERY_STATUS_MAP, ORDER_STATUS_MAP, RETURN_STATUS_MAP


def write_mapping_tables(spark: SparkSession, paths: ReconciliationPaths) -> None:
    status_rows = []
    for mapping_name, mapping in (
        ("order_status", ORDER_STATUS_MAP),
        ("delivery_status", DELIVERY_STATUS_MAP),
        ("return_status", RETURN_STATUS_MAP),
    ):
        status_rows.extend(
            (mapping_name, source, target, "mapped", "unified.v1")
            for source, target in mapping.items()
        )
    category_rows = [
        ("category", source, target, "mapped", "unified.v1")
        for source, target in CATEGORY_MAP.items()
    ]
    status_frame = spark.createDataFrame(
        status_rows,
        ["mapping_type", "source_value", "canonical_value", "mapping_status", "schema_version"],
    )
    category_frame = spark.createDataFrame(
        category_rows,
        ["mapping_type", "source_value", "canonical_value", "mapping_status", "schema_version"],
    )
    for frame, path in ((status_frame, paths.status_mappings), (category_frame, paths.category_mappings)):
        if not frame.isStreaming:
            frame.write.format("delta").mode("overwrite").save(path)
