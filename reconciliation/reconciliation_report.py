from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any

from pyspark.sql import SparkSession

from reconciliation.paths import ReconciliationPaths


def build_report(
    execution_id: str,
    mode: str,
    source_record_counts: dict[str, Any],
    target_record_counts: dict[str, Any],
    quality: dict[str, Any],
    synchronization: dict[str, Any],
    postgres: dict[str, Any],
    gold_counts: dict[str, int],
) -> dict[str, Any]:
    failed_rules = []
    for name, values in quality.items():
        if values.get("status") == "missing" or values.get("duplicates", 0) > 0 or values.get("null_keys", 0) > 0 or values.get("missing_business_keys", 0) > 0:
            failed_rules.append(name)
    if postgres.get("status") == "ok":
        for comparison in postgres.get("comparisons", []):
            if comparison.get("count_difference") != 0:
                failed_rules.append(f"postgres_count:{comparison['table']}")
    return {
        "execution_id": execution_id,
        "execution_timestamp": datetime.now(timezone.utc).isoformat(),
        "mode": mode,
        "source_record_counts": source_record_counts,
        "target_record_counts": target_record_counts,
        "duplicate_counts": {name: values.get("duplicates", 0) for name, values in quality.items()},
        "monetary_differences": [
            comparison.get("amount_difference")
            for comparison in postgres.get("comparisons", [])
            if comparison.get("amount_difference") is not None
        ],
        "quality_checks": quality,
        "synchronization": synchronization,
        "postgres_reconciliation": postgres,
        "gold_record_counts": gold_counts,
        "failed_validation_rules": failed_rules,
        "status": "FAILED" if failed_rules else "PASSED",
    }


def write_report(spark: SparkSession, paths: ReconciliationPaths, report: dict[str, Any]) -> str:
    path = paths.report(report["execution_id"])
    payload = json.dumps(report, ensure_ascii=False, default=str)
    spark.createDataFrame([(payload,)], ["value"]).write.mode("overwrite").text(path)
    return path
