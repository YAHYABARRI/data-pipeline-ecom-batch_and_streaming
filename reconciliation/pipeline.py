from __future__ import annotations

import argparse
import logging
import os
import uuid

from reconciliation.config import ReconciliationConfig
from reconciliation.delta_helpers import is_delta_table
from reconciliation.gold_aggregations import build_and_write_gold
from reconciliation.historical_loader import initialize_historical
from reconciliation.mapping_tables import write_mapping_tables
from reconciliation.operational_sync import synchronize_operational
from reconciliation.paths import FACT_NAMES, ReconciliationPaths
from reconciliation.quality_checks import compare_operational_postgres, fact_quality, referential_integrity
from reconciliation.reconciliation_report import build_report, write_report
from reconciliation.spark_session import create_spark_session
from reconciliation.source_checks import check_sources


LOGGER = logging.getLogger("ecommerce.reconciliation")


def run(mode: str, execution_id: str) -> dict:
    config = ReconciliationConfig()
    paths = ReconciliationPaths(config.lakehouse_root)
    spark = create_spark_session(config)
    spark.sparkContext.setLogLevel("WARN")
    source_counts = {}
    synchronization = {"status": "not_run"}
    gold_counts: dict[str, int] = {}
    postgres = {"status": "not_run"}
    try:
        if mode == "check":
            result = check_sources(spark, config, paths)
            LOGGER.info("Source check: %s", result)
            return result
        write_mapping_tables(spark, paths)
        if mode in {"initialize", "full"} or (mode == "silver" and not _has_unified_facts(spark, paths)):
            source_counts["historical"] = initialize_historical(
                spark, paths, config.historical_silver_path, execution_id
            )
        if mode in {"sync", "gold", "reconcile"} and not _has_unified_facts(spark, paths):
            raise RuntimeError("Unified facts are not initialized; run --mode initialize first")
        if mode in {"silver", "sync", "full"}:
            synchronization = synchronize_operational(
                spark, paths, config.operational_event_root, execution_id
            )
        if mode == "silver":
            return {"source_counts": source_counts, "synchronization": synchronization}
        if mode in {"gold", "sync", "full"}:
            gold_counts = build_and_write_gold(spark, paths)
        if mode in {"reconcile", "full"}:
            postgres = compare_operational_postgres(spark, config, paths)
        quality = fact_quality(spark, paths)
        quality["referential_integrity"] = referential_integrity(spark, paths)
        target_counts = {name: values.get("rows", 0) for name, values in quality.items()}
        report = build_report(
            execution_id,
            mode,
            source_counts,
            target_counts,
            quality,
            synchronization,
            postgres,
            gold_counts,
        )
        report_path = write_report(spark, paths, report)
        report["report_path"] = report_path
        LOGGER.info("Reconciliation report status=%s path=%s", report["status"], report_path)
        return report
    finally:
        spark.stop()


def _has_unified_facts(spark, paths: ReconciliationPaths) -> bool:
    return all(is_delta_table(spark, paths.fact(name)) for name in FACT_NAMES)


def main() -> None:
    parser = argparse.ArgumentParser(description="Unified batch/streaming reconciliation")
    parser.add_argument(
        "--mode",
        choices=("check", "initialize", "silver", "sync", "gold", "reconcile", "full"),
        default=os.getenv("RECONCILIATION_MODE", "full"),
        help="finite reconciliation operation to execute",
    )
    parser.add_argument("--execution-id", default=None)
    args = parser.parse_args()
    execution_id = args.execution_id or f"recon-{uuid.uuid4().hex}"
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    run(args.mode, execution_id)


if __name__ == "__main__":
    main()
