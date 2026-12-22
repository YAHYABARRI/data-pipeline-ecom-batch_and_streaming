from __future__ import annotations

import os
import subprocess
from datetime import timedelta

from airflow.sdk import dag, task


SPARK_SUBMIT = "/opt/spark/bin/spark-submit"
AIRFLOW_SPARK_MASTER = os.getenv("AIRFLOW_SPARK_MASTER_URL", "local[1]")
SPARK_PACKAGES = (
    "io.delta:delta-spark_4.3_2.13:4.5.0,"
    "org.apache.hadoop:hadoop-aws:3.5.0,"
    "software.amazon.awssdk:s3-transfer-manager:2.35.4,"
    "software.amazon.awssdk:sts:2.35.4,"
    "org.postgresql:postgresql:42.7.14"
)
SPARK_COMMAND = (
    SPARK_SUBMIT,
    "--master", AIRFLOW_SPARK_MASTER,
    "--deploy-mode", "client",
    "--packages", SPARK_PACKAGES,
    "--exclude-packages", "software.amazon.awssdk:bundle",
    "--conf", "spark.jars.ivy=/opt/airflow/.ivy2",
    "--conf", "spark.jars.ivySettings=/opt/airflow/project/infrastructure/spark/ivysettings.xml",
    "--conf", "spark.driver.host=airflow",
    "--conf", "spark.driver.bindAddress=0.0.0.0",
    "--conf", "spark.executor.cores=1",
    "--conf", "spark.executor.memory=1g",
    "--conf", "spark.driver.memory=1g",
    "--conf", "spark.sql.shuffle.partitions=4",
    "--conf", "spark.databricks.delta.snapshotPartitions=4",
    "--conf", "spark.sql.constraintPropagation.enabled=false",
)
ANALYTICS_SYNC_INTERVAL_MINUTES = int(os.getenv("ANALYTICS_SYNC_INTERVAL_MINUTES", "5"))


def _submit_reconciliation(mode: str) -> str:
    subprocess.run(
        (*SPARK_COMMAND, "/opt/airflow/project/reconciliation/pipeline.py", "--mode", mode),
        check=True,
    )
    return f"reconciliation mode={mode} completed"


def _submit_analytics_sync() -> str:
    subprocess.run((*SPARK_COMMAND, "/opt/airflow/project/analytics/sync_gold.py"), check=True)
    return "analytics synchronization completed"


@dag(
    dag_id="reconciliation_pipeline",
    schedule=timedelta(minutes=ANALYTICS_SYNC_INTERVAL_MINUTES),
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=45),
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
    tags=["delivery", "reconciliation", "delta"],
)
def reconciliation_pipeline():
    @task(execution_timeout=timedelta(minutes=10))
    def check_sources() -> str:
        return _submit_reconciliation("check")

    @task(execution_timeout=timedelta(minutes=20))
    def reconcile_silver() -> str:
        return _submit_reconciliation("silver")

    @task(execution_timeout=timedelta(minutes=20))
    def update_gold() -> str:
        return _submit_reconciliation("gold")

    @task(execution_timeout=timedelta(minutes=10))
    def validate_results() -> str:
        return _submit_reconciliation("reconcile")

    @task(execution_timeout=timedelta(minutes=20))
    def sync_analytics() -> str:
        return _submit_analytics_sync()

    @task(execution_timeout=timedelta(minutes=5), retries=0)
    def predict_delivery_delay() -> dict:
        from ml.predict import predict

        return predict()

    sources = check_sources()
    silver = reconcile_silver()
    gold = update_gold()
    validation = validate_results()
    analytics = sync_analytics()
    sources >> silver >> gold >> validation >> analytics >> predict_delivery_delay()


reconciliation_pipeline()
