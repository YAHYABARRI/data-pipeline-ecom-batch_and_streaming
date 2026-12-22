from __future__ import annotations

import os
from datetime import timedelta

from airflow.sdk import dag, task

from etl.ecommerce_extract import CSV_NAME, download_dataset
from etl.ecommerce_pipeline import (
    run_bronze_layer,
    run_gold_layer,
    run_silver_layer,
)
from etl.minio_storage import get_bucket, get_minio_client

CSV_PATH = os.getenv(
    "ECOMMERCE_CSV_PATH",
    f"/opt/airflow/datasets/raw/{CSV_NAME}",
)


@dag(
    dag_id="delivery_pipeline",
    schedule=None,
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=2),
    default_args={"retries": 2, "retry_delay": timedelta(minutes=2)},
    tags=["delivery", "ecommerce", "medallion"],
)
def delivery_pipeline():
    @task
    def extract_data() -> dict:
        if not os.path.exists(CSV_PATH):
            download_dataset(CSV_PATH)
        return run_bronze_layer(CSV_PATH)

    @task
    def transform_silver(context: dict) -> dict:
        return run_silver_layer(CSV_PATH, context)

    @task
    def generate_gold(context: dict) -> dict:
        return run_gold_layer(context)

    @task
    def validate_data(context: dict) -> dict:
        required_objects = [context.get("bronze_object"), *context.get("silver_objects", [])]
        if context.get("gold_object"):
            required_objects.append(context["gold_object"])
        if not required_objects or any(not object_name for object_name in required_objects):
            raise ValueError("Historical pipeline did not produce the expected Bronze/Silver/Gold objects")

        client = get_minio_client()
        bucket = get_bucket()
        missing = []
        for object_name in required_objects:
            try:
                client.stat_object(bucket, object_name)
            except Exception as error:
                missing.append(f"{object_name}: {error}")
        if missing:
            raise FileNotFoundError("Generated MinIO objects are missing: " + "; ".join(missing))
        return {"status": "passed", "objects_validated": len(required_objects), "bucket": bucket}

    bronze_result = extract_data()
    silver_result = transform_silver(bronze_result)
    gold_result = generate_gold(silver_result)
    validate_data(gold_result)


delivery_pipeline()
