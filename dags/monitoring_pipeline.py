from __future__ import annotations

import json
import re
import socket
import uuid
from datetime import datetime, timedelta, timezone
from urllib.request import urlopen

from airflow.sdk import dag, task

from analytics.sync_gold import publish_monitoring_health
from etl.minio_storage import get_bucket, get_minio_client, upload_json


def _tcp_check(host: str, port: int) -> dict[str, object]:
    try:
        with socket.create_connection((host, port), timeout=3):
            return {"status": "healthy", "host": host, "port": port}
    except OSError as error:
        return {"status": "unavailable", "host": host, "port": port, "error": str(error)}


def _http_check(url: str) -> dict[str, object]:
    try:
        with urlopen(url, timeout=5) as response:
            return {"status": "healthy", "url": url, "http_status": response.status}
    except Exception as error:
        return {"status": "unavailable", "url": url, "error": str(error)}


def _service_state(url: str, kind: str) -> dict[str, object]:
    try:
        with urlopen(url, timeout=5) as response:
            if kind == "spark":
                match = re.search(r"Active Streaming Queries \((\d+)\)", response.read().decode("utf-8"))
                active = int(match.group(1)) if match else None
                return {"status": "unknown" if active is None else "active" if active else "idle", "queries": active}
            payload = json.load(response)
        if kind == "debezium":
            states = [payload.get("connector", {}).get("state")] + [task.get("state") for task in payload.get("tasks", [])]
            status = "unknown" if len(states) < 2 or None in states else "healthy" if all(state == "RUNNING" for state in states) else "unavailable"
        else:
            states = [payload.get(component, {}).get("status") for component in ("metadatabase", "scheduler", "dag_processor")]
            status = "unknown" if None in states else "healthy" if all(state == "healthy" for state in states) else "unavailable"
        return {"status": status, "states": states}
    except (OSError, ValueError) as error:
        return {"status": "unavailable", "error": str(error)}


def _latest_object(client, bucket: str, prefix: str):
    objects = list(client.list_objects(bucket, prefix=prefix, recursive=True))
    return max(objects, key=lambda item: item.last_modified or datetime.min.replace(tzinfo=timezone.utc)) if objects else None


def _read_latest_report(client, bucket: str) -> dict[str, object] | None:
    objects = client.list_objects(bucket, prefix="reports/reconciliation/", recursive=True)
    # Spark writes empty partitions and a _SUCCESS marker next to the report.
    reports = (item for item in objects if item.size and item.object_name.endswith(".txt"))
    item = max(reports, key=lambda item: item.last_modified or datetime.min.replace(tzinfo=timezone.utc), default=None)
    if item is None:
        return None
    response = client.get_object(bucket, item.object_name)
    try:
        return json.loads(response.read().decode("utf-8"))
    finally:
        response.close()
        response.release_conn()


@dag(
    dag_id="monitoring_pipeline",
    schedule=timedelta(minutes=5),
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=10),
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
    tags=["delivery", "monitoring", "data-quality"],
)
def monitoring_pipeline():
    @task(execution_timeout=timedelta(minutes=5))
    def check_services() -> dict[str, object]:
        from ml.predict import monitor_model

        minio_result = {"status": "unavailable"}
        try:
            client = get_minio_client()
            bucket = get_bucket()
            minio_result = {
                "status": "healthy" if client.bucket_exists(bucket) else "unavailable",
                "bucket": bucket,
            }
        except Exception as error:
            minio_result["error"] = str(error)

        connect = _service_state("http://kafka-connect:8083/connectors/ecommerce-postgres-cdc/status", "debezium")
        spark_master = _http_check("http://spark-master:8080/")
        spark_driver = _http_check("http://spark-lakehouse:4041/")
        streaming_status = _service_state("http://spark-lakehouse:4041/StreamingQuery/", "spark")

        checks = {
            "checked_at": datetime.now(timezone.utc).isoformat(),
            "postgres": _tcp_check("postgres", 5432),
            "kafka": _tcp_check("kafka", 29092),
            "debezium": connect,
            "spark_master": spark_master,
            "spark_driver": spark_driver,
            "spark_streaming_status": streaming_status,
            "airflow": _service_state("http://localhost:8080/api/v2/monitor/health", "airflow"),
            "delivery_model": monitor_model(),
            "minio": minio_result,
        }
        publish_monitoring_health({"execution_timestamp": checks["checked_at"], "services": checks})
        return checks

    @task(execution_timeout=timedelta(minutes=5))
    def check_data_quality(services: dict[str, object]) -> dict[str, object]:
        client = get_minio_client()
        bucket = get_bucket()
        required_prefixes = {
            "historical_bronze": "bronze/commandes/",
            "historical_silver": "silver/commandes/",
            "historical_gold": "gold/statistiques_journalieres/",
            "operational_bronze": "bronze/streaming/cdc_events/",
            "unified_orders": "silver/unified/fact_orders/",
        }
        availability = {}
        for name, prefix in required_prefixes.items():
            availability[name] = {
                "prefix": prefix,
                "objects": len(list(client.list_objects(bucket, prefix=prefix, recursive=True))),
            }

        latest_reconciliation = _read_latest_report(client, bucket)
        quality = latest_reconciliation.get("quality_checks", {}) if latest_reconciliation else {}
        duplicate_counts = latest_reconciliation.get("duplicate_counts", {}) if latest_reconciliation else {}
        consistency = latest_reconciliation.get("postgres_reconciliation", {}) if latest_reconciliation else {"status": "not_available"}
        latest_object = _latest_object(client, bucket, "silver/unified/")
        freshness_seconds = None
        if latest_object and latest_object.last_modified:
            freshness_seconds = (datetime.now(timezone.utc) - latest_object.last_modified).total_seconds()

        return {
            "checked_at": datetime.now(timezone.utc).isoformat(),
            "service_failures": [
                name for name, result in services.items()
                if name not in {"spark_driver", "delivery_model"}
                and isinstance(result, dict)
                and result.get("status") == "unavailable"
            ],
            "availability": availability,
            "missing_mandatory_identifiers": {
                name: values.get("missing_business_keys", 0)
                for name, values in quality.items()
                if isinstance(values, dict)
            },
            "duplicate_business_records": duplicate_counts,
            "invalid_status_or_category_rows": {
                name: values.get("unmapped_status_or_category_rows", 0)
                for name, values in quality.items()
                if isinstance(values, dict)
            },
            "postgres_consistency": consistency,
            "freshness_seconds": freshness_seconds,
            "streaming_lag": "not_measurable_from_airflow",
            "reconciliation_report_available": latest_reconciliation is not None,
        }

    @task
    def generate_report(services: dict[str, object], quality: dict[str, object]) -> str:
        execution_id = f"monitor-{uuid.uuid4().hex}"
        report = {
            "execution_id": execution_id,
            "execution_timestamp": datetime.now(timezone.utc).isoformat(),
            "services": services,
            "data_quality": quality,
            "status": "FAILED" if quality.get("service_failures") else "PASSED",
        }
        client = get_minio_client()
        object_name = f"reports/monitoring/{execution_id}.json"
        upload_json(client, get_bucket(), object_name, report)
        publish_monitoring_health(report)
        return object_name

    services = check_services()
    quality = check_data_quality(services)
    generate_report(services, quality)


monitoring_pipeline()
