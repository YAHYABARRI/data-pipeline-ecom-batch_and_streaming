from __future__ import annotations

import json
import logging
import os
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Iterable

import psycopg
from psycopg import sql
from psycopg.types.json import Json


LOGGER = logging.getLogger("ecommerce.analytics.sync")


@dataclass(frozen=True)
class AnalyticsConfig:
    gold_root: str = os.getenv("ANALYTICS_GOLD_ROOT", "s3a://delivery-lake/gold/unified")
    streaming_gold_root: str = os.getenv("ANALYTICS_STREAMING_GOLD_ROOT", "s3a://delivery-lake/gold/streaming")
    monitoring_report_root: str = os.getenv(
        "ANALYTICS_MONITORING_REPORT_ROOT", "s3a://delivery-lake/reports/monitoring"
    )
    reconciliation_report_root: str = os.getenv(
        "ANALYTICS_RECONCILIATION_REPORT_ROOT", "s3a://delivery-lake/reports/reconciliation"
    )
    unified_fact_root: str = os.getenv("ANALYTICS_UNIFIED_FACT_ROOT", "s3a://delivery-lake/silver/unified")
    postgres_host: str = os.getenv("POSTGRES_HOST", "postgres")
    postgres_port: int = int(os.getenv("POSTGRES_PORT", "5432"))
    postgres_db: str = os.getenv("POSTGRES_DB", "ecommerce")
    postgres_user: str = os.getenv("POSTGRES_USER", "ecommerce_app")
    postgres_password: str = os.getenv("POSTGRES_PASSWORD", "ecommerce_dev_password")
    grafana_db_user: str = os.getenv("GRAFANA_DB_USER", "grafana_reader")
    grafana_db_password: str = os.getenv("GRAFANA_DB_PASSWORD", "")
    schema: str = os.getenv("ANALYTICS_SCHEMA", "analytics")

    @property
    def postgres_dsn(self) -> str:
        return (
            f"host={self.postgres_host} port={self.postgres_port} dbname={self.postgres_db} "
            f"user={self.postgres_user} password={self.postgres_password}"
        )


TABLE_DEFINITIONS = {
    "daily_metrics": """
        CREATE TABLE IF NOT EXISTS analytics.daily_metrics (
            metric_date DATE NOT NULL,
            source_system TEXT NOT NULL,
            currency CHAR(3) NOT NULL,
            total_orders BIGINT NOT NULL DEFAULT 0,
            total_order_value NUMERIC(18, 2),
            delivered_orders BIGINT NOT NULL DEFAULT 0,
            active_deliveries BIGINT NOT NULL DEFAULT 0,
            late_deliveries BIGINT NOT NULL DEFAULT 0,
            late_delivery_rate NUMERIC(12, 6),
            average_delivery_time_days NUMERIC(12, 4),
            return_requests BIGINT NOT NULL DEFAULT 0,
            return_rate NUMERIC(12, 6),
            gold_updated_at TIMESTAMPTZ NOT NULL,
            PRIMARY KEY (metric_date, source_system, currency)
        )
    """,
    "realtime_metrics": """
        CREATE TABLE IF NOT EXISTS analytics.realtime_metrics (
            window_start TIMESTAMPTZ NOT NULL,
            window_end TIMESTAMPTZ NOT NULL,
            source_system TEXT NOT NULL,
            currency CHAR(3) NOT NULL,
            new_orders BIGINT NOT NULL DEFAULT 0,
            total_order_value NUMERIC(18, 2),
            completed_deliveries BIGINT NOT NULL DEFAULT 0,
            late_deliveries BIGINT NOT NULL DEFAULT 0,
            failed_delivery_attempts BIGINT NOT NULL DEFAULT 0,
            return_events BIGINT NOT NULL DEFAULT 0,
            gold_updated_at TIMESTAMPTZ NOT NULL,
            PRIMARY KEY (window_start, window_end, source_system, currency)
        )
    """,
    "delivery_metrics": """
        CREATE TABLE IF NOT EXISTS analytics.delivery_metrics (
            metric_date DATE NOT NULL,
            source_system TEXT NOT NULL,
            carrier TEXT NOT NULL,
            completed_deliveries BIGINT NOT NULL DEFAULT 0,
            delivery_count BIGINT NOT NULL DEFAULT 0,
            average_delivery_time_hours NUMERIC(12, 4),
            gold_updated_at TIMESTAMPTZ NOT NULL,
            PRIMARY KEY (metric_date, source_system, carrier)
        )
    """,
    "category_metrics": """
        CREATE TABLE IF NOT EXISTS analytics.category_metrics (
            metric_date DATE NOT NULL,
            source_system TEXT NOT NULL,
            category TEXT NOT NULL,
            order_count BIGINT NOT NULL DEFAULT 0,
            order_value NUMERIC(18, 2),
            gold_updated_at TIMESTAMPTZ NOT NULL,
            PRIMARY KEY (metric_date, source_system, category)
        )
    """,
    "pipeline_health": """
        CREATE TABLE IF NOT EXISTS analytics.pipeline_health (
            component TEXT PRIMARY KEY,
            status TEXT NOT NULL,
            checked_at TIMESTAMPTZ NOT NULL,
            latest_success_at TIMESTAMPTZ,
            freshness_seconds NUMERIC(18, 3),
            data_quality_failures BIGINT NOT NULL DEFAULT 0,
            details JSONB NOT NULL DEFAULT '{}'::jsonb
        )
    """,
}


UPSERT_COLUMNS = {
    "daily_metrics": (
        "metric_date",
        "source_system",
        "currency",
        "total_orders",
        "total_order_value",
        "delivered_orders",
        "active_deliveries",
        "late_deliveries",
        "late_delivery_rate",
        "average_delivery_time_days",
        "return_requests",
        "return_rate",
        "gold_updated_at",
    ),
    "realtime_metrics": (
        "window_start",
        "window_end",
        "source_system",
        "currency",
        "new_orders",
        "total_order_value",
        "completed_deliveries",
        "late_deliveries",
        "failed_delivery_attempts",
        "return_events",
        "gold_updated_at",
    ),
    "delivery_metrics": (
        "metric_date",
        "source_system",
        "carrier",
        "completed_deliveries",
        "delivery_count",
        "average_delivery_time_hours",
        "gold_updated_at",
    ),
    "category_metrics": (
        "metric_date",
        "source_system",
        "category",
        "order_count",
        "order_value",
        "gold_updated_at",
    ),
    "pipeline_health": (
        "component",
        "status",
        "checked_at",
        "latest_success_at",
        "freshness_seconds",
        "data_quality_failures",
        "details",
    ),
}


UPSERT_KEYS = {
    "daily_metrics": ("metric_date", "source_system", "currency"),
    "realtime_metrics": ("window_start", "window_end", "source_system", "currency"),
    "delivery_metrics": ("metric_date", "source_system", "carrier"),
    "category_metrics": ("metric_date", "source_system", "category"),
    "pipeline_health": ("component",),
}


def _number(value: Any, default: Decimal | int | float | None = None) -> Decimal | int | float | None:
    if value is None:
        return default
    if isinstance(value, Decimal):
        return value
    try:
        return Decimal(str(value))
    except (TypeError, ValueError):
        return default


def _int(value: Any) -> int:
    number = _number(value, 0)
    return int(number or 0)


def _currency(value: Any) -> str:
    return str(value or "UNK")[:3].upper()


def _timestamp(value: Any, fallback: datetime) -> datetime:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    if value:
        try:
            parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
            return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
        except ValueError:
            pass
    return fallback


def build_daily_metric_rows(
    records: Iterable[dict[str, Any]], updated_at: datetime | None = None
) -> list[dict[str, Any]]:
    """Pivot unified Gold's long metric rows into one privacy-safe row per day/source/currency."""
    updated_at = updated_at or datetime.now(timezone.utc)
    grouped: dict[tuple[Any, str, str], dict[str, Any]] = {}
    for record in records:
        metric_date = record.get("metric_date")
        if metric_date is None:
            continue
        source_system = str(record.get("source_system") or "unknown")
        currency = _currency(record.get("devise"))
        if currency == "UNK":
            matching_currencies = {key[2] for key in grouped if key[0] == metric_date and key[1] == source_system}
            if len(matching_currencies) == 1:
                currency = next(iter(matching_currencies))
        key = (metric_date, source_system, currency)
        row = grouped.setdefault(
            key,
            {
                "metric_date": metric_date,
                "source_system": key[1],
                "currency": key[2],
                "total_orders": 0,
                "total_order_value": None,
                "delivered_orders": 0,
                "active_deliveries": 0,
                "late_deliveries": 0,
                "late_delivery_rate": None,
                "average_delivery_time_days": None,
                "return_requests": 0,
                "return_rate": None,
                "gold_updated_at": _timestamp(record.get("last_updated_timestamp"), updated_at),
            },
        )
        metric = record.get("metric_name")
        value = _number(record.get("metric_value"), 0)
        if metric == "total_orders":
            row["total_orders"] = _int(value)
        elif metric == "total_order_value":
            row["total_order_value"] = _number(record.get("amount_total"), value)
        elif metric == "completed_deliveries":
            row["delivered_orders"] = _int(value)
        elif metric == "active_deliveries":
            row["active_deliveries"] = _int(value)
        elif metric == "late_delivery_rate":
            row["late_delivery_rate"] = value
            row["late_deliveries"] = _int(record.get("metric_numerator"))
        elif metric == "average_delivery_duration_days":
            row["average_delivery_time_days"] = value
        elif metric == "return_requests":
            row["return_requests"] += _int(value)
    for row in grouped.values():
        if row["total_orders"]:
            row["return_rate"] = Decimal(row["return_requests"]) / Decimal(row["total_orders"])
    return list(grouped.values())


def build_category_rows(records: Iterable[dict[str, Any]], updated_at: datetime | None = None) -> list[dict[str, Any]]:
    updated_at = updated_at or datetime.now(timezone.utc)
    rows = []
    for record in records:
        if record.get("metric_name") != "orders_by_category" or record.get("metric_date") is None:
            continue
        rows.append(
            {
                "metric_date": record["metric_date"],
                "source_system": str(record.get("source_system") or "unknown"),
                "category": str(record.get("dimension_value") or "UNKNOWN"),
                "order_count": _int(record.get("metric_value")),
                "order_value": _number(record.get("amount_total")),
                "gold_updated_at": _timestamp(record.get("last_updated_timestamp"), updated_at),
            }
        )
    return rows


def build_delivery_rows(records: Iterable[dict[str, Any]], updated_at: datetime | None = None) -> list[dict[str, Any]]:
    updated_at = updated_at or datetime.now(timezone.utc)
    rows = []
    for record in records:
        if record.get("metric_name") != "carrier_delivery_performance" or record.get("metric_date") is None:
            continue
        rows.append(
            {
                "metric_date": record["metric_date"],
                "source_system": str(record.get("source_system") or "unknown"),
                "carrier": str(record.get("dimension_value") or "UNKNOWN"),
                "completed_deliveries": _int(record.get("metric_value")),
                "delivery_count": _int(record.get("metric_denominator")),
                "average_delivery_time_hours": None,
                "gold_updated_at": _timestamp(record.get("last_updated_timestamp"), updated_at),
            }
        )
    return rows


def build_realtime_rows(
    order_records: Iterable[dict[str, Any]],
    delivery_records: Iterable[dict[str, Any]],
    return_records: Iterable[dict[str, Any]],
    updated_at: datetime | None = None,
) -> list[dict[str, Any]]:
    updated_at = updated_at or datetime.now(timezone.utc)
    grouped: dict[tuple[Any, Any, str, str], dict[str, Any]] = {}

    def row_for(record: dict[str, Any]) -> dict[str, Any]:
        start = record.get("window_start")
        end = record.get("window_end")
        currency = _currency(record.get("devise"))
        if currency == "UNK":
            matching_currencies = {key[3] for key in grouped if key[:2] == (start, end)}
            if len(matching_currencies) == 1:
                currency = next(iter(matching_currencies))
        key = (start, end, "operational", currency)
        return grouped.setdefault(
            key,
            {
                "window_start": start,
                "window_end": end,
                "source_system": "operational",
                "currency": key[3],
                "new_orders": 0,
                "total_order_value": None,
                "completed_deliveries": 0,
                "late_deliveries": 0,
                "failed_delivery_attempts": 0,
                "return_events": 0,
                "gold_updated_at": updated_at,
            },
        )

    for record in order_records:
        if record.get("metric_type") not in {"new_orders", "new_orders_1m"}:
            continue
        row = row_for(record)
        row["new_orders"] += _int(record.get("new_orders"))
        if record.get("total_order_value") is not None:
            row["total_order_value"] = _number(record.get("total_order_value"))
    for record in delivery_records:
        row = row_for(record)
        row["completed_deliveries"] += _int(record.get("completed_deliveries"))
        row["late_deliveries"] += _int(record.get("late_completed_deliveries"))
        row["failed_delivery_attempts"] += _int(record.get("failed_delivery_attempts"))
    for record in return_records:
        row = row_for(record)
        row["return_events"] += _int(record.get("return_events"))
    return list(grouped.values())


def _create_spark():
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.appName("ecommerce-analytics-sync")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.delta.logStore.s3a.impl", "io.delta.storage.S3SingleDriverLogStore")
        .config("spark.hadoop.fs.s3a.endpoint", f"http://{os.getenv('MINIO_ENDPOINT', 'minio:9000')}")
        .config("spark.hadoop.fs.s3a.access.key", os.getenv("MINIO_ACCESS_KEY", "minioadmin"))
        .config("spark.hadoop.fs.s3a.secret.key", os.getenv("MINIO_SECRET_KEY", "minioadmin"))
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", os.getenv("MINIO_SECURE", "false"))
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    )
    return builder.getOrCreate()


def _read_delta(spark: Any, path: str) -> Any | None:
    from delta.tables import DeltaTable

    if not DeltaTable.isDeltaTable(spark, path):
        LOGGER.warning("Delta Gold table is unavailable: %s", path)
        return None
    return spark.read.format("delta").load(path)


def _records(frame: Any) -> list[dict[str, Any]]:
    return [row.asDict(recursive=True) for row in frame.toLocalIterator()] if frame is not None else []


def _read_json_reports(spark: Any, path: str) -> list[dict[str, Any]]:
    try:
        return _records(spark.read.option("multiLine", True).json(f"{path.rstrip('/')}/*.json"))
    except Exception as error:
        LOGGER.warning("Report path unavailable: %s (%s)", path, error)
        return []


def _read_reconciliation_reports(spark: Any, path: str) -> list[dict[str, Any]]:
    try:
        frame = spark.read.text(f"{path.rstrip('/')}/*")
        return [json.loads(row["value"]) for row in frame.collect()]
    except Exception as error:
        LOGGER.warning("Reconciliation report path unavailable: %s (%s)", path, error)
        return []


def build_pipeline_health_rows(
    monitoring_reports: Iterable[dict[str, Any]],
    reconciliation_reports: Iterable[dict[str, Any]],
    checked_at: datetime | None = None,
) -> list[dict[str, Any]]:
    checked_at = checked_at or datetime.now(timezone.utc)
    monitoring = max(list(monitoring_reports), key=lambda item: item.get("execution_timestamp", ""), default=None)
    rows: list[dict[str, Any]] = []
    if monitoring:
        execution_time = _timestamp(monitoring.get("execution_timestamp"), checked_at)
        for component, details in (monitoring.get("services") or {}).items():
            # Spark may infer a string when an older report used a scalar for this component.
            if isinstance(details, str) and details.startswith("{"):
                details = json.loads(details)
            if not isinstance(details, dict):
                continue
            status = str(details.get("status", "unknown"))
            rows.append(
                {
                    "component": component,
                    "status": status,
                    "checked_at": execution_time,
                    "latest_success_at": execution_time if status in {"healthy", "active"} else None,
                    "freshness_seconds": max(0.0, (checked_at - execution_time).total_seconds()),
                    "data_quality_failures": 0,
                    "details": details,
                }
            )
    quality = monitoring.get("data_quality") if monitoring else None
    if quality is not None:
        failures = sum(
            _int(count)
            for check in ("missing_mandatory_identifiers", "duplicate_business_records", "invalid_status_or_category_rows")
            for count in (quality.get(check) or {}).values()
        )
        failures += sum(not item.get("objects") for item in (quality.get("availability") or {}).values())
        quality_status = "failed" if failures else "healthy" if quality.get("reconciliation_report_available") else "unknown"
        rows.append(
            {
                "component": "data_quality",
                "status": quality_status,
                "checked_at": execution_time,
                "latest_success_at": execution_time if quality_status == "healthy" else None,
                "freshness_seconds": max(0.0, (checked_at - execution_time).total_seconds()),
                "data_quality_failures": failures,
                "details": quality,
            }
        )
    reconciliation = max(
        list(reconciliation_reports), key=lambda item: item.get("execution_timestamp", ""), default=None
    )
    if reconciliation:
        execution_time = _timestamp(reconciliation.get("execution_timestamp"), checked_at)
        rows.append(
            {
                "component": "reconciliation",
                "status": str(reconciliation.get("status", "unknown")).lower(),
                "checked_at": execution_time,
                "latest_success_at": execution_time if reconciliation.get("status") == "PASSED" else None,
                "freshness_seconds": max(0.0, (checked_at - execution_time).total_seconds()),
                "data_quality_failures": len(reconciliation.get("failed_validation_rules") or []),
                "details": reconciliation,
            }
        )
    return rows


def build_overdue_health_row(
    delivery_records: Iterable[dict[str, Any]], checked_at: datetime | None = None
) -> dict[str, Any]:
    """Evaluate active delivery deadlines from unified facts at synchronization time."""
    checked_at = checked_at or datetime.now(timezone.utc)
    terminal = {"DELIVERED", "RETURNED", "CANCELLED"}
    overdue = 0
    for record in delivery_records:
        if record.get("is_deleted") or str(record.get("statut_livraison") or "") in terminal:
            continue
        deadline = record.get("date_livraison_prevue")
        if deadline is not None and _timestamp(deadline, checked_at) < checked_at:
            overdue += 1
    return {
        "component": "overdue_deliveries",
        "status": "alert" if overdue else "healthy",
        "checked_at": checked_at,
        "latest_success_at": checked_at,
        "freshness_seconds": 0,
        "data_quality_failures": 0,
        "details": {"overdue_active_deliveries": overdue, "evaluated_at": checked_at.isoformat()},
    }


def _upsert_rows(
    connection: psycopg.Connection, table: str, rows: list[dict[str, Any]], schema: str = "analytics"
) -> int:
    if not rows:
        return 0
    columns = UPSERT_COLUMNS[table]
    keys = UPSERT_KEYS[table]
    assignments = sql.SQL(", ").join(
        sql.SQL("{0} = EXCLUDED.{0}").format(sql.Identifier(column))
        for column in columns
        if column not in keys
    )
    query = sql.SQL("INSERT INTO {}.{} ({}) VALUES ({}) ON CONFLICT ({}) DO UPDATE SET {}").format(
        sql.Identifier(schema),
        sql.Identifier(table),
        sql.SQL(", ").join(sql.Identifier(column) for column in columns),
        sql.SQL(", ").join(sql.Placeholder() for _ in columns),
        sql.SQL(", ").join(sql.Identifier(key) for key in keys),
        assignments,
    )
    if table == "pipeline_health":
        query += sql.SQL(" WHERE EXCLUDED.checked_at >= {}.checked_at").format(sql.Identifier(table))
    for row in rows:
        values = [
            Json(row[column]) if table == "pipeline_health" and column == "details" else row.get(column)
            for column in columns
        ]
        connection.execute(query, values)
    return len(rows)


def publish_monitoring_health(report: dict[str, Any], config: AnalyticsConfig | None = None) -> None:
    config = config or AnalyticsConfig()
    try:
        with psycopg.connect(config.postgres_dsn, connect_timeout=3) as connection:
            connection.execute("SET LOCAL lock_timeout = '3s'")
            _upsert_rows(connection, "pipeline_health", build_pipeline_health_rows([report], []), config.schema)
    except psycopg.Error as error:
        LOGGER.warning("Monitoring checks could not be published to Analytics (%s)", type(error).__name__)


def ensure_schema(connection: psycopg.Connection, config: AnalyticsConfig) -> None:
    connection.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {} ").format(sql.Identifier(config.schema)))
    for definition in TABLE_DEFINITIONS.values():
        connection.execute(definition.replace("analytics", config.schema, 1))
    if not config.grafana_db_password:
        raise ValueError("GRAFANA_DB_PASSWORD must be configured before creating the Grafana reader")
    role_exists = connection.execute(
        "SELECT EXISTS (SELECT FROM pg_roles WHERE rolname = %s)",
        (config.grafana_db_user,),
    ).fetchone()[0]
    role_statement = "ALTER ROLE" if role_exists else "CREATE ROLE"
    connection.execute(
        sql.SQL("{} {} LOGIN PASSWORD {}").format(
            sql.SQL(role_statement),
            sql.Identifier(config.grafana_db_user),
            sql.Literal(config.grafana_db_password),
        )
    )
    connection.execute(
        sql.SQL("GRANT USAGE ON SCHEMA {} TO {} ").format(
            sql.Identifier(config.schema), sql.Identifier(config.grafana_db_user)
        )
    )
    connection.execute(
        sql.SQL("GRANT SELECT ON ALL TABLES IN SCHEMA {} TO {} ").format(
            sql.Identifier(config.schema), sql.Identifier(config.grafana_db_user)
        )
    )
    connection.execute(
        sql.SQL("ALTER DEFAULT PRIVILEGES IN SCHEMA {} GRANT SELECT ON TABLES TO {} ").format(
            sql.Identifier(config.schema), sql.Identifier(config.grafana_db_user)
        )
    )


def synchronize(config: AnalyticsConfig | None = None) -> dict[str, int]:
    from analytics.dashboard import ensure_dashboard_schema, publish_dashboard_table

    config = config or AnalyticsConfig()
    spark = _create_spark()
    started_at = datetime.now(timezone.utc)
    try:
        unified_daily = _read_delta(spark, f"{config.gold_root}/daily_metrics")
        unified_category = _read_delta(spark, f"{config.gold_root}/category_metrics")
        unified_carrier = _read_delta(spark, f"{config.gold_root}/carrier_metrics")
        unified_deliveries = _read_delta(spark, f"{config.unified_fact_root}/fact_deliveries")
        streaming_orders = _read_delta(spark, f"{config.streaming_gold_root}/order_metrics")
        streaming_deliveries = _read_delta(spark, f"{config.streaming_gold_root}/delivery_metrics")
        streaming_returns = _read_delta(spark, f"{config.streaming_gold_root}/return_metrics")
        monitoring = _read_json_reports(spark, config.monitoring_report_root)
        reconciliation = _read_reconciliation_reports(spark, config.reconciliation_report_root)
        dashboard_orders = _read_delta(spark, f"{config.gold_root}/dashboard_orders")
        dashboard_events = _read_delta(spark, f"{config.gold_root}/dashboard_delivery_events")
        with psycopg.connect(config.postgres_dsn) as connection:
            with connection.transaction():
                connection.execute("SET LOCAL TIME ZONE 'UTC'")
                ensure_schema(connection, config)
                ensure_dashboard_schema(connection, config.schema)
                dashboard_count = publish_dashboard_table(connection, config.schema, "dashboard_orders", dashboard_orders)
                event_count = publish_dashboard_table(connection, config.schema, "dashboard_delivery_events", dashboard_events)
                health_rows = build_pipeline_health_rows(monitoring, reconciliation)
                health_rows.append(build_overdue_health_row(_records(unified_deliveries), started_at))
                counts = {
                    "daily_metrics": _upsert_rows(
                        connection,
                        "daily_metrics",
                        build_daily_metric_rows(_records(unified_daily)),
                    ),
                    "category_metrics": _upsert_rows(
                        connection,
                        "category_metrics",
                        build_category_rows(_records(unified_category)),
                    ),
                    "delivery_metrics": _upsert_rows(
                        connection,
                        "delivery_metrics",
                        build_delivery_rows(_records(unified_carrier)),
                    ),
                    "realtime_metrics": _upsert_rows(
                        connection,
                        "realtime_metrics",
                        build_realtime_rows(
                            _records(streaming_orders), _records(streaming_deliveries), _records(streaming_returns)
                        ),
                    ),
                    "pipeline_health": _upsert_rows(connection, "pipeline_health", health_rows),
                    "dashboard_orders": dashboard_count,
                    "dashboard_delivery_events": event_count,
                }
                finished_at = datetime.now(timezone.utc)
                alert_config = {
                    "component": "alert_config", "status": "configured", "checked_at": finished_at,
                    "latest_success_at": finished_at, "freshness_seconds": 0, "data_quality_failures": 0,
                    "details": {
                        "late_rate": float(os.getenv("GRAFANA_ALERT_LATE_RATE", "0.15")),
                        "min_delivered": int(os.getenv("GRAFANA_ALERT_MIN_DELIVERED", "20")),
                        "overdue_count": int(os.getenv("GRAFANA_ALERT_OVERDUE_COUNT", "0")),
                        "stale_minutes": int(os.getenv("GRAFANA_ALERT_STALE_MINUTES", "15")),
                        "critical_count": int(os.getenv("GRAFANA_ALERT_CRITICAL_COUNT", "0")),
                        "schedule_minutes": int(os.getenv("ANALYTICS_SYNC_INTERVAL_MINUTES", "5")),
                    },
                }
                _upsert_rows(connection, "pipeline_health", [alert_config])
                health = {
                    "component": "analytics_sync",
                    "status": "healthy",
                    "checked_at": finished_at,
                    "latest_success_at": finished_at,
                    "freshness_seconds": 0,
                    "data_quality_failures": 0,
                    "details": {"counts": counts, "source": "unified_and_streaming_delta"},
                }
                counts["pipeline_health"] += _upsert_rows(connection, "pipeline_health", [health])
        LOGGER.info("Analytics synchronization completed: %s", counts)
        try:
            from ml.features import capture_creations
            from reconciliation.config import ReconciliationConfig

            with psycopg.connect(config.postgres_dsn) as connection:
                connection.execute("SET LOCAL TIME ZONE 'UTC'")
                captured = capture_creations(spark, connection, ReconciliationConfig().operational_event_root)
                LOGGER.info("Captured %d original order snapshots for scoring", captured)
        except Exception:
            LOGGER.exception("ML input capture failed. Missing snapshots will be retried next sync.")
        return counts
    finally:
        spark.stop()


def main() -> None:
    logging.basicConfig(
        level=os.getenv("ANALYTICS_LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(name)s %(message)s"
    )
    result = synchronize()
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
