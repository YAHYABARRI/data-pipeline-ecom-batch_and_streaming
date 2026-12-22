from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

from analytics.sync_gold import (
    _upsert_rows,
    build_daily_metric_rows,
    build_overdue_health_row,
    build_pipeline_health_rows,
    build_realtime_rows,
)


def test_daily_gold_rows_are_pivoted_without_combining_currencies() -> None:
    rows = build_daily_metric_rows(
        [
            {
                "metric_date": date(2026, 1, 1),
                "source_system": "historical",
                "devise": "USD",
                "metric_name": "total_orders",
                "metric_value": 10,
            },
            {
                "metric_date": date(2026, 1, 1),
                "source_system": "historical",
                "devise": "USD",
                "metric_name": "total_order_value",
                "amount_total": Decimal("125.50"),
            },
            {
                "metric_date": date(2026, 1, 1),
                "source_system": "historical",
                "devise": None,
                "metric_name": "return_requests",
                "metric_value": 2,
            },
            {
                "metric_date": date(2026, 1, 1),
                "source_system": "historical",
                "devise": "EUR",
                "metric_name": "total_orders",
                "metric_value": 3,
            },
        ]
    )

    assert len(rows) == 2
    usd = next(row for row in rows if row["currency"] == "USD")
    assert usd["total_orders"] == 10
    assert usd["total_order_value"] == Decimal("125.50")
    assert usd["return_requests"] == 2
    assert usd["return_rate"] == Decimal("0.2")


def test_realtime_gold_rows_are_idempotent_input_projections() -> None:
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    end = start + timedelta(minutes=1)
    rows = build_realtime_rows(
        [
            {
                "window_start": start,
                "window_end": end,
                "devise": "USD",
                "metric_type": "new_orders",
                "new_orders": 2,
                "total_order_value": Decimal("20.00"),
            }
        ],
        [
            {
                "window_start": start,
                "window_end": end,
                "metric_type": "completed_deliveries",
                "completed_deliveries": 1,
                "late_completed_deliveries": 0,
                "failed_delivery_attempts": 0,
            }
        ],
        [],
    )

    assert rows[0]["new_orders"] == 2
    assert rows[0]["completed_deliveries"] == 1
    assert rows[0]["currency"] == "USD"


def test_overdue_delivery_condition_uses_current_time() -> None:
    now = datetime(2026, 1, 10, tzinfo=timezone.utc)
    row = build_overdue_health_row(
        [
            {"statut_livraison": "SHIPPED", "date_livraison_prevue": now - timedelta(minutes=1), "is_deleted": False},
            {"statut_livraison": "DELIVERED", "date_livraison_prevue": now - timedelta(days=1), "is_deleted": False},
        ],
        now,
    )

    assert row["status"] == "alert"
    assert row["details"]["overdue_active_deliveries"] == 1


def test_pipeline_health_missing_reports_is_explicit() -> None:
    assert build_pipeline_health_rows([], []) == []


def test_pipeline_health_handles_mixed_monitoring_report_types() -> None:
    report = {
        "services": {
            "spark_streaming_status": '{"status":"active","queries":1}',
            "old_check": "active",
        },
        "data_quality": {
            "reconciliation_report_available": True,
            "duplicate_business_records": {"fact_orders": 2},
        },
    }
    rows = {row["component"]: row for row in build_pipeline_health_rows([report], [])}

    assert rows["spark_streaming_status"]["status"] == "active"
    assert rows["spark_streaming_status"]["details"]["queries"] == 1
    assert "old_check" not in rows
    assert rows["data_quality"]["status"] == "failed"
    assert rows["data_quality"]["data_quality_failures"] == 2


def test_upsert_rows_executes_one_statement_per_row() -> None:
    class FakeConnection:
        def __init__(self) -> None:
            self.calls = []

        def execute(self, query, values=None):
            self.calls.append((query, values))

    connection = FakeConnection()
    count = _upsert_rows(
        connection,
        "category_metrics",
        [
            {
                "metric_date": date(2026, 1, 1),
                "source_system": "historical",
                "category": "Books",
                "order_count": 2,
                "order_value": Decimal("30.00"),
                "gold_updated_at": datetime.now(timezone.utc),
            }
        ],
    )

    assert count == 1
    assert len(connection.calls) == 1
    query, _ = connection.calls[0]
    assert 'ON CONFLICT ("metric_date", "source_system", "category") DO UPDATE' in query.as_string()
