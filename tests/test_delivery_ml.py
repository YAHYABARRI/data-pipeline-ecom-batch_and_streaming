from datetime import datetime, timedelta, timezone
from unittest.mock import patch

from ml.features import creation_features, features
from ml.predict import monitor_model, predict, risk_level


def test_creation_time_contract_and_missing_values():
    created = datetime(2026, 5, 4, 23, 59, tzinfo=timezone.utc)
    due = created + timedelta(days=7, milliseconds=50)
    limits = {"promised_days": [7], "min_amount": 10, "max_amount": 1000}
    values, status = creation_features(created, 100, "USD", due, limits)
    assert status == "SCORED"
    assert values == features(created.date(), 100, 7) == [100.0, 7, "1", "5"]
    assert creation_features(created, None, "USD", due, limits) == (None, "MISSING")
    assert creation_features(created, 100, "USD", None, limits) == (None, "MISSING")
    assert creation_features(created, 100, "EUR", due, limits) == (None, "INCOMPATIBLE")
    assert creation_features(created, 100, "USD", due + timedelta(hours=4), limits) == (None, "INCOMPATIBLE")


def test_validation_thresholds_leave_ties_out_of_higher_queue():
    thresholds = {"medium": 0.6, "high": 0.8}
    assert risk_level(0.6, thresholds) == "LOW"
    assert risk_level(0.8, thresholds) == "MEDIUM"
    assert risk_level(0.81, thresholds) == "HIGH"


def test_unavailable_model_is_reported_and_does_not_block_reconciliation():
    with (
        patch("ml.predict.psycopg.connect"),
        patch("ml.predict.model_artifact", side_effect=OSError),
        patch("ml.predict.load_model", side_effect=OSError),
        patch("ml.predict.score_pending") as score,
        patch("ml.predict.publish_monitoring_health") as report,
    ):
        assert monitor_model()["status"] == "unavailable"
        assert predict()["status"] == "error"
        score.assert_not_called()
        assert report.call_args.args[0]["services"]["delivery_scoring"]["status"] == "error"
