from pathlib import Path


DAG_DIR = Path(__file__).resolve().parents[1] / "dags"


def _dag_text(name: str) -> str:
    return (DAG_DIR / name).read_text(encoding="utf-8")


def test_three_phase9_dags_are_present_with_expected_tasks():
    delivery = _dag_text("delivery_pipeline.py")
    reconciliation = _dag_text("reconciliation_pipeline.py")
    monitoring = _dag_text("monitoring_pipeline.py")

    for task_name in ("extract_data", "transform_silver", "generate_gold", "validate_data"):
        assert f"def {task_name}" in delivery
    for task_name in ("check_sources", "reconcile_silver", "update_gold", "validate_results", "sync_analytics"):
        assert f"def {task_name}" in reconciliation
    for task_name in ("check_services", "check_data_quality", "generate_report"):
        assert f"def {task_name}" in monitoring


def test_dags_prevent_overlap_and_keep_spark_streaming_out_of_airflow_tasks():
    for name in ("delivery_pipeline.py", "reconciliation_pipeline.py", "monitoring_pipeline.py"):
        text = _dag_text(name)
        assert "max_active_runs=1" in text
        assert 'retries": 2' in text

    reconciliation = _dag_text("reconciliation_pipeline.py")
    assert "spark-submit" in reconciliation or "SPARK_SUBMIT" in reconciliation
    assert "streaming_pipeline.py" not in reconciliation
