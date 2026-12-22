import importlib.util
from pathlib import Path

import pytest


pytest.importorskip("airflow")

DAG_DIR = Path(__file__).resolve().parents[1] / "dags"


@pytest.mark.integration
def test_airflow_dag_modules_import():
    for filename in (
        "delivery_pipeline.py",
        "reconciliation_pipeline.py",
        "monitoring_pipeline.py",
    ):
        path = DAG_DIR / filename
        spec = importlib.util.spec_from_file_location(path.stem, path)
        module = importlib.util.module_from_spec(spec)
        assert spec.loader is not None
        spec.loader.exec_module(module)
