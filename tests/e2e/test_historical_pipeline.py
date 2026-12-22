from __future__ import annotations

from pathlib import Path

import duckdb
import pytest

from etl.ecommerce_transform import build_daily_gold, build_silver


pytestmark = pytest.mark.e2e

FIXTURE = Path(__file__).parents[1] / "fixtures" / "sample_delivery.csv"


def test_historical_fixture_reaches_silver_and_gold(tmp_path: Path) -> None:
    silver_dir = tmp_path / "silver"
    build_silver(FIXTURE, silver_dir, tmp_path / "rejects.parquet", "historical-e2e-fixture")
    gold_path = tmp_path / "gold" / "daily_metrics.parquet"

    assert build_daily_gold(silver_dir, gold_path) == 1
    with duckdb.connect() as connection:
        count, value = connection.execute(
            "SELECT SUM(nombre_commandes), SUM(montant_total_usd) FROM read_parquet(?)",
            [str(gold_path)],
        ).fetchone()
    assert (count, value) == (1, 100.00)
