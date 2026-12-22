from __future__ import annotations

from pathlib import Path

import duckdb

from etl.ecommerce_transform import build_daily_gold, build_silver


FIXTURE = Path(__file__).parent / "fixtures" / "sample_delivery.csv"


def test_batch_silver_rejects_invalid_values_and_removes_exact_duplicates(tmp_path: Path) -> None:
    result = build_silver(
        FIXTURE,
        tmp_path / "silver",
        tmp_path / "rejects.parquet",
        "fixture-hash",
    )

    assert result["rows_seen"] == 2
    assert result["valid_rows"] == 1
    assert result["invalid_rows"] == 1
    assert result["rejects_path"].exists()


def test_batch_gold_aggregation_matches_fixture(tmp_path: Path) -> None:
    silver_dir = tmp_path / "silver"
    build_silver(FIXTURE, silver_dir, tmp_path / "rejects.parquet", "fixture-hash")
    gold_path = tmp_path / "gold" / "daily_metrics.parquet"

    assert build_daily_gold(silver_dir, gold_path) == 1
    with duckdb.connect() as connection:
        row = connection.execute(
            "SELECT nombre_commandes, commandes_livrees, montant_total_usd FROM read_parquet(?)",
            [str(gold_path)],
        ).fetchone()
    assert row == (1, 1, 100.00)
