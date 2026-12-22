from __future__ import annotations

import os
from pathlib import Path

from etl.ecommerce_extract import CSV_NAME, download_dataset
from etl.ecommerce_pipeline import run_pipeline


def main() -> None:
    default_csv = Path("datasets/raw") / CSV_NAME
    csv_path = Path(os.getenv("ECOMMERCE_CSV_PATH", str(default_csv)))
    if not csv_path.exists():
        download_dataset(csv_path)
    result = run_pipeline(csv_path)
    print(
        f"Medallion pipeline completed: {result['raw_rows']} Bronze rows, "
        f"{result['valid_rows']} Silver rows, {result['invalid_rows']} rejected rows, "
        f"{result['aggregate_rows']} Gold rows in MinIO bucket '{result['bucket']}'."
    )


if __name__ == "__main__":
    main()
