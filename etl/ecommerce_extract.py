from __future__ import annotations

import csv
import hashlib
import shutil
from pathlib import Path
from typing import Any

from etl.ecommerce_schema import SOURCE_COLUMNS

DATASET_HANDLE = "datascikhan/e-commerce-delivery-and-shipping-data-2026"
CSV_NAME = "E-commerce_Delivery_Shipping_Data_2026.csv"
REQUIRED_COLUMNS = SOURCE_COLUMNS


def download_dataset(destination: str | Path) -> Path:
    """Download the public Kaggle dataset and copy its CSV to the project."""
    import kagglehub

    destination = Path(destination)
    cache_dir = Path(kagglehub.dataset_download(DATASET_HANDLE))
    source = next(cache_dir.rglob(CSV_NAME))
    destination.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(source, destination)
    return destination


def source_metadata(csv_path: str | Path) -> dict[str, str | int]:
    path = Path(csv_path)
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for block in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(block)
    return {
        "source_name": path.name,
        "source_path": str(path.resolve()),
        "source_sha256": digest.hexdigest(),
        "source_size_bytes": path.stat().st_size,
    }


def inspect_source(csv_path: str | Path) -> dict[str, Any]:
    path = Path(csv_path)
    if not path.is_file():
        raise FileNotFoundError(path)
    with path.open("r", encoding="utf-8-sig", newline="") as source:
        reader = csv.reader(source)
        columns = next(reader, None) or []
        has_data = next(reader, None) is not None
    missing = sorted(set(REQUIRED_COLUMNS) - set(columns))
    return {
        "path": str(path), "columns": columns, "missing_columns": missing,
        "extra_columns": sorted(set(columns) - set(REQUIRED_COLUMNS)), "has_data": has_data,
    }

