from __future__ import annotations

import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from etl.ecommerce_extract import inspect_source, source_metadata
from etl.ecommerce_transform import build_daily_gold, build_silver
from etl.minio_storage import (
    download_parquet_tree,
    ensure_bucket,
    get_bucket,
    get_minio_client,
    upload_file,
    upload_json,
    upload_parquet_tree,
)


def _source_context(csv_path: str | Path) -> dict[str, Any]:
    source = inspect_source(csv_path)
    if source["missing_columns"]:
        raise ValueError(f"Missing required columns: {', '.join(source['missing_columns'])}")

    metadata = source_metadata(csv_path)
    source_hash = metadata["source_sha256"]
    source_prefix = f"empreinte_source={source_hash}"
    return {
        "bucket": get_bucket(),
        "source_name": metadata["source_name"],
        "source_sha256": source_hash,
        "source_size_bytes": metadata["source_size_bytes"],
        "bronze_prefix": f"bronze/commandes/{source_prefix}",
        "silver_prefix": f"silver/commandes/{source_prefix}",
        "rejects_prefix": f"silver/rejets/{source_prefix}",
        "gold_prefix": f"gold/statistiques_journalieres/{source_prefix}",
    }


def run_bronze_layer(csv_path: str | Path) -> dict[str, Any]:
    """Store the original CSV in Bronze and return context for downstream tasks."""
    context = _source_context(csv_path)
    client = get_minio_client()
    ensure_bucket(client, context["bucket"])

    object_name = f"{context['bronze_prefix']}/{context['source_name']}"
    upload_file(client, context["bucket"], object_name, csv_path, "text/csv")
    upload_json(client, context["bucket"], f"{context['bronze_prefix']}/manifest.json", {
        "layer": "bronze",
        "source_name": context["source_name"],
        "source_sha256": context["source_sha256"],
        "source_size_bytes": context["source_size_bytes"],
        "object": object_name,
    })
    return {**context, "bronze_object": object_name}


def run_silver_layer(csv_path: str | Path, context: dict[str, Any]) -> dict[str, Any]:
    """Clean the CSV, write Silver Parquet, and store rejected rows."""
    client = get_minio_client()
    with tempfile.TemporaryDirectory(prefix="delivery-silver-") as temporary:
        work_dir = Path(temporary)
        silver_dir = work_dir / "silver"
        rejects_path = work_dir / "rejets.parquet"
        result = build_silver(csv_path, silver_dir, rejects_path, context["source_sha256"])
        silver_objects = upload_parquet_tree(
            client, context["bucket"], context["silver_prefix"], silver_dir
        )
        rejects_object = None
        if result["rejects_path"]:
            rejects_object = f"{context['rejects_prefix']}/rejets.parquet"
            upload_file(
                client, context["bucket"], rejects_object, result["rejects_path"],
                "application/vnd.apache.parquet",
            )

    manifest = {
        "layer": "silver",
        "source_name": context["source_name"],
        "source_sha256": context["source_sha256"],
        "rows_seen": result["rows_seen"],
        "valid_rows": result["valid_rows"],
        "invalid_rows": result["invalid_rows"],
        "silver_objects": silver_objects,
        "rejects_object": rejects_object,
    }
    upload_json(
        client, context["bucket"], f"{context['silver_prefix']}/manifest.json", manifest
    )
    return {
        **context,
        "raw_rows": result["rows_seen"],
        "valid_rows": result["valid_rows"],
        "invalid_rows": result["invalid_rows"],
        "silver_objects": silver_objects,
        "rejects_object": rejects_object,
    }


def run_gold_layer(context: dict[str, Any]) -> dict[str, Any]:
    """Aggregate Silver Parquet into the daily Gold dataset."""
    client = get_minio_client()
    with tempfile.TemporaryDirectory(prefix="delivery-gold-") as temporary:
        work_dir = Path(temporary)
        silver_dir = work_dir / "silver"
        silver_files = download_parquet_tree(
            client, context["bucket"], context["silver_prefix"], silver_dir
        )
        if not silver_files:
            raise FileNotFoundError(
                f"No Silver Parquet objects found under {context['silver_prefix']}"
            )

        gold_path = work_dir / "statistiques_journalieres.parquet"
        gold_rows = build_daily_gold(silver_dir, gold_path)
        gold_object = f"{context['gold_prefix']}/statistiques_journalieres.parquet"
        if gold_rows:
            upload_file(
                client, context["bucket"], gold_object, gold_path,
                "application/vnd.apache.parquet",
            )
        else:
            gold_object = None

    upload_json(client, context["bucket"], f"{context['gold_prefix']}/manifest.json", {
        "layer": "gold",
        "source_name": context["source_name"],
        "source_sha256": context["source_sha256"],
        "gold_rows": gold_rows,
        "gold_object": gold_object,
    })
    return {**context, "aggregate_rows": gold_rows, "gold_object": gold_object}


def run_pipeline(csv_path: str | Path) -> dict[str, Any]:
    source = inspect_source(csv_path)
    if source["missing_columns"]:
        raise ValueError(f"Missing required columns: {', '.join(source['missing_columns'])}")

    metadata = source_metadata(csv_path)
    source_hash = metadata["source_sha256"]
    bucket = get_bucket()
    client = get_minio_client()
    ensure_bucket(client, bucket)

    source_prefix = f"empreinte_source={source_hash}"
    bronze_prefix = f"bronze/commandes/{source_prefix}"
    silver_prefix = f"silver/commandes/{source_prefix}"
    rejects_prefix = f"silver/rejets/{source_prefix}"
    gold_prefix = f"gold/statistiques_journalieres/{source_prefix}"

    bronze_object = f"{bronze_prefix}/{metadata['source_name']}"
    upload_file(client, bucket, bronze_object, csv_path, "text/csv")

    with tempfile.TemporaryDirectory(prefix="delivery-lake-") as temporary:
        work_dir = Path(temporary)
        silver_dir = work_dir / "silver"
        rejects_path = work_dir / "rejets.parquet"
        gold_path = work_dir / "statistiques_journalieres.parquet"

        silver_result = build_silver(csv_path, silver_dir, rejects_path, source_hash)
        silver_objects = upload_parquet_tree(client, bucket, silver_prefix, silver_dir)

        rejects_object = None
        if silver_result["rejects_path"]:
            rejects_object = f"{rejects_prefix}/rejets.parquet"
            upload_file(
                client, bucket, rejects_object, silver_result["rejects_path"],
                "application/vnd.apache.parquet",
            )

        gold_rows = build_daily_gold(silver_dir, gold_path)
        gold_object = f"{gold_prefix}/statistiques_journalieres.parquet"
        if gold_rows:
            upload_file(client, bucket, gold_object, gold_path, "application/vnd.apache.parquet")
        else:
            gold_object = None

        loaded_at = datetime.now(timezone.utc).isoformat()
        manifest = {
            "source_name": metadata["source_name"],
            "source_sha256": source_hash,
            "source_size_bytes": metadata["source_size_bytes"],
            "loaded_at_utc": loaded_at,
            "rows_seen": silver_result["rows_seen"],
            "valid_rows": silver_result["valid_rows"],
            "invalid_rows": silver_result["invalid_rows"],
            "gold_rows": gold_rows,
            "silver_objects": silver_objects,
            "rejects_object": rejects_object,
            "gold_object": gold_object,
        }
        upload_json(client, bucket, f"{bronze_prefix}/manifest.json", manifest)
        upload_json(client, bucket, f"{silver_prefix}/manifest.json", manifest)
        upload_json(client, bucket, f"{gold_prefix}/manifest.json", manifest)

    return {
        "bucket": bucket,
        "source_sha256": source_hash,
        "raw_rows": silver_result["rows_seen"],
        "valid_rows": silver_result["valid_rows"],
        "invalid_rows": silver_result["invalid_rows"],
        "aggregate_rows": gold_rows,
        "bronze_object": bronze_object,
        "silver_objects": silver_objects,
        "rejects_object": rejects_object,
        "gold_object": gold_object,
    }
