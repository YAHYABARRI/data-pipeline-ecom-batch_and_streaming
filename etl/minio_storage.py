from __future__ import annotations

import io
import json
import os
import shutil
import time
from pathlib import Path, PurePosixPath
from typing import Any

from minio import Minio


def get_minio_client() -> Minio:
    return Minio(
        os.getenv("MINIO_ENDPOINT", "localhost:9000"),
        access_key=os.getenv("MINIO_ACCESS_KEY", "minioadmin"),
        secret_key=os.getenv("MINIO_SECRET_KEY", "minioadmin"),
        secure=os.getenv("MINIO_SECURE", "false").lower() == "true",
    )


def get_bucket() -> str:
    return os.getenv("MINIO_BUCKET", "delivery-lake")


def ensure_bucket(client: Minio, bucket: str) -> None:
    last_error: Exception | None = None
    for _ in range(30):
        try:
            if not client.bucket_exists(bucket):
                client.make_bucket(bucket)
            return
        except Exception as error:
            last_error = error
            time.sleep(2)
    raise RuntimeError(f"MinIO bucket is unavailable: {bucket}") from last_error


def upload_file(client: Minio, bucket: str, object_name: str, path: str | Path,
                content_type: str = "application/octet-stream") -> None:
    client.fput_object(bucket, object_name, str(path), content_type=content_type)


def upload_json(client: Minio, bucket: str, object_name: str, value: dict[str, Any]) -> None:
    payload = json.dumps(value, ensure_ascii=False, indent=2).encode("utf-8")
    client.put_object(
        bucket,
        object_name,
        io.BytesIO(payload),
        length=len(payload),
        content_type="application/json",
    )


def upload_parquet_tree(client: Minio, bucket: str, prefix: str,
                        directory: str | Path) -> list[str]:
    root = Path(directory)
    objects = []
    for path in sorted(root.rglob("*.parquet")):
        object_name = PurePosixPath(prefix, path.relative_to(root).as_posix()).as_posix()
        upload_file(client, bucket, object_name, path, "application/vnd.apache.parquet")
        objects.append(object_name)
    return objects


def download_parquet_tree(client: Minio, bucket: str, prefix: str,
                          destination: str | Path) -> list[Path]:
    root = Path(destination)
    files = []
    for item in client.list_objects(bucket, prefix=prefix, recursive=True):
        if not item.object_name.endswith(".parquet"):
            continue
        relative = PurePosixPath(item.object_name.removeprefix(prefix)).as_posix().lstrip("/")
        path = root.joinpath(*PurePosixPath(relative).parts)
        path.parent.mkdir(parents=True, exist_ok=True)
        response = client.get_object(bucket, item.object_name)
        try:
            with path.open("wb") as output:
                shutil.copyfileobj(response, output)
        finally:
            response.close()
            response.release_conn()
        files.append(path)
    return files
