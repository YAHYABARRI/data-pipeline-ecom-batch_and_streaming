from __future__ import annotations

from etl.minio_storage import ensure_bucket, get_bucket, get_minio_client


def main() -> None:
    client = get_minio_client()
    bucket = get_bucket()
    ensure_bucket(client, bucket)
    print(f"Lakehouse bucket ready: {bucket}")


if __name__ == "__main__":
    main()
