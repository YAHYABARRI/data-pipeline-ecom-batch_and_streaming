from __future__ import annotations

import os
from dataclasses import dataclass


def _int(name: str, default: int) -> int:
    return int(os.getenv(name, str(default)))


@dataclass(frozen=True)
class ReconciliationConfig:
    lakehouse_root: str = os.getenv("RECON_LAKEHOUSE_ROOT", "s3a://delivery-lake")
    historical_silver_path: str = os.getenv(
        "RECON_HISTORICAL_SILVER_PATH",
        "s3a://delivery-lake/silver/commandes",
    )
    operational_event_root: str = os.getenv(
        "RECON_OPERATIONAL_EVENT_ROOT",
        "s3a://delivery-lake/silver/streaming",
    )
    reconciliation_report_root: str = os.getenv(
        "RECON_REPORT_ROOT",
        "s3a://delivery-lake/reports/reconciliation",
    )
    business_timezone: str = os.getenv("RECON_BUSINESS_TIMEZONE", "UTC")
    gold_window_timezone: str = os.getenv("RECON_GOLD_TIMEZONE", "UTC")
    shuffle_partitions: int = _int("RECON_SHUFFLE_PARTITIONS", 4)
    postgres_host: str = os.getenv("POSTGRES_HOST", "postgres")
    postgres_port: int = _int("POSTGRES_PORT", 5432)
    postgres_db: str = os.getenv("POSTGRES_DB", "ecommerce")
    postgres_user: str = os.getenv("POSTGRES_USER", "ecommerce_app")
    postgres_password: str = os.getenv("POSTGRES_PASSWORD", "ecommerce_dev_password")
    postgres_jdbc_package: str = os.getenv(
        "RECON_POSTGRES_JDBC_PACKAGE",
        "org.postgresql:postgresql:42.7.14",
    )
    delta_package: str = os.getenv(
        "SPARK_DELTA_PACKAGE",
        "io.delta:delta-spark_4.3_2.13:4.5.0",
    )
    hadoop_aws_package: str = os.getenv(
        "SPARK_HADOOP_AWS_PACKAGE",
        "org.apache.hadoop:hadoop-aws:3.4.2",
    )
    minio_endpoint: str = os.getenv("MINIO_ENDPOINT", "minio:9000")
    minio_access_key: str = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
    minio_secret_key: str = os.getenv("MINIO_SECRET_KEY", "minioadmin")
    minio_secure: bool = os.getenv("MINIO_SECURE", "false").lower() == "true"

    @property
    def postgres_jdbc_url(self) -> str:
        return f"jdbc:postgresql://{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
