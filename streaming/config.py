from __future__ import annotations

import os
from dataclasses import dataclass


def _int(name: str, default: int) -> int:
    return int(os.getenv(name, str(default)))


@dataclass(frozen=True)
class StreamingConfig:
    kafka_bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
    topics: tuple[str, ...] = tuple(
        topic.strip()
        for topic in os.getenv(
            "SPARK_STREAMING_TOPICS",
            "ecommerce.public.orders,ecommerce.public.order_items,ecommerce.public.products,"
            "ecommerce.public.deliveries,ecommerce.public.delivery_events,ecommerce.public.carriers,"
            "ecommerce.public.returns",
        ).split(",")
        if topic.strip()
    )
    starting_offsets: str = os.getenv("SPARK_STARTING_OFFSETS", "earliest")
    max_offsets_per_trigger: int = _int("SPARK_MAX_OFFSETS_PER_TRIGGER", 1000)
    trigger_seconds: int = _int("SPARK_TRIGGER_SECONDS", 5)
    window_duration: str = os.getenv("SPARK_WINDOW_DURATION", "5 minutes")
    minute_window_duration: str = os.getenv("SPARK_MINUTE_WINDOW_DURATION", "1 minute")
    lakehouse_checkpoint_root: str = os.getenv(
        "SPARK_LAKEHOUSE_CHECKPOINT_ROOT",
        "s3a://delivery-lake/checkpoints/phase7",
    )
    event_log_dir: str = os.getenv("SPARK_EVENT_LOG_DIR", "/tmp/spark-events")
    driver_host: str = os.getenv("SPARK_DRIVER_HOST", "spark-lakehouse")
    driver_ui_port: int = _int("SPARK_DRIVER_UI_PORT", 4041)
    shuffle_partitions: int = _int("SPARK_SHUFFLE_PARTITIONS", 4)
    log_level: str = os.getenv("SPARK_LOG_LEVEL", "WARN")
    minio_endpoint: str = os.getenv("MINIO_ENDPOINT", "minio:9000")
    minio_access_key: str = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
    minio_secret_key: str = os.getenv("MINIO_SECRET_KEY", "minioadmin")
    minio_secure: bool = os.getenv("MINIO_SECURE", "false").lower() == "true"
    lakehouse_root: str = os.getenv("SPARK_LAKEHOUSE_ROOT", "s3a://delivery-lake")

    @property
    def trigger(self) -> str:
        return f"{self.trigger_seconds} seconds"
