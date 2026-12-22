from __future__ import annotations

from pyspark.sql import SparkSession

from streaming.config import StreamingConfig


def create_spark_session(config: StreamingConfig, enable_delta: bool = False) -> SparkSession:
    builder = (
        SparkSession.builder
        .appName("ecommerce-delivery-cdc-streaming")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(config.shuffle_partitions))
        .config("spark.streaming.stopGracefullyOnShutdown", "true")
        .config("spark.driver.bindAddress", "0.0.0.0")
        .config("spark.driver.host", config.driver_host)
        .config("spark.ui.port", str(config.driver_ui_port))
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.dir", config.event_log_dir)
    )
    if enable_delta:
        endpoint = f"{'https' if config.minio_secure else 'http'}://{config.minio_endpoint}"
        builder = (
            builder
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .config("spark.delta.logStore.s3a.impl", "io.delta.storage.S3SingleDriverLogStore")
            .config("spark.hadoop.fs.s3a.endpoint", endpoint)
            .config("spark.hadoop.fs.s3a.access.key", config.minio_access_key)
            .config("spark.hadoop.fs.s3a.secret.key", config.minio_secret_key)
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", str(config.minio_secure).lower())
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
            .config(
                "spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
            )
            .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        )
    return builder.getOrCreate()
