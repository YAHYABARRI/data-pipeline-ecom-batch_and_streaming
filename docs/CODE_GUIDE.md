# Code Guide

This guide explains the important call chains and boundaries.

## Batch

`main.py` calls `etl.ecommerce_pipeline.run_pipeline(csv_path)`, which calls `run_bronze_layer`, `run_silver_layer` and `run_gold_layer`. `download_dataset(destination)` locates/downloads the CSV; `inspect_source(csv_path)` checks headers; `source_metadata(csv_path)` computes hash and size. `get_minio_client()` reads endpoint/credentials; bucket and upload helpers centralize object access.

`build_silver(csv_path, silver_dir, rejected_path, source_hash)` opens DuckDB, reads values as text, applies typed expressions and validity predicates, writes valid Parquet and rejection rows. `build_daily_gold(silver_dir, output_path)` groups valid Silver by date. Errors include missing columns/files, cast failures and storage errors.

Core signatures are:

```python
build_silver(csv_path: str | Path, silver_dir: str | Path,
             rejects_path: str | Path, source_sha256: str) -> dict[str, Any]
build_daily_gold(silver_dir: str | Path, output_path: str | Path) -> int
run_pipeline(csv_path: str | Path) -> dict[str, Any]
```

## API and database

`create_order_endpoint(data: OrderCreate, response: Response, user: CustomerUser, idempotency_key: str | None, session: Session) -> OrderResponse` calls `order_service.create_order`. That service validates products/stock, creates `Order`, `OrderItem`, `Delivery` and `DeliveryEvent`, and commits. A repeated idempotency key returns the existing order. Serialization produces the response; PostgreSQL/WAL is the persistence boundary.

`db/models.py` is the ORM contract and `alembic/` the migration contract. `get_db() -> Generator[Session, None, None]` supplies and closes request sessions. Other services own authentication, product, delivery, return and statistics rules.

## CDC and Spark

`register_connector(base_url, document)` waits for PostgreSQL/Connect and registers the Debezium JSON. `read_cdc_stream(spark, config)` creates the Kafka DataFrame. `parse_cdc_messages(raw)` applies the CDC schema and extracts envelope fields. `add_validation_columns(events)` creates IDs, reasons and `is_valid`. `normalize_events(events)` chooses before/after image, derives timestamps and canonical fields. `add_event_identity(events)` hashes source identity; `bounded_deduplicate(events, watermark_delay)` applies watermark/dropDuplicates.

`lakehouse_pipeline._write_batch(spark, raw_batch, batch_id, paths, config)` performs Bronze insert-only, rejection, Silver event history, current-state upsert and Gold recomputation. `LakehousePaths` centralizes S3 paths; Delta helpers are the replay-safety boundary. The project has one Spark streaming job; it does not maintain a second Kafka-to-Kafka metrics job.

The principal transformation signatures are `read_cdc_stream(spark: SparkSession, config: StreamingConfig) -> DataFrame`, `parse_cdc_messages(raw: DataFrame) -> DataFrame`, `add_validation_columns(events: DataFrame) -> DataFrame`, `normalize_events(events: DataFrame) -> DataFrame`, `add_event_identity(events: DataFrame) -> DataFrame`, and `bounded_deduplicate(events: DataFrame, watermark_delay: str) -> DataFrame`. They return new DataFrames; they do not mutate the input DataFrame.

## Reconciliation and serving

`reconciliation.pipeline.run(mode, execution_id) -> dict` chooses finite operations. Historical loading, operational sync, Gold aggregation, quality checks and report writing are separate modules. `global_id` preserves source identity. `analytics.sync_gold.synchronize(config) -> dict[str, int]` reads Delta/reports, ensures the analytics schema and upserts PostgreSQL serving rows with primary-key conflict handling. Grafana consumes those rows.

## Orchestration and simulator

Airflow DAGs import reusable functions and submit finite jobs. `request_json` in the simulator has bounded retries; `authenticated_request` refreshes tokens; `create_order`, `progress_orders` and `progress_returns` call the real API. `save_state` uses a temporary file plus `os.replace`.

Read the code in this order: `etl/ecommerce_pipeline.py`, `ecommerce_transform.py`, `db/models.py`, `order_service.py`, connector JSON, CDC parser, the Spark lakehouse job, reconciliation, DAGs and tests.

## Simplified repository map

```text
backend/        FastAPI transaction source
frontend/       customer catalog, checkout, orders and returns UI
etl/            historical extract, DuckDB transform and MinIO load
streaming/      one Kafka-to-Delta Spark job and its transformations
reconciliation/ historical + operational unified facts
simulator/      API-driven order/delivery/return traffic
analytics/      idempotent Gold-to-PostgreSQL sync
dags/           delivery, reconciliation and monitoring DAGs
grafana/        one KPI dashboard and pipeline-health alerts
tests/          unit, integration and opt-in E2E contracts
```

The essential validation commands are `uv run pytest -q`, `uv run ruff check .`, `uv run python -m compileall -q analytics simulator etl dags reconciliation streaming backend db infrastructure`, `docker compose config --quiet`, and the frontend Vitest/build commands. Host tests intentionally skip service-dependent cases when PostgreSQL, PySpark, Airflow or Docker are unavailable.

