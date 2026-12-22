# Actual Architecture

## Scope

This is the Phase 12 architecture description of the implementation currently in the repository. The code and `compose.yaml` are authoritative. The platform has two source domains: historical delivery data from the Kaggle CSV, processed by Python and DuckDB; and operational application data written to PostgreSQL, captured by Debezium, transported by Kafka, and processed by Spark. The domains remain separate until reconciliation creates source-aware unified facts.

## System view

```mermaid
flowchart LR
  CSV[Kaggle CSV] --> ETL[Python ETL / DuckDB]
  ETL --> HBR[(MinIO historical Bronze)]
  ETL --> HSI[(MinIO historical Silver Parquet)]
  ETL --> HGO[(MinIO historical Gold Parquet)]
  UI[React frontend] --> API[FastAPI]
  SIM[Python traffic simulator] --> API
  API --> PG[(PostgreSQL operational DB)]
  PG -->|WAL / pgoutput| DBZ[Debezium PostgreSQL connector]
  DBZ --> KC[Kafka Connect]
  KC --> K[(Kafka topics)]
  K --> SP[Spark Structured Streaming]
  SP --> OBR[(MinIO operational Bronze Delta)]
  SP --> OSI[(MinIO operational Silver Delta)]
  SP --> OGO[(MinIO operational Gold Delta)]
  HSI --> REC[Finite Spark reconciliation]
  OSI --> REC
  REC --> UNI[(MinIO unified Silver / Gold Delta)]
  UNI --> SYNC[analytics/sync_gold.py]
  OGO --> SYNC
  SYNC --> ADB[(PostgreSQL analytics schema)]
  ADB --> G[Grafana dashboards and alerts]
  AF[Airflow] -. orchestrates finite jobs .-> ETL
  AF -. submits .-> REC
  AF -. monitors .-> G
```

## Data, orchestration and monitoring flows

```mermaid
flowchart TB
  subgraph Data[Data paths]
    H[CSV] --> B[Batch Bronze] --> S[Batch Silver] --> GD[Batch Gold]
    T[Application transaction] --> P[PostgreSQL] --> C[Debezium CDC] --> K[Kafka]
    K --> SB[Spark parse / validate / deduplicate] --> OB[Operational Bronze]
    SB --> OS[Operational Silver event history and current state] --> OG[Operational Gold windows]
    S --> R[Reconciliation]
    OS --> R --> U[Unified facts and Gold]
  end
  subgraph Orchestration[Finite orchestration]
    A[delivery_pipeline]
    RP[reconciliation_pipeline]
    MP[monitoring_pipeline]
  end
  A -.-> H
  RP -.-> R
  MP -.-> U
  subgraph Observability[Serving]
    U --> AS[analytics/sync_gold.py] --> PG2[analytics PostgreSQL tables] --> G2[Grafana]
    MP --> MR[MinIO monitoring reports]
  end
```

## Component responsibilities

| Component | Why it exists | Inputs | Outputs | If unavailable |
|---|---|---|---|---|
| React/Vite frontend | Customer catalog, checkout, orders and returns UI | REST API | HTTP requests | UI is unavailable; API/simulator still work. |
| FastAPI | Validates requests, applies roles and transactions | HTTP and SQLAlchemy | PostgreSQL writes/reads | No new operational transactions; CDC receives no new changes. |
| PostgreSQL 16 | Transactional source and analytics serving DB | API writes, sync upserts | Tables, WAL, `analytics` schema | API and CDC stop; existing MinIO data remains. |
| Debezium/Kafka Connect | Reads logical changes without application Kafka code | PostgreSQL WAL | Kafka CDC topics | Transactions still commit; events wait in WAL/slot. |
| Kafka 4.1 KRaft | Local event transport | Debezium records | CDC and derived topics | CDC cannot transport. |
| Spark streaming | Parses, validates, deduplicates and aggregates CDC | Kafka | Kafka metrics and Delta tables | Operational files stop advancing; checkpoints preserve restart position. |
| MinIO-compatible Silo | S3 object storage | CSV, Parquet, Delta, JSON | `delivery-lake` objects | Batch, streaming lakehouse and reconciliation fail. |
| DuckDB | SQL-native batch transformations | Kaggle CSV/Parquet | Silver and daily Gold Parquet | Historical pipeline fails; operational path is independent. |
| Airflow | Finite jobs, retries and monitoring | DAG schedules | Tasks and reports | Jobs can be run manually; Spark services are independent. |
| Grafana | SQL dashboards and alerts | `analytics.*` | Panels and alerts | Data remains in PostgreSQL/MinIO. |
| Simulator | Real API-driven demonstration traffic | API and catalog | Orders, deliveries, returns | No simulated demo traffic; frontend still works. |

## Actual service topology

`compose.yaml` defines `minio`, `postgres`, `kafka`, `kafka-connect`, `kafka-ui`, `backend`, optional `simulator`, `frontend`, `cdc-prepare`, `cdc-register`, `spark-master`, `spark-worker`, `lakehouse-prepare`, `spark-lakehouse`, optional `reconciliation`, `etl`, `airflow`, and `grafana`. All share the `lakehouse` bridge network and use service names such as `postgres:5432`, `kafka:29092`, and `minio:9000`.

The single Spark streaming job, `streaming/jobs/lakehouse_pipeline.py`, reads Debezium Kafka topics and uses `foreachBatch` to write Bronze/Silver/Gold Delta tables to S3-compatible storage. Derived KPI windows are calculated from operational Silver history, so no extra Kafka-to-Kafka job is required.

## Technology matrix

| Area | Actual version/configuration |
|---|---|
| Python | `>=3.11` in `pyproject.toml`; Dockerfile uses Python 3.12. |
| FastAPI | `>=0.115,<1`; Uvicorn `<1`. |
| PostgreSQL | `16.6`, `wal_level=logical`. |
| Kafka | Apache Kafka `4.1.2`, single-node KRaft, three default partitions, replication factor one. |
| Debezium | `quay.io/debezium/connect:3.8.0.Final`. |
| Spark | Apache Spark `4.3.0`, Scala 2.13, Java 17. |
| Delta | `delta-spark_4.3_2.13:4.5.0`. |
| DuckDB | `>=1.4.0`. |
| Airflow | `apache/airflow:3.4.0`, with Spark 4.3.0 and Java 17 installed in the image. |
| Grafana | `11.5.2`. |
| Frontend | React `19.1.1`, Vite `6.2.0`, TypeScript `5.8.2`, Vitest `3.0.8`. |

## Architectural decisions and limitations

PostgreSQL is the transactional truth; MinIO is the analytical source. FastAPI never publishes Kafka directly. Raw CDC, validated event history and current state are separate. Historical and live IDs are source-aware (`HIST-` and `LIVE-`). Airflow orchestrates finite work; Spark streaming is a continuous service. Grafana reads a PostgreSQL serving projection.

This is a single-node local deployment with replication factor one and no internal TLS. Host validation did not run the live stack because Docker Desktop was unavailable. Airflow and PySpark are primarily container dependencies. The simulator is genuine application activity but simulated behavior. No production-scale or end-to-end exactly-once guarantee is claimed.

