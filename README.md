# E-commerce Delivery Lakehouse Platform

An educational local data engineering platform that preserves a Kaggle historical delivery pipeline and adds an application-driven CDC/streaming path.

## Tester la boutique sur son PC

1. Démarre Docker Desktop en mode conteneurs Linux.
2. [Télécharge le ZIP du projet](https://github.com/YAHYABARRI/data-pipeline-ecom-batch_and_streaming/archive/refs/heads/main.zip), décompresse-le et ouvre un terminal dans le dossier contenant `compose.demo.yaml`.
3. Lance cette commande. Le premier démarrage télécharge les images et construit l'application.

```sh
docker compose -f compose.demo.yaml up -d --build --wait
```

Une fois les trois services prêts, ouvre [Créer un compte](http://localhost:3030/register). Utilise un nom fictif, une adresse comme `testeur@example.com` et un mot de passe réservé à cette démo (8 caractères minimum). Ajoute un article au panier, sélectionne **Demo checkout**, puis **Create demo order**. Tu dois voir la fiche de ta commande. Aucun paiement réel n'est effectué.

Cette démo lance React, FastAPI et PostgreSQL avec 50 produits de test. Elle ne nécessite ni fichier `.env`, ni CSV Kaggle, ni installation locale de Python ou Node. Chaque PC conserve ses propres commandes. Pour le streaming, Airflow et Grafana, suis la [procédure complète](#start-locally).

Pour arrêter la démo en conservant les données, exécute `docker compose -f compose.demo.yaml down`. Relance la commande de démarrage pour reprendre et reconnecte-toi. Si le démarrage échoue, consulte `docker compose -f compose.demo.yaml logs --tail 50` et vérifie que le port 3030 est libre.

## Architecture

```mermaid
flowchart LR
  CSV[Kaggle CSV] --> D[Python + DuckDB] --> M[(MinIO Bronze/Silver/Gold)]
  R[React] --> F[FastAPI] --> P[(PostgreSQL)]
  P --> W[WAL] --> B[Debezium] --> K[(Kafka)] --> S[Spark Structured Streaming] --> M2[(MinIO Delta)]
  M --> X[Reconciliation]
  M2 --> X --> A[analytics sync] --> P2[(PostgreSQL analytics)] --> G[Grafana]
  AF[Airflow] -. schedules finite jobs .-> D
  AF -. submits .-> X
```

## Stack

Python 3.11+/Docker Python 3.12, DuckDB, PostgreSQL 16, FastAPI, React/Vite/TypeScript, Debezium 3.8, Kafka 4.1 KRaft, Spark 4.3/Java 17, MinIO-compatible Silo, Parquet, Delta Lake, Airflow, Grafana, Pytest, Ruff and GitHub Actions.

## Features

- Kaggle CSV -> DuckDB validation -> MinIO Bronze/Silver/Gold Parquet.
- React/FastAPI transactional orders, deliveries and returns in PostgreSQL.
- PostgreSQL WAL -> Debezium -> Kafka CDC; the application never manually publishes CDC.
- Spark parsing, validation, event identity, watermark deduplication and Delta writes.
- Source-aware historical/operational reconciliation and PostgreSQL analytics serving.
- Grafana [E-commerce Delivery Analytics dashboard and alerts](docs/GRAFANA_DASHBOARD.md) with Airflow batch, reconciliation and monitoring DAGs.
- [Delivery delay prediction](docs/DELIVERY_DELAY.md) from Silver creation events, with manual training and scoring after reconciliation.

## Start locally

Prerequisites: Docker Desktop, `uv`, Node/npm, and a local Kaggle dataset or Kaggle credentials. Copy `.env.example` to `.env`, set a development `JWT_SECRET_KEY`, and review credentials.

```powershell
uv sync --dev
docker compose config --quiet
docker compose up -d postgres minio kafka kafka-connect
docker compose run --rm cdc-prepare
docker compose run --rm backend uv run alembic upgrade head
docker compose run --rm backend uv run python -m scripts.seed_database
docker compose run --rm cdc-register
docker compose up -d backend frontend spark-master spark-worker lakehouse-prepare spark-lakehouse airflow grafana
```

URLs: frontend `http://localhost:3000`, API docs `http://localhost:8000/docs`, MinIO `http://localhost:9001`, Kafka UI `http://localhost:8090`, Airflow `http://localhost:8082`, Grafana `http://localhost:3001`, Spark master `http://localhost:8088` and lakehouse driver `http://localhost:4041`.

## Run pipelines

```powershell
docker compose run --rm etl
docker compose --profile simulation run --rm simulator
docker compose --profile reconciliation run --rm reconciliation
```

The simulator creates genuine API/PostgreSQL/CDC activity but simulated business behavior. Reconciliation uses `HIST-`/`LIVE-` IDs and an event sync ledger.

## Testing and CI

```powershell
uv run pytest -q
uv run ruff check .
uv run python -m compileall -q analytics simulator etl dags reconciliation streaming backend db infrastructure
Push-Location frontend; npm ci; npm run test -- --run; npm run build; Pop-Location
```

`.github/workflows/ci.yml` runs static checks, tests, Compose validation and the frontend build. The manual integration workflow requires CI secrets and Docker.

## Documentation and limitations

Start with [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md), then [`docs/CODE_GUIDE.md`](docs/CODE_GUIDE.md) and [`docs/DEMO_GUIDE.md`](docs/DEMO_GUIDE.md).

This is a local single-node platform with replication factor one, development credentials and no production HA/security/backup policy. Full live CDC-to-Grafana validation requires a running Docker daemon. No production-scale or end-to-end exactly-once guarantee is claimed.

# data-pipeline-ecom-batch_and_streaming
