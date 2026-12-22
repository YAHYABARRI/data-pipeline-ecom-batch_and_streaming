# E-commerce Delivery Lakehouse Platform

An educational local data engineering platform that preserves a Kaggle historical delivery pipeline and adds an application-driven CDC/streaming path.

## Tester le projet complet sur Windows

Démarre Docker Desktop en mode conteneurs Linux, avec une connexion Internet. [Télécharge le ZIP](https://github.com/YAHYABARRI/data-pipeline-ecom-batch_and_streaming/archive/refs/heads/main.zip) et décompresse-le. Ouvre PowerShell dans le dossier contenant `compose.yaml` et `start-full.ps1`. La première construction télécharge notamment Spark, Java et les dépendances Python. Prévois suffisamment de mémoire pour exécuter plusieurs JVM en parallèle.

```powershell
powershell -NoProfile -File .\start-full.ps1 -Simulate
```

Le script construit les images, applique les migrations, charge le catalogue, configure Debezium et exécute le batch Kaggle vers MinIO. Il lance aussi Spark Structured Streaming, Airflow et Grafana, puis entraîne le modèle de retard sur Silver. L'option `-Simulate` démarre le simulateur de commandes pour 30 minutes. Sans cette option, crée les commandes toi-même. Chaque relance du script réexécute le batch et l'entraînement.

**Configuration locale.** Le fichier `.env` est public et inclus dans le dépôt. Réserve ces identifiants aux tests sur ton PC. Conserve les valeurs personnelles dans `.env.local`, ignoré par Git. Le script charge ce fichier en priorité s'il existe. Pour les commandes manuelles avec ces valeurs, utilise `docker compose --env-file .env --env-file .env.local` à la place de `docker compose`.

| Étape | Vérification |
| --- | --- |
| [Boutique](http://localhost:3000/register) | Crée un compte avec une adresse fictive en `@example.com`, ajoute un produit au panier et clique sur **Create demo order**. |
| [Kafka UI](http://localhost:8090) | Cherche les événements dans `ecommerce.public.orders`. |
| [MinIO](http://localhost:9001) | Utilise `minioadmin` pour les deux champs. Explore les couches du bucket `delivery-lake`. |
| [Airflow](http://localhost:8082) | Utilise `admin` et le mot de passe généré localement. Vérifie `monitoring_pipeline` et `reconciliation_pipeline`. Le DAG `delivery_pipeline` reste manuel pour rejouer le batch. |
| [Grafana](http://localhost:3001/d/ecommerce-delivery-analytics/e-commerce-delivery-analytics) | Sur une installation neuve, utilise `admin` et `grafana-local-demo`. Attends le succès de `sync_analytics` puis de `predict_delivery_delay`. La réconciliation est planifiée toutes les cinq minutes et son exécution peut prendre plus de temps. |

Pour afficher le mot de passe Airflow sur ta machine, exécute cette commande et garde le résultat privé.

```powershell
docker compose exec -T airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated
```

Pour arrêter les services en conservant les volumes, exécute `powershell -NoProfile -File .\start-full.ps1 -Stop`.

Si Kaggle est indisponible, place [le CSV original](https://www.kaggle.com/datasets/datascikhan/e-commerce-delivery-and-shipping-data-2026) dans `datasets/raw/E-commerce_Delivery_Shipping_Data_2026.csv` puis relance le script. Pour diagnostiquer Spark, vérifie `docker compose ps -a` et `docker compose logs --tail 80 spark-lakehouse`. Le premier démarrage dépend aussi des téléchargements Maven.

## Option légère pour la boutique seule

1. Démarre Docker Desktop en mode conteneurs Linux.
2. [Télécharge le ZIP du projet](https://github.com/YAHYABARRI/data-pipeline-ecom-batch_and_streaming/archive/refs/heads/main.zip), décompresse-le et ouvre un terminal dans le dossier contenant `compose.demo.yaml`.
3. Lance cette commande. Le premier démarrage télécharge les images et construit l'application.

```sh
docker compose -f compose.demo.yaml up -d --build --wait
```

Une fois les trois services prêts, ouvre [Créer un compte](http://localhost:3030/register). Utilise un nom fictif, une adresse comme `testeur@example.com` et un mot de passe réservé à cette démo (8 caractères minimum). Ajoute un article au panier, sélectionne **Demo checkout**, puis **Create demo order**. Tu dois voir la fiche de ta commande. Aucun paiement réel n'est effectué.

Cette démo lance React, FastAPI et PostgreSQL avec 50 produits de test. Elle ne nécessite ni fichier `.env`, ni CSV Kaggle, ni installation locale de Python ou Node. Chaque PC conserve ses propres commandes. Pour le streaming, Airflow et Grafana, suis la [procédure complète](#tester-le-projet-complet-sur-windows).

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

URLs: frontend `http://localhost:3000`, API docs `http://localhost:8000/docs`, MinIO `http://localhost:9001`, Kafka UI `http://localhost:8090`, Airflow `http://localhost:8082`, Grafana `http://localhost:3001`, Spark master `http://localhost:8088` and lakehouse driver `http://localhost:4041`.

## Run pipelines

```powershell
docker compose run --rm etl
docker compose --profile simulation run --rm simulator
docker compose exec -T airflow airflow dags trigger reconciliation_pipeline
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
