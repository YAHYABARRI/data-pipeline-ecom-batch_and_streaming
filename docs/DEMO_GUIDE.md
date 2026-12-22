# Ten-Minute Demonstration

1. **Problem (30s):** Explain historical delivery reporting plus operational events without replacing the batch pipeline.
2. **Architecture (60s):** Show the Mermaid architecture and separate batch, CDC/streaming, reconciliation and serving.
3. **Start (45s):** `docker compose up -d postgres minio kafka kafka-connect spark-master spark-worker backend frontend`; run `cdc-prepare`, `cdc-register`, then start Spark, Airflow and Grafana.
4. **Batch (45s):** `docker compose run --rm etl`; show `delivery-lake` Bronze/Silver/Gold in `http://localhost:9001`.
5. **Order (60s):** Open `http://localhost:3000` or `http://localhost:8000/docs`; create an order.
6. **PostgreSQL (30s):** `docker compose exec postgres psql -U ecommerce_app -d ecommerce -c "select order_id,status from orders order by created_at desc limit 3;"`.
7. **CDC (45s):** Inspect `ecommerce.public.orders` in `http://localhost:8090`; explain WAL, not manual API publishing.
8. **Spark (60s):** Show `http://localhost:4040`/`4041` and operational Bronze/Silver/Gold paths.
9. **Simulator/reconcile (60s):** `docker compose --profile simulation run --rm simulator`; trigger reconciliation in Airflow or the reconciliation profile; explain `HIST-`/`LIVE-` IDs.
10. **Grafana/quality (60s):** Open `http://localhost:3001`, show KPI/health dashboards, then show tests and CI with their limitations.

Fallback: run `uv run pytest -q`, Ruff, compile, Compose config and frontend test/build; use source/docs diagrams and state that live services are unverified. Simulator traffic is simulated business activity even though it is real API/CDC activity.

