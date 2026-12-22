# Traffic simulator

This small program creates development traffic through the existing FastAPI
application. It never writes directly to PostgreSQL and never publishes to
Kafka. PostgreSQL changes are therefore captured by the existing Debezium and
Spark pipeline.

Run locally after the backend has been migrated and seeded:

```powershell
$env:SIMULATOR_CUSTOMER_EMAIL = "customer03@example.test"
$env:SIMULATOR_CUSTOMER_PASSWORD = "DemoPassword!2026"
$env:SIMULATOR_ADMIN_EMAIL = "customer01@example.test"
$env:SIMULATOR_ADMIN_PASSWORD = "DemoPassword!2026"
$env:SIMULATION_DURATION_MINUTES = "5"
uv run python -m simulator.generate_traffic
```

Useful settings include `API_BASE_URL`, `ORDERS_PER_MINUTE`,
`LATE_DELIVERY_RATE`, `FAILED_ATTEMPT_RATE`, `RETURN_RATE`, `TRAFFIC_MODE`,
`SIMULATION_CONTINUOUS`, `RANDOM_SEED`, and `SIMULATOR_STATE_PATH`.

The JSON state file contains only simulator-created order IDs and return IDs.
It prevents a restart from recreating the same order or submitting the same
return twice.
