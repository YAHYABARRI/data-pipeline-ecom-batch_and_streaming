from __future__ import annotations

import argparse
import json
import os
import re
import socket
import sys
import time
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

import psycopg


ROOT = Path(__file__).resolve().parents[2]
DEFAULT_TEMPLATE = ROOT / "infrastructure" / "connect" / "debezium-postgres.json"
PLACEHOLDER = re.compile(r"\$\{([A-Z0-9_]+)\}")


class RegistrationError(RuntimeError):
    """Raised when the connector cannot be registered or verified."""


def _required_env(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise RegistrationError(f"Required environment variable {name} is missing")
    return value


def load_template(path: Path) -> dict[str, Any]:
    raw = path.read_text(encoding="utf-8")

    def replace(match: re.Match[str]) -> str:
        name = match.group(1)
        return _required_env(name)

    expanded = PLACEHOLDER.sub(replace, raw)
    try:
        document = json.loads(expanded)
    except json.JSONDecodeError as error:
        raise RegistrationError(f"Invalid connector template {path}: {error}") from error
    if not document.get("name") or not isinstance(document.get("config"), dict):
        raise RegistrationError("Connector template must contain name and config")
    return document


def _http_json(method: str, url: str, body: dict[str, Any] | None = None) -> Any:
    data = json.dumps(body).encode("utf-8") if body is not None else None
    request = Request(
        url,
        data=data,
        method=method,
        headers={"Content-Type": "application/json", "Accept": "application/json"},
    )
    try:
        with urlopen(request, timeout=10) as response:
            payload = response.read()
            return json.loads(payload) if payload else None
    except HTTPError as error:
        detail = error.read().decode("utf-8", errors="replace")
        if error.code == 404:
            return None
        raise RegistrationError(f"Kafka Connect {method} {url} failed ({error.code}): {detail}") from error
    except URLError as error:
        raise RegistrationError(f"Kafka Connect is unreachable at {url}: {error.reason}") from error


def wait_for_tcp(address: str, timeout: int, label: str) -> None:
    host, separator, port_text = address.rpartition(":")
    if not separator or not host or not port_text.isdigit():
        raise RegistrationError(f"Invalid {label} address: {address}")
    deadline = time.monotonic() + timeout
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            with socket.create_connection((host, int(port_text)), timeout=3):
                return
        except OSError as error:
            last_error = error
            time.sleep(2)
    raise RegistrationError(f"Timed out waiting for {label} at {address}: {last_error}")


def wait_for_postgres(timeout: int) -> None:
    host = os.getenv("POSTGRES_HOST", "postgres")
    port = os.getenv("POSTGRES_PORT", "5432")
    database = _required_env("POSTGRES_DB")
    user = _required_env("POSTGRES_REPLICATION_USER")
    password = _required_env("POSTGRES_REPLICATION_PASSWORD")
    dsn = f"host={host} port={port} dbname={database} user={user} password={password} connect_timeout=3"
    deadline = time.monotonic() + timeout
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            with psycopg.connect(dsn) as connection, connection.cursor() as cursor:
                cursor.execute("SHOW wal_level")
                if cursor.fetchone()[0] != "logical":
                    raise RegistrationError("PostgreSQL wal_level must be logical")
                cursor.execute(
                    "SELECT 1 FROM pg_publication WHERE pubname = 'ecommerce_cdc'"
                )
                if cursor.fetchone() is None:
                    raise RegistrationError("PostgreSQL publication ecommerce_cdc does not exist; run configure_cdc first")
            return
        except RegistrationError:
            raise
        except Exception as error:  # pragma: no cover - environment-dependent
            last_error = error
            time.sleep(2)
    raise RegistrationError(f"Timed out waiting for PostgreSQL CDC readiness: {last_error}")


def wait_for_connect(base_url: str, timeout: int) -> None:
    deadline = time.monotonic() + timeout
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            _http_json("GET", f"{base_url.rstrip('/')}/connector-plugins")
            return
        except RegistrationError as error:
            last_error = error
            time.sleep(2)
    raise RegistrationError(f"Timed out waiting for Kafka Connect at {base_url}: {last_error}")


def register_connector(base_url: str, document: dict[str, Any]) -> dict[str, Any]:
    name = str(document["name"])
    config = dict(document["config"])
    connector_url = f"{base_url.rstrip('/')}/connectors/{name}"
    existing = _http_json("GET", f"{connector_url}/config")
    if existing is None:
        _http_json("POST", f"{base_url.rstrip('/')}/connectors", document)
        action = "created"
    else:
        _http_json("PUT", f"{connector_url}/config", config)
        action = "updated"

    status: dict[str, Any] | None = None
    deadline = time.monotonic() + int(os.getenv("CDC_CONNECTOR_STATUS_TIMEOUT", "60"))
    while time.monotonic() < deadline:
        status = _http_json("GET", f"{connector_url}/status")
        connector_state = status.get("connector", {}).get("state") if status else None
        task_states = [task.get("state") for task in (status or {}).get("tasks", [])]
        if connector_state == "FAILED" or "FAILED" in task_states:
            raise RegistrationError(
                f"Connector {name} failed: "
                f"{json.dumps(status, default=str, separators=(',', ':'))}"
            )
        if connector_state == "RUNNING" and task_states and all(state == "RUNNING" for state in task_states):
            print(f"Debezium connector {name} {action}; connector=RUNNING tasks={len(task_states)}")
            return status or {}
        time.sleep(2)
    raise RegistrationError(
        f"Connector {name} did not become RUNNING: "
        f"{json.dumps(status, default=str, separators=(',', ':'))}"
    )


def main() -> int:
    parser = argparse.ArgumentParser(description="Idempotently register the Debezium PostgreSQL connector")
    parser.add_argument("--template", type=Path, default=DEFAULT_TEMPLATE)
    parser.add_argument("--connect-url", default=os.getenv("KAFKA_CONNECT_URL", "http://kafka-connect:8083"))
    parser.add_argument("--timeout", type=int, default=int(os.getenv("CDC_READY_TIMEOUT", "120")))
    args = parser.parse_args()
    try:
        _required_env("POSTGRES_DB")
        _required_env("POSTGRES_REPLICATION_USER")
        _required_env("POSTGRES_REPLICATION_PASSWORD")
        kafka_address = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092").split(",")[0]
        wait_for_postgres(args.timeout)
        wait_for_tcp(kafka_address, args.timeout, "Kafka broker")
        wait_for_connect(args.connect_url, args.timeout)
        register_connector(args.connect_url, load_template(args.template))
        return 0
    except RegistrationError as error:
        print(f"CDC connector registration failed: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
