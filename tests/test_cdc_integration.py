from __future__ import annotations

import json
import os
import time
from collections.abc import Callable
from typing import Any
from uuid import uuid4
from urllib.request import Request, urlopen

import httpx
import pytest
from confluent_kafka import Consumer
from confluent_kafka.admin import AdminClient


pytestmark = pytest.mark.integration
TOPICS = {
    "ecommerce.public.orders",
    "ecommerce.public.order_items",
    "ecommerce.public.products",
    "ecommerce.public.deliveries",
    "ecommerce.public.delivery_events",
    "ecommerce.public.carriers",
    "ecommerce.public.returns",
}
CONNECTOR_NAME = "ecommerce-postgres-cdc"


def _require_live_stack() -> None:
    if os.getenv("CDC_TESTS_ENABLED") != "1":
        pytest.skip("Set CDC_TESTS_ENABLED=1 to run tests against the live Kafka/PostgreSQL stack")


def _connect_json(method: str, path: str, body: dict[str, Any] | None = None) -> Any:
    base = os.getenv("KAFKA_CONNECT_URL", "http://localhost:8083").rstrip("/")
    request = Request(
        f"{base}{path}",
        data=json.dumps(body).encode() if body is not None else None,
        method=method,
        headers={"Content-Type": "application/json"},
    )
    with urlopen(request, timeout=10) as response:
        return json.loads(response.read()) if response.readable() else None


def _wait_for_event(consumer: Consumer, predicate: Callable[[dict[str, Any]], bool], timeout: int = 60) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        message = consumer.poll(1.0)
        if message is None:
            continue
        if message.error():
            continue
        if message.value() is None:
            continue
        decoded = json.loads(message.value().decode())
        payload = decoded.get("payload", decoded)
        if predicate(payload):
            return payload
    raise AssertionError("Timed out waiting for the expected CDC event")


def _consumer() -> Consumer:
    consumer = Consumer({
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        "group.id": f"cdc-integration-{uuid4().hex}",
        "auto.offset.reset": "latest",
        "enable.auto.commit": False,
    })
    consumer.subscribe(sorted(TOPICS))
    deadline = time.monotonic() + 30
    while not consumer.assignment() and time.monotonic() < deadline:
        consumer.poll(0.5)
    if not consumer.assignment():
        consumer.close()
        raise AssertionError("Kafka consumer did not receive a partition assignment")
    return consumer


def _login(client: httpx.Client, email: str, password: str) -> str:
    response = client.post("/auth/login", json={"email": email, "password": password})
    response.raise_for_status()
    return response.json()["access_token"]


def test_connector_health_and_cdc_topics() -> None:
    _require_live_stack()
    admin = AdminClient({"bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")})
    topics = set(admin.list_topics(timeout=15).topics)
    assert TOPICS.issubset(topics)
    status = _connect_json("GET", f"/connectors/{CONNECTOR_NAME}/status")
    assert status["connector"]["state"] == "RUNNING"
    assert all(task["state"] == "RUNNING" for task in status["tasks"])


def test_real_application_transactions_are_captured() -> None:
    _require_live_stack()
    backend_url = os.getenv("BACKEND_URL", "http://localhost:8000")
    customer_email = os.environ["CDC_TEST_CUSTOMER_EMAIL"]
    customer_password = os.environ["CDC_TEST_CUSTOMER_PASSWORD"]
    admin_email = os.environ["CDC_TEST_ADMIN_EMAIL"]
    admin_password = os.environ["CDC_TEST_ADMIN_PASSWORD"]

    consumer = _consumer()
    seen: list[dict[str, Any]] = []
    try:
        with httpx.Client(base_url=backend_url, timeout=15) as client:
            customer_token = _login(client, customer_email, customer_password)
            customer_headers = {"Authorization": f"Bearer {customer_token}"}
            products = client.get("/products", headers=customer_headers, params={"page": 1, "page_size": 1})
            products.raise_for_status()
            product = products.json()["items"][0]
            order_response = client.post(
                "/orders",
                headers={**customer_headers, "Idempotency-Key": f"cdc-test-{uuid4().hex}"},
                json={"items": [{"product_id": product["product_id"], "quantity": 1}], "currency": "USD"},
            )
            order_response.raise_for_status()
            order = order_response.json()
            order_id = order["order_id"]
            product_id = product["product_id"]

            seen.append(_wait_for_event(consumer, lambda event: event.get("op") == "c" and event.get("after", {}).get("order_id") == order_id))
            seen.append(_wait_for_event(consumer, lambda event: event.get("op") == "c" and event.get("after", {}).get("order_id") == order_id and event.get("after", {}).get("product_id") == product_id))
            seen.append(_wait_for_event(consumer, lambda event: event.get("op") == "u" and event.get("after", {}).get("product_id") == product_id))

            admin_token = _login(client, admin_email, admin_password)
            admin_headers = {"Authorization": f"Bearer {admin_token}"}
            deliveries = client.get("/deliveries", headers=admin_headers)
            deliveries.raise_for_status()
            delivery = next(item for item in deliveries.json() if item["order_id"] == order_id)
            delivery_id = delivery["delivery_id"]
            for status in ("ASSIGNED", "SHIPPED", "OUT_FOR_DELIVERY", "DELIVERED"):
                response = client.patch(f"/deliveries/{delivery_id}/status", headers=admin_headers, json={"status": status})
                response.raise_for_status()
                seen.append(_wait_for_event(consumer, lambda event, delivery_id=delivery_id, status=status: event.get("op") == "u" and event.get("after", {}).get("delivery_id") == delivery_id and event.get("after", {}).get("status") == status))
                seen.append(_wait_for_event(consumer, lambda event, order_id=order_id, status=status: event.get("op") == "c" and event.get("after", {}).get("order_id") == order_id and event.get("after", {}).get("new_status") == status))

            return_response = client.post(f"/orders/{order_id}/return", headers=customer_headers, json={"return_reason": "CDC integration test"})
            return_response.raise_for_status()
            seen.append(_wait_for_event(consumer, lambda event: event.get("op") == "c" and event.get("after", {}).get("order_id") == order_id and event.get("after", {}).get("return_reason") == "CDC integration test"))
    finally:
        consumer.close()

    serialized = json.dumps(seen)
    for sensitive in ("password_hash", "email", "phone", "address"):
        assert sensitive not in serialized


def test_connector_pause_resume_recovers_from_stored_offsets() -> None:
    _require_live_stack()
    _connect_json("PUT", f"/connectors/{CONNECTOR_NAME}/pause")
    try:
        status = _connect_json("GET", f"/connectors/{CONNECTOR_NAME}/status")
        assert status["connector"]["state"] in {"PAUSED", "PAUSING", "RUNNING"}
    finally:
        _connect_json("PUT", f"/connectors/{CONNECTOR_NAME}/resume")
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        status = _connect_json("GET", f"/connectors/{CONNECTOR_NAME}/status")
        if status["connector"]["state"] == "RUNNING":
            return
        time.sleep(2)
    raise AssertionError("Connector did not resume from its persisted Kafka Connect offsets")
