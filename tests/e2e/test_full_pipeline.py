from __future__ import annotations

import json
import os
import time
from uuid import uuid4

import pytest


pytestmark = pytest.mark.e2e

if os.getenv("E2E_TESTS_ENABLED") != "1":
    pytest.skip("set E2E_TESTS_ENABLED=1 to run the full platform journey", allow_module_level=True)

httpx = pytest.importorskip("httpx")
confluent_kafka = pytest.importorskip("confluent_kafka")
minio = pytest.importorskip("minio")


def _login(client: httpx.Client, email: str, password: str) -> str:
    response = client.post("/auth/login", json={"email": email, "password": password})
    response.raise_for_status()
    return response.json()["access_token"]


def _wait_for_object(client, bucket: str, prefix: str, needle: str, timeout: float = 120.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        for item in client.list_objects(bucket, prefix=prefix, recursive=True):
            response = client.get_object(bucket, item.object_name)
            try:
                if needle in response.read().decode("utf-8", errors="ignore"):
                    return True
            finally:
                response.close()
                response.release_conn()
        time.sleep(2)
    return False


def test_streaming_order_reaches_cdc_and_lakehouse() -> None:
    api_url = os.getenv("E2E_API_URL", "http://localhost:8000")
    customer_email = os.environ["E2E_CUSTOMER_EMAIL"]
    customer_password = os.environ["E2E_CUSTOMER_PASSWORD"]
    kafka_bootstrap = os.getenv("E2E_KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    minio_endpoint = os.getenv("E2E_MINIO_ENDPOINT", "localhost:9000")
    minio_user = os.environ["E2E_MINIO_ACCESS_KEY"]
    minio_password = os.environ["E2E_MINIO_SECRET_KEY"]
    bucket = os.getenv("E2E_MINIO_BUCKET", "delivery-lake")

    with httpx.Client(base_url=api_url, timeout=15) as client:
        token = _login(client, customer_email, customer_password)
        headers = {"Authorization": f"Bearer {token}"}
        products = client.get("/products?page=1&page_size=100").json()["items"]
        product = next(item for item in products if item["is_active"] and item["stock_quantity"] > 0)
        response = client.post(
            "/orders",
            headers={**headers, "Idempotency-Key": f"e2e-{uuid4()}"},
            json={"items": [{"product_id": product["product_id"], "quantity": 1}]},
        )
        response.raise_for_status()
        order = response.json()
        order_id = order["order_id"]
        assert client.get(f"/orders/{order_id}", headers=headers).json()["order_id"] == order_id

    consumer = confluent_kafka.Consumer(
        {
            "bootstrap.servers": kafka_bootstrap,
            "group.id": f"e2e-{uuid4()}",
            "auto.offset.reset": "latest",
        }
    )
    consumer.subscribe(["ecommerce.public.orders"])
    found_cdc = False
    deadline = time.monotonic() + float(os.getenv("E2E_CDC_TIMEOUT_SECONDS", "90"))
    try:
        while time.monotonic() < deadline:
            message = consumer.poll(2)
            if message is not None and not message.error() and order_id.encode() in (message.value() or b""):
                envelope = json.loads(message.value().decode("utf-8"))
                assert envelope["payload"]["op"] in {"c", "r"}
                found_cdc = True
                break
    finally:
        consumer.close()
    assert found_cdc, f"No CDC event found for order {order_id}"

    object_client = minio.Minio(minio_endpoint, access_key=minio_user, secret_key=minio_password, secure=False)
    assert _wait_for_object(object_client, bucket, "bronze/streaming/cdc_events/", order_id)
    assert _wait_for_object(object_client, bucket, "silver/streaming/orders/events/", order_id)
