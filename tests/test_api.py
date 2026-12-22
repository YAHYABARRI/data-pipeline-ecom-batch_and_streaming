from __future__ import annotations

import os
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient

from backend.app.main import app


pytestmark = pytest.mark.integration


def _require_isolated_database() -> None:
    if not os.getenv("TEST_DATABASE_URL"):
        pytest.skip("Set TEST_DATABASE_URL to an isolated migrated PostgreSQL database")
    if not os.getenv("JWT_SECRET_KEY"):
        pytest.skip("Set JWT_SECRET_KEY before running API integration tests")


def _login(client: TestClient, email: str, password: str) -> str:
    response = client.post("/auth/login", json={"email": email, "password": password})
    assert response.status_code == 200, response.text
    return response.json()["access_token"]


@pytest.fixture()
def client() -> TestClient:
    _require_isolated_database()
    with TestClient(app) as value:
        yield value


def test_registration_authentication_and_customer_role(client: TestClient) -> None:
    email = f"api-{uuid4().hex}@example.test"
    response = client.post(
        "/auth/register",
        json={
            "name": "API Test Customer",
            "email": email,
            "password": "StrongPassword!2026",
            "city": "Casablanca",
        },
    )
    assert response.status_code == 201
    assert "password_hash" not in response.text
    token = _login(client, email, "StrongPassword!2026")
    me = client.get("/auth/me", headers={"Authorization": f"Bearer {token}"})
    assert me.status_code == 200
    assert me.json()["role"] == "CUSTOMER"


def test_products_are_publicly_readable(client: TestClient) -> None:
    products = client.get("/products?page=1&page_size=5")
    assert products.status_code == 200
    assert products.json()["items"]


def test_order_creation_idempotency_stock_and_ownership(client: TestClient) -> None:
    customer_token = _login(client, "customer03@example.test", "DemoPassword!2026")
    headers = {"Authorization": f"Bearer {customer_token}"}
    product = client.get("/products?page=1&page_size=1").json()["items"][0]
    key = f"api-order-{uuid4().hex}"
    response = client.post(
        "/orders",
        headers={**headers, "Idempotency-Key": key},
        json={"items": [{"product_id": product["product_id"], "quantity": 1}]},
    )
    assert response.status_code == 201, response.text
    order = response.json()
    duplicate = client.post(
        "/orders",
        headers={**headers, "Idempotency-Key": key},
        json={"items": [{"product_id": product["product_id"], "quantity": 1}]},
    )
    assert duplicate.status_code == 200
    assert duplicate.json()["order_id"] == order["order_id"]

    other_email = f"owner-{uuid4().hex}@example.test"
    client.post(
        "/auth/register",
        json={"name": "Other Owner", "email": other_email, "password": "StrongPassword!2026"},
    )
    other_token = _login(client, other_email, "StrongPassword!2026")
    forbidden = client.get(
        f"/orders/{order['order_id']}",
        headers={"Authorization": f"Bearer {other_token}"},
    )
    assert forbidden.status_code == 403


def test_invalid_product_and_insufficient_stock_are_rejected(client: TestClient) -> None:
    token = _login(client, "customer04@example.test", "DemoPassword!2026")
    headers = {"Authorization": f"Bearer {token}"}
    invalid = client.post(
        "/orders",
        headers=headers,
        json={"items": [{"product_id": str(uuid4()), "quantity": 1}]},
    )
    assert invalid.status_code == 404

    product = client.get("/products?page=1&page_size=1").json()["items"][0]
    insufficient = client.post(
        "/orders",
        headers=headers,
        json={
            "items": [
                {"product_id": product["product_id"], "quantity": product["stock_quantity"] + 1}
            ]
        },
    )
    assert insufficient.status_code == 409


def test_delivery_events_lifecycle_and_return(client: TestClient) -> None:
    customer_token = _login(client, "customer05@example.test", "DemoPassword!2026")
    admin_token = _login(client, "customer01@example.test", "DemoPassword!2026")
    customer_headers = {"Authorization": f"Bearer {customer_token}"}
    admin_headers = {"Authorization": f"Bearer {admin_token}"}
    product = client.get("/products?page=1&page_size=1").json()["items"][0]
    order = client.post(
        "/orders",
        headers={**customer_headers, "Idempotency-Key": f"lifecycle-{uuid4().hex}"},
        json={"items": [{"product_id": product["product_id"], "quantity": 1}]},
    ).json()
    delivery_id = order["delivery"]["delivery_id"]

    for next_status in ("ASSIGNED", "SHIPPED", "OUT_FOR_DELIVERY", "DELIVERED"):
        response = client.patch(
            f"/deliveries/{delivery_id}/status",
            headers=admin_headers,
            json={"status": next_status},
        )
        assert response.status_code == 200, response.text

    invalid_transition = client.patch(
        f"/deliveries/{delivery_id}/status",
        headers=admin_headers,
        json={"status": "SHIPPED"},
    )
    assert invalid_transition.status_code == 409

    tracking = client.get(
        f"/orders/{order['order_id']}/tracking", headers=customer_headers
    )
    assert tracking.status_code == 200
    assert len(tracking.json()["events"]) == 5

    requested = client.post(
        f"/orders/{order['order_id']}/return",
        headers=customer_headers,
        json={"return_reason": "Product no longer needed"},
    )
    assert requested.status_code == 201
    return_id = requested.json()["return_id"]
    assert client.patch(
        f"/returns/{return_id}/status",
        headers=admin_headers,
        json={"return_status": "APPROVED"},
    ).status_code == 200
    completed = client.patch(
        f"/returns/{return_id}/status",
        headers=admin_headers,
        json={"return_status": "COMPLETED"},
    )
    assert completed.status_code == 200
    assert completed.json()["inventory_restocked_at"] is not None
