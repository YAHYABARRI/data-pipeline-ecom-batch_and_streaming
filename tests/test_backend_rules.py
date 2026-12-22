from __future__ import annotations

from fastapi.testclient import TestClient

from backend.app.main import app
from backend.app.services.delivery_service import VALID_DELIVERY_TRANSITIONS
from backend.app.services.return_service import VALID_RETURN_TRANSITIONS


def test_liveness_health_endpoint() -> None:
    response = TestClient(app).get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_delivery_transition_rules_cover_terminal_states() -> None:
    assert "ASSIGNED" in VALID_DELIVERY_TRANSITIONS["PENDING"]
    assert "DELIVERED" in VALID_DELIVERY_TRANSITIONS["OUT_FOR_DELIVERY"]
    assert VALID_DELIVERY_TRANSITIONS["CANCELLED"] == set()
    assert "COMPLETED" in VALID_RETURN_TRANSITIONS["APPROVED"]
    assert VALID_RETURN_TRANSITIONS["COMPLETED"] == set()


def test_openapi_contains_required_routes() -> None:
    paths = TestClient(app).get("/openapi.json").json()["paths"]
    for path in (
        "/auth/register",
        "/auth/login",
        "/products",
        "/orders",
        "/deliveries/{delivery_id}/status",
        "/orders/{order_id}/tracking",
        "/orders/{order_id}/return",
        "/health/ready",
    ):
        assert path in paths
