from __future__ import annotations

import io
import random
from urllib.error import HTTPError

import pytest

from simulator.config import SimulatorConfig
from simulator.generate_traffic import (
    ApiError,
    can_request_return,
    is_retryable_http_status,
    next_delivery_status,
    request_json,
    return_is_eligible,
    select_products,
    simulation_should_continue,
)


def test_select_products_uses_available_stock_and_unique_products() -> None:
    products = [
        {"product_id": "available-1", "stock_quantity": 2, "is_active": True},
        {"product_id": "unavailable", "stock_quantity": 0, "is_active": True},
        {"product_id": "inactive", "stock_quantity": 4, "is_active": False},
    ]
    selected = select_products(products, random.Random(42), max_items=3, max_quantity=2)

    assert len(selected) == 1
    assert selected[0]["product_id"] == "available-1"
    assert 1 <= selected[0]["quantity"] <= 2


@pytest.mark.parametrize(
    ("current", "expected"),
    [
        ("PENDING", "ASSIGNED"),
        ("ASSIGNED", "SHIPPED"),
        ("SHIPPED", "OUT_FOR_DELIVERY"),
        ("OUT_FOR_DELIVERY", "DELIVERED"),
        ("FAILED", "ASSIGNED"),
        ("DELIVERED", None),
    ],
)
def test_delivery_progression_matches_backend_contract(current: str, expected: str | None) -> None:
    assert next_delivery_status(current) == expected


def test_return_is_only_eligible_after_delivery() -> None:
    assert return_is_eligible({"status": "DELIVERED", "delivery": {"status": "DELIVERED"}})
    assert not return_is_eligible({"status": "SHIPPED", "delivery": {"status": "SHIPPED"}})


def test_duplicate_return_state_is_not_submitted_again() -> None:
    assert can_request_return({"return_decided": False, "return_id": None})
    assert not can_request_return({"return_decided": True, "return_id": None})
    assert not can_request_return({"return_decided": False, "return_id": "return-1"})


def test_api_error_handling_is_bounded_and_readable(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SIMULATOR_CUSTOMER_EMAIL", "customer03@example.test")
    monkeypatch.setenv("SIMULATOR_CUSTOMER_PASSWORD", "password")
    monkeypatch.setenv("SIMULATOR_ADMIN_EMAIL", "customer01@example.test")
    monkeypatch.setenv("SIMULATOR_ADMIN_PASSWORD", "password")
    monkeypatch.setenv("SIMULATOR_RETRY_COUNT", "0")
    config = SimulatorConfig.from_env()

    def fail_request(*args: object, **kwargs: object) -> object:
        raise HTTPError("http://test", 400, "bad request", {}, io.BytesIO(b'{"detail":"bad input"}'))

    monkeypatch.setattr("simulator.generate_traffic.urlopen", fail_request)
    with pytest.raises(ApiError, match="bad input"):
        request_json(config, "GET", "/health")
    assert is_retryable_http_status(503)
    assert not is_retryable_http_status(400)


def test_graceful_shutdown_condition_stops_finite_and_explicit_runs() -> None:
    assert simulation_should_continue(False, False, 5, 10)
    assert not simulation_should_continue(True, True, 5, 10)
    assert not simulation_should_continue(False, False, 11, 10)
    assert simulation_should_continue(False, True, 11, 10)


def test_config_rejects_invalid_probability(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SIMULATOR_CUSTOMER_EMAIL", "customer03@example.test")
    monkeypatch.setenv("SIMULATOR_CUSTOMER_PASSWORD", "password")
    monkeypatch.setenv("SIMULATOR_ADMIN_EMAIL", "customer01@example.test")
    monkeypatch.setenv("SIMULATOR_ADMIN_PASSWORD", "password")
    monkeypatch.setenv("RETURN_RATE", "1.5")

    with pytest.raises(ValueError, match="RETURN_RATE"):
        SimulatorConfig.from_env()


def test_config_can_be_loaded_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    for key in ("RETURN_RATE", "SIMULATION_CONTINUOUS"):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("SIMULATOR_CUSTOMER_EMAIL", "customer03@example.test")
    monkeypatch.setenv("SIMULATOR_CUSTOMER_PASSWORD", "password")
    monkeypatch.setenv("SIMULATOR_ADMIN_EMAIL", "customer01@example.test")
    monkeypatch.setenv("SIMULATOR_ADMIN_PASSWORD", "password")
    monkeypatch.setenv("RANDOM_SEED", "42")

    config = SimulatorConfig.from_env()

    assert config.traffic_mode == "constant"
    assert config.random_seed == 42
    assert config.orders_per_minute == 5.0
