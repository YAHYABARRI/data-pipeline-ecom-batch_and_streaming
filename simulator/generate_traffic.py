from __future__ import annotations

import json
import logging
import os
import random
import signal
import tempfile
import time
import uuid
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from simulator.config import SimulatorConfig


LOGGER = logging.getLogger("traffic-simulator")

DELIVERY_NEXT_STATUS = {
    "PENDING": "ASSIGNED",
    "ASSIGNED": "SHIPPED",
    "SHIPPED": "OUT_FOR_DELIVERY",
    "OUT_FOR_DELIVERY": "DELIVERED",
    "FAILED": "ASSIGNED",
}
RETURN_NEXT_STATUS = {"REQUESTED": "APPROVED", "APPROVED": "COMPLETED"}
RETURN_REASONS = (
    "Damaged product",
    "Incorrect product",
    "Product not as expected",
    "Customer changed their mind",
)


class ApiError(RuntimeError):
    def __init__(self, status_code: int | None, message: str) -> None:
        super().__init__(message)
        self.status_code = status_code


def is_retryable_http_status(status_code: int) -> bool:
    return status_code in {408, 429} or status_code >= 500


def can_request_return(order_state: dict[str, Any]) -> bool:
    return not order_state.get("return_decided") and not order_state.get("return_id")


def simulation_should_continue(stop_requested: bool, continuous: bool, now: float, end_at: float) -> bool:
    return not stop_requested and (continuous or now < end_at)


def _response_message(raw: bytes) -> str:
    try:
        payload = json.loads(raw.decode("utf-8"))
        if isinstance(payload, dict):
            error = payload.get("error")
            if isinstance(error, dict) and error.get("message"):
                return str(error["message"])
            if payload.get("detail"):
                return str(payload["detail"])
    except (UnicodeDecodeError, json.JSONDecodeError):
        pass
    return raw.decode("utf-8", errors="replace")[:500] or "API request failed"


def request_json(
    config: SimulatorConfig,
    method: str,
    path: str,
    *,
    token: str | None = None,
    payload: dict[str, Any] | None = None,
    idempotency_key: str | None = None,
    stats: dict[str, int] | None = None,
) -> dict[str, Any]:
    body = None if payload is None else json.dumps(payload).encode("utf-8")
    headers = {"Accept": "application/json"}
    if body is not None:
        headers["Content-Type"] = "application/json"
    if token:
        headers["Authorization"] = f"Bearer {token}"
    if idempotency_key:
        headers["Idempotency-Key"] = idempotency_key

    url = f"{config.api_base_url}/{path.lstrip('/')}"
    for attempt in range(config.retry_count + 1):
        try:
            request = Request(url, data=body, headers=headers, method=method.upper())
            with urlopen(request, timeout=config.request_timeout_seconds) as response:
                raw = response.read()
            result = json.loads(raw.decode("utf-8")) if raw else {}
            if stats is not None:
                stats["successful_api_requests"] += 1
            return result
        except HTTPError as error:
            raw = error.read()
            retryable = is_retryable_http_status(error.code)
            if retryable and attempt < config.retry_count:
                time.sleep(config.retry_backoff_seconds * (attempt + 1))
                continue
            if stats is not None:
                stats["failed_api_requests"] += 1
            raise ApiError(error.code, _response_message(raw)) from error
        except (URLError, TimeoutError, OSError) as error:
            if attempt < config.retry_count:
                time.sleep(config.retry_backoff_seconds * (attempt + 1))
                continue
            if stats is not None:
                stats["failed_api_requests"] += 1
            raise ApiError(None, str(error)) from error

    raise ApiError(None, "API retry loop ended unexpectedly")


def login(config: SimulatorConfig, email: str, password: str) -> dict[str, Any]:
    return request_json(config, "POST", "/auth/login", payload={"email": email, "password": password})


def authenticated_request(
    config: SimulatorConfig,
    role: str,
    tokens: dict[str, str],
    method: str,
    path: str,
    *,
    payload: dict[str, Any] | None = None,
    idempotency_key: str | None = None,
    stats: dict[str, int] | None = None,
) -> dict[str, Any]:
    token = tokens[role]
    try:
        return request_json(
            config,
            method,
            path,
            token=token,
            payload=payload,
            idempotency_key=idempotency_key,
            stats=stats,
        )
    except ApiError as error:
        if error.status_code != 401:
            raise
        email = config.customer_email if role == "customer" else config.admin_email
        password = config.customer_password if role == "customer" else config.admin_password
        tokens[role] = login(config, email, password)["access_token"]
        return request_json(
            config,
            method,
            path,
            token=tokens[role],
            payload=payload,
            idempotency_key=idempotency_key,
            stats=stats,
        )


def select_products(
    products: list[dict[str, Any]], rng: random.Random, *, max_items: int = 3, max_quantity: int = 2
) -> list[dict[str, Any]]:
    available = [
        product for product in products if product.get("is_active", True) and int(product.get("stock_quantity", 0)) > 0
    ]
    if not available:
        return []
    selected = rng.sample(available, k=min(rng.randint(1, max_items), len(available)))
    return [
        {
            "product_id": product["product_id"],
            "quantity": rng.randint(1, min(max_quantity, int(product["stock_quantity"]))),
        }
        for product in selected
    ]


def next_delivery_status(current_status: str) -> str | None:
    return DELIVERY_NEXT_STATUS.get(current_status)


def return_is_eligible(order: dict[str, Any]) -> bool:
    delivery = order.get("delivery") or {}
    return order.get("status") == "DELIVERED" and delivery.get("status") == "DELIVERED"


def _empty_state(customer_email: str) -> dict[str, Any]:
    return {"version": 1, "customer_email": customer_email, "orders": []}


def load_state(path: str, customer_email: str) -> dict[str, Any]:
    state_path = Path(path)
    if not state_path.exists():
        return _empty_state(customer_email)
    try:
        state = json.loads(state_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        LOGGER.warning("Could not read simulator state (%s); starting with an empty state", error)
        return _empty_state(customer_email)
    if state.get("customer_email") != customer_email or not isinstance(state.get("orders"), list):
        LOGGER.warning("Simulator state belongs to another account; starting with an empty state")
        return _empty_state(customer_email)
    return state


def save_state(path: str, state: dict[str, Any]) -> None:
    state_path = Path(path)
    state_path.parent.mkdir(parents=True, exist_ok=True)
    temporary_path: str | None = None
    try:
        with tempfile.NamedTemporaryFile("w", encoding="utf-8", dir=state_path.parent, delete=False) as temporary:
            json.dump(state, temporary, indent=2)
            temporary.write("\n")
            temporary_path = temporary.name
        os.replace(temporary_path, state_path)
    finally:
        if temporary_path and os.path.exists(temporary_path):
            os.unlink(temporary_path)


def _log_api_error(action: str, error: ApiError) -> None:
    LOGGER.warning("[%s] failed%s: %s", action, f" ({error.status_code})" if error.status_code else "", error)


def create_order(
    config: SimulatorConfig,
    tokens: dict[str, str],
    rng: random.Random,
    state: dict[str, Any],
    stats: dict[str, int],
) -> None:
    try:
        catalog = request_json(config, "GET", "/products?page=1&page_size=100", stats=stats)
        items = select_products(
            catalog.get("items", []),
            rng,
            max_items=config.max_products_per_order,
            max_quantity=config.max_quantity_per_product,
        )
        if not items:
            LOGGER.warning("[ORDER] no available products; skipping this cycle")
            return
        idempotency_key = f"sim-{uuid.uuid4()}"
        order = authenticated_request(
            config,
            "customer",
            tokens,
            "POST",
            "/orders",
            payload={"items": items, "currency": "USD"},
            idempotency_key=idempotency_key,
            stats=stats,
        )
        delivery = order.get("delivery") or {}
        state["orders"].append(
            {
                "order_id": order["order_id"],
                "order_reference": order.get("order_reference", order["order_id"]),
                "delivery_id": delivery.get("delivery_id"),
                "created_at": order.get("order_date"),
                "late": rng.random() < config.late_delivery_rate,
                "late_logged": False,
                "failed_attempts": 0,
                "return_decided": False,
                "return_id": None,
                "return_status": None,
                "next_progress_at": time.time() + config.cycle_seconds,
            }
        )
        stats["orders_created"] += 1
        LOGGER.info("[ORDER] Created order %s", order.get("order_reference", order["order_id"]))
    except ApiError as error:
        _log_api_error("ORDER", error)


def _update_delivery(
    config: SimulatorConfig,
    tokens: dict[str, str],
    order_state: dict[str, Any],
    new_status: str,
    stats: dict[str, int],
) -> None:
    response = authenticated_request(
        config,
        "admin",
        tokens,
        "PATCH",
        f"/deliveries/{order_state['delivery_id']}/status",
        payload={"status": new_status},
        stats=stats,
    )
    delivery = response
    LOGGER.info("[DELIVERY] %s moved to %s", order_state["order_reference"], delivery.get("status", new_status))
    if new_status == "DELIVERED":
        stats["completed_deliveries"] += 1


def progress_orders(
    config: SimulatorConfig,
    tokens: dict[str, str],
    rng: random.Random,
    state: dict[str, Any],
    stats: dict[str, int],
) -> None:
    for order_state in state["orders"]:
        if not order_state.get("delivery_id"):
            continue
        if time.time() < float(order_state.get("next_progress_at", 0)):
            continue
        try:
            order = authenticated_request(
                config,
                "customer",
                tokens,
                "GET",
                f"/orders/{order_state['order_id']}",
                stats=stats,
            )
            current = (order.get("delivery") or {}).get("status")
            order_state["next_progress_at"] = time.time() + config.cycle_seconds
            if current in {"DELIVERED", "RETURNED", "CANCELLED"}:
                continue
            if current == "OUT_FOR_DELIVERY" and order_state.get("late") and not order_state.get("late_logged"):
                order_state["late_logged"] = True
                LOGGER.info("[DELAY] %s exceeded its expected delivery time", order_state["order_reference"])
                continue
            if current == "OUT_FOR_DELIVERY" and rng.random() < config.failed_attempt_rate:
                authenticated_request(
                    config,
                    "admin",
                    tokens,
                    "POST",
                    f"/deliveries/{order_state['delivery_id']}/attempts",
                    payload={"failed": True},
                    stats=stats,
                )
                order_state["failed_attempts"] = int(order_state.get("failed_attempts", 0)) + 1
                stats["failed_delivery_attempts"] += 1
                LOGGER.info("[DELIVERY] %s recorded a failed delivery attempt", order_state["order_reference"])
                continue
            if current in {"PENDING", "ASSIGNED"} and rng.random() < config.cancellation_rate:
                _update_delivery(config, tokens, order_state, "CANCELLED", stats)
                continue
            next_status = next_delivery_status(current or "")
            if next_status:
                _update_delivery(config, tokens, order_state, next_status, stats)
            order_state["next_progress_at"] = time.time() + config.cycle_seconds
        except ApiError as error:
            _log_api_error("DELIVERY", error)


def progress_returns(
    config: SimulatorConfig,
    tokens: dict[str, str],
    rng: random.Random,
    state: dict[str, Any],
    stats: dict[str, int],
) -> None:
    for order_state in state["orders"]:
        try:
            if can_request_return(order_state):
                order = authenticated_request(
                    config,
                    "customer",
                    tokens,
                    "GET",
                    f"/orders/{order_state['order_id']}",
                    stats=stats,
                )
                if not return_is_eligible(order):
                    continue
                order_state["return_decided"] = True
                if rng.random() >= config.return_rate:
                    continue
                created = authenticated_request(
                    config,
                    "customer",
                    tokens,
                    "POST",
                    f"/orders/{order_state['order_id']}/return",
                    payload={"return_reason": rng.choice(RETURN_REASONS)},
                    stats=stats,
                )
                order_state["return_id"] = created["return_id"]
                order_state["return_status"] = created.get("return_status", "REQUESTED")
                stats["return_requests"] += 1
                LOGGER.info("[RETURN] Return requested for %s", order_state["order_reference"])
                continue

            current = order_state.get("return_status")
            next_status = RETURN_NEXT_STATUS.get(current)
            if not order_state.get("return_id") or not next_status:
                continue
            updated = authenticated_request(
                config,
                "admin",
                tokens,
                "PATCH",
                f"/returns/{order_state['return_id']}/status",
                payload={"return_status": next_status},
                stats=stats,
            )
            order_state["return_status"] = updated.get("return_status", next_status)
            LOGGER.info("[RETURN] %s moved to %s", order_state["order_reference"], order_state["return_status"])
        except ApiError as error:
            _log_api_error("RETURN", error)


def _new_stats() -> dict[str, int]:
    return {
        "orders_created": 0,
        "successful_api_requests": 0,
        "failed_api_requests": 0,
        "completed_deliveries": 0,
        "late_deliveries": 0,
        "failed_delivery_attempts": 0,
        "return_requests": 0,
    }


def _next_order_delay(config: SimulatorConfig, rng: random.Random) -> float:
    if config.orders_per_minute <= 0:
        return float("inf")
    average = 60.0 / config.orders_per_minute
    if config.traffic_mode == "constant":
        return average
    activity = rng.choice((0.4, 0.6, 1.0, 1.5, 2.0))
    return max(0.5, average / activity * rng.uniform(0.7, 1.3))


def _print_summary(stats: dict[str, int], started_at: float) -> None:
    duration = time.monotonic() - started_at
    LOGGER.info("Simulation summary")
    for label, key in (
        ("Orders created", "orders_created"),
        ("Successful API requests", "successful_api_requests"),
        ("Failed API requests", "failed_api_requests"),
        ("Completed deliveries", "completed_deliveries"),
        ("Late deliveries", "late_deliveries"),
        ("Failed delivery attempts", "failed_delivery_attempts"),
        ("Return requests", "return_requests"),
    ):
        LOGGER.info("  %s: %s", label, stats[key])
    LOGGER.info("  Total execution duration: %.1f seconds", duration)


def run_simulation(config: SimulatorConfig) -> dict[str, int]:
    rng = random.Random(config.random_seed)
    state = load_state(config.state_path, config.customer_email)
    stats = _new_stats()
    tokens: dict[str, str] = {}
    customer = login(config, config.customer_email, config.customer_password)
    admin = login(config, config.admin_email, config.admin_password)
    if customer.get("user", {}).get("role") != "CUSTOMER":
        raise ValueError("SIMULATOR_CUSTOMER_EMAIL must belong to a CUSTOMER account")
    if admin.get("user", {}).get("role") != "ADMIN":
        raise ValueError("SIMULATOR_ADMIN_EMAIL must belong to an ADMIN account")
    tokens["customer"] = customer["access_token"]
    tokens["admin"] = admin["access_token"]

    stop = False

    def request_stop(_: int, __: Any) -> None:
        nonlocal stop
        stop = True
        LOGGER.info("Shutdown requested; finishing the current cycle")

    signal.signal(signal.SIGINT, request_stop)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, request_stop)

    started_at = time.monotonic()
    end_at = started_at + config.simulation_duration_minutes * 60
    next_order_at = started_at
    try:
        while simulation_should_continue(stop, config.continuous, time.monotonic(), end_at):
            now = time.monotonic()
            if now >= next_order_at:
                create_order(config, tokens, rng, state, stats)
                next_order_at = now + _next_order_delay(config, rng)
            progress_orders(config, tokens, rng, state, stats)
            progress_returns(config, tokens, rng, state, stats)
            stats["late_deliveries"] = sum(1 for item in state["orders"] if item.get("late_logged"))
            save_state(config.state_path, state)
            if stop:
                break
            sleep_for = min(config.cycle_seconds, max(0.2, next_order_at - time.monotonic()))
            if not config.continuous:
                sleep_for = min(sleep_for, max(0.2, end_at - time.monotonic()))
            time.sleep(sleep_for)
    finally:
        save_state(config.state_path, state)
        _print_summary(stats, started_at)
    return stats


def main() -> None:
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO").upper(), format="%(asctime)s %(levelname)s %(message)s")
    try:
        run_simulation(SimulatorConfig.from_env())
    except (ApiError, ValueError) as error:
        LOGGER.error("Simulator stopped: %s", error)
        raise SystemExit(1) from error


if __name__ == "__main__":
    main()
