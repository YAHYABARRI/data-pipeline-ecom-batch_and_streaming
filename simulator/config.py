from __future__ import annotations

import os
from dataclasses import dataclass


def _env_int(name: str, default: int, *, minimum: int | None = None) -> int:
    value = int(os.getenv(name, str(default)))
    if minimum is not None and value < minimum:
        raise ValueError(f"{name} must be at least {minimum}")
    return value


def _env_float(name: str, default: float, *, minimum: float | None = None) -> float:
    value = float(os.getenv(name, str(default)))
    if minimum is not None and value < minimum:
        raise ValueError(f"{name} must be at least {minimum}")
    return value


def _probability(name: str, default: float) -> float:
    value = _env_float(name, default, minimum=0.0)
    if value > 1.0:
        raise ValueError(f"{name} must be between 0 and 1")
    return value


def _env_bool(name: str, default: bool = False) -> bool:
    value = os.getenv(name, str(default)).strip().lower()
    if value not in {"true", "false", "1", "0", "yes", "no"}:
        raise ValueError(f"{name} must be true or false")
    return value in {"true", "1", "yes"}


@dataclass(frozen=True)
class SimulatorConfig:
    api_base_url: str
    customer_email: str
    customer_password: str
    admin_email: str
    admin_password: str
    orders_per_minute: float
    late_delivery_rate: float
    failed_attempt_rate: float
    return_rate: float
    cancellation_rate: float
    simulation_duration_minutes: int
    continuous: bool
    random_seed: int | None
    traffic_mode: str
    cycle_seconds: float
    request_timeout_seconds: float
    retry_count: int
    retry_backoff_seconds: float
    state_path: str
    max_products_per_order: int
    max_quantity_per_product: int

    @classmethod
    def from_env(cls) -> "SimulatorConfig":
        mode = os.getenv("TRAFFIC_MODE", "constant").strip().lower()
        if mode not in {"constant", "variable"}:
            raise ValueError("TRAFFIC_MODE must be constant or variable")

        seed_value = os.getenv("RANDOM_SEED", "42").strip()
        random_seed = None if seed_value.lower() in {"", "none", "null"} else int(seed_value)
        config = cls(
            api_base_url=os.getenv("API_BASE_URL", "http://localhost:8000").rstrip("/"),
            customer_email=os.getenv("SIMULATOR_CUSTOMER_EMAIL", "").strip(),
            customer_password=os.getenv("SIMULATOR_CUSTOMER_PASSWORD", ""),
            admin_email=os.getenv("SIMULATOR_ADMIN_EMAIL", "").strip(),
            admin_password=os.getenv("SIMULATOR_ADMIN_PASSWORD", ""),
            orders_per_minute=_env_float("ORDERS_PER_MINUTE", 5.0, minimum=0.0),
            late_delivery_rate=_probability("LATE_DELIVERY_RATE", 0.15),
            failed_attempt_rate=_probability("FAILED_ATTEMPT_RATE", 0.05),
            return_rate=_probability("RETURN_RATE", 0.08),
            cancellation_rate=_probability("CANCELLATION_RATE", 0.02),
            simulation_duration_minutes=_env_int("SIMULATION_DURATION_MINUTES", 30, minimum=0),
            continuous=_env_bool("SIMULATION_CONTINUOUS", False),
            random_seed=random_seed,
            traffic_mode=mode,
            cycle_seconds=_env_float("SIMULATION_CYCLE_SECONDS", 5.0, minimum=0.2),
            request_timeout_seconds=_env_float("SIMULATOR_REQUEST_TIMEOUT_SECONDS", 10.0, minimum=1.0),
            retry_count=_env_int("SIMULATOR_RETRY_COUNT", 3, minimum=0),
            retry_backoff_seconds=_env_float("SIMULATOR_RETRY_BACKOFF_SECONDS", 0.5, minimum=0.0),
            state_path=os.getenv("SIMULATOR_STATE_PATH", "simulator/state.json"),
            max_products_per_order=_env_int("MAX_PRODUCTS_PER_ORDER", 3, minimum=1),
            max_quantity_per_product=_env_int("MAX_QUANTITY_PER_PRODUCT", 2, minimum=1),
        )
        if not config.customer_email or not config.customer_password:
            raise ValueError("SIMULATOR_CUSTOMER_EMAIL and SIMULATOR_CUSTOMER_PASSWORD are required")
        if not config.admin_email or not config.admin_password:
            raise ValueError("SIMULATOR_ADMIN_EMAIL and SIMULATOR_ADMIN_PASSWORD are required")
        if not config.continuous and config.simulation_duration_minutes == 0:
            raise ValueError("Set SIMULATION_CONTINUOUS=true when SIMULATION_DURATION_MINUTES is 0")
        return config
