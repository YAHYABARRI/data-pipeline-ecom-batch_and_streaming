from __future__ import annotations

from typing import Any


SOURCE_PREFIXES = {"historical": "HIST", "operational": "LIVE"}

# Explicit mappings are intentionally conservative. Unknown values are kept in
# their trimmed/upper-cased form and marked as unmapped by callers.
ORDER_STATUS_MAP = {
    "CREATED": "CREATED",
    "PROCESSING": "PROCESSING",
    "SHIPPED": "SHIPPED",
    "OUT_FOR_DELIVERY": "OUT_FOR_DELIVERY",
    "DELIVERED": "DELIVERED",
    "CANCELLED": "CANCELLED",
}
DELIVERY_STATUS_MAP = {
    "PENDING": "PENDING",
    "ASSIGNED": "ASSIGNED",
    "SHIPPED": "SHIPPED",
    "OUT_FOR_DELIVERY": "OUT_FOR_DELIVERY",
    "DELIVERED": "DELIVERED",
    "FAILED": "FAILED",
    "RETURNED": "RETURNED",
    "CANCELLED": "CANCELLED",
}
RETURN_STATUS_MAP = {
    "REQUESTED": "REQUESTED",
    "APPROVED": "APPROVED",
    "COMPLETED": "COMPLETED",
    "REJECTED": "REJECTED",
    "RECEIVED": "RECEIVED",
    "REFUNDED": "REFUNDED",
    "CANCELLED": "CANCELLED",
}
CATEGORY_MAP = {
    "beauty": "BEAUTY",
    "books": "BOOKS",
    "electronics": "ELECTRONICS",
    "home": "HOME",
    "sports": "SPORTS",
}


def global_id(source_system: str, source_id: Any, entity: str | None = None) -> str | None:
    if source_id is None or str(source_id).strip() == "":
        return None
    prefix = SOURCE_PREFIXES.get(source_system, source_system.upper())
    suffix = str(source_id).strip()
    return f"{prefix}-{suffix}"


def normalize_status(value: Any, mapping: dict[str, str]) -> tuple[str | None, str]:
    if value is None or str(value).strip() == "":
        return None, "missing"
    original = str(value).strip()
    normalized = mapping.get(original.upper())
    if normalized is None:
        return original.upper(), "unmapped"
    return normalized, "mapped"


def normalize_category(value: Any) -> tuple[str | None, str]:
    if value is None or str(value).strip() == "":
        return None, "missing"
    original = str(value).strip()
    normalized = CATEGORY_MAP.get(original.lower())
    if normalized is None:
        return original, "unmapped"
    return normalized, "mapped"
