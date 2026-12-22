from __future__ import annotations

from dataclasses import dataclass


FACT_NAMES = (
    "fact_orders",
    "fact_order_items",
    "fact_deliveries",
    "fact_delivery_events",
    "fact_returns",
)


@dataclass(frozen=True)
class ReconciliationPaths:
    root: str = "s3a://delivery-lake"

    def path(self, *parts: str) -> str:
        return "/".join([self.root.rstrip("/"), *(part.strip("/") for part in parts)])

    def fact(self, name: str) -> str:
        if name not in FACT_NAMES:
            raise ValueError(f"Unknown unified fact: {name}")
        return self.path("silver", "unified", name)

    @property
    def sync_ledger(self) -> str:
        return self.path("silver", "unified", "_metadata", "operational_sync_ledger")

    @property
    def sync_state(self) -> str:
        return self.path("silver", "unified", "_metadata", "operational_sync_state")

    @property
    def status_mappings(self) -> str:
        return self.path("silver", "unified", "_metadata", "status_mappings")

    @property
    def category_mappings(self) -> str:
        return self.path("silver", "unified", "_metadata", "category_mappings")

    def gold(self, name: str) -> str:
        return self.path("gold", "unified", name)

    def report(self, execution_id: str) -> str:
        return self.path("reports", "reconciliation", execution_id)
