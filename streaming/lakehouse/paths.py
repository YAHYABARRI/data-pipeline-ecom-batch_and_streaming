from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class LakehousePaths:
    """Stable object paths; historical batch paths are deliberately absent."""

    root: str = "s3a://delivery-lake"

    def path(self, *parts: str) -> str:
        return "/".join([self.root.rstrip("/"), *(part.strip("/") for part in parts)])

    @property
    def bronze_cdc_events(self) -> str:
        return self.path("bronze", "streaming", "cdc_events")

    @property
    def rejected_events(self) -> str:
        return self.path("silver", "streaming", "rejected_events")

    def silver_events(self, source_table: str) -> str:
        return self.path("silver", "streaming", source_table, "events")

    def silver_current_state(self, source_table: str) -> str:
        return self.path("silver", "streaming", source_table, "current_state")

    def gold(self, metric_name: str) -> str:
        return self.path("gold", "streaming", metric_name)

    def checkpoint(self, query_name: str) -> str:
        return self.path("checkpoints", "phase7", query_name)
