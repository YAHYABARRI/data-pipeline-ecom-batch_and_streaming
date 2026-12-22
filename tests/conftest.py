from __future__ import annotations

import pytest


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    """Give the existing flat test layout useful unit/integration markers."""
    for item in items:
        if item.get_closest_marker("integration") or item.get_closest_marker("e2e"):
            continue
        item.add_marker(pytest.mark.unit)
