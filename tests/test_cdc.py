from __future__ import annotations

import json
from pathlib import Path

TEMPLATE = Path(__file__).parents[1] / "infrastructure" / "connect" / "debezium-postgres.json"


def payload(value: dict) -> dict:
    """Return the Debezium payload used by the JSON converter contract test."""
    nested = value.get("payload")
    return nested if isinstance(nested, dict) else value


def test_debezium_template_captures_only_approved_tables_and_fields() -> None:
    document = json.loads(TEMPLATE.read_text(encoding="utf-8"))
    config = document["config"]
    tables = set(config["table.include.list"].split(","))
    assert tables == {
        "public.orders",
        "public.order_items",
        "public.products",
        "public.deliveries",
        "public.delivery_events",
        "public.carriers",
        "public.returns",
    }
    assert all("customers" not in table for table in tables)
    assert "public.carriers.contact_email" in config["column.exclude.list"]
    assert "public.carriers.contact_phone" in config["column.exclude.list"]
    assert config["message.key.columns"] == "public.delivery_events:order_id"
    assert config["value.converter.schemas.enable"] == "true"


def test_json_converter_payload_keeps_debezium_envelope() -> None:
    envelope = {"schema": {"type": "struct"}, "payload": {"op": "c", "before": None, "after": {"order_id": "o-1"}}}
    assert payload(envelope) == envelope["payload"]
    assert payload({"op": "d", "before": {"order_id": "o-1"}})["op"] == "d"
