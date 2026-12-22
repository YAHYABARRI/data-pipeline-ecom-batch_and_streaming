from reconciliation.paths import ReconciliationPaths
from reconciliation.schema_mapping import global_id, normalize_category, normalize_status


def test_global_ids_are_source_aware():
    assert global_id("historical", "1001") == "HIST-1001"
    assert global_id("operational", "1001") == "LIVE-1001"
    assert global_id("historical", "1001") != global_id("operational", "1001")


def test_status_mapping_preserves_unknown_values_for_audit():
    assert normalize_status("Delivered", {"DELIVERED": "DELIVERED"}) == ("DELIVERED", "mapped")
    assert normalize_status("CUSTOM_STATUS", {"DELIVERED": "DELIVERED"}) == ("CUSTOM_STATUS", "unmapped")
    assert normalize_status(None, {"DELIVERED": "DELIVERED"}) == (None, "missing")


def test_category_mapping_preserves_unmapped_values():
    assert normalize_category("electronics") == ("ELECTRONICS", "mapped")
    assert normalize_category("Specialty") == ("Specialty", "unmapped")


def test_reconciliation_paths_are_separate_from_source_tables():
    paths = ReconciliationPaths("s3a://delivery-lake")

    assert paths.fact("fact_orders") == "s3a://delivery-lake/silver/unified/fact_orders"
    assert paths.fact("fact_order_items") == "s3a://delivery-lake/silver/unified/fact_order_items"
    assert paths.gold("daily_metrics") == "s3a://delivery-lake/gold/unified/daily_metrics"
    assert paths.report("recon-1") == "s3a://delivery-lake/reports/reconciliation/recon-1"
