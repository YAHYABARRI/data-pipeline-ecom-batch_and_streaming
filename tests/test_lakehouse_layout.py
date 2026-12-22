from pathlib import Path

from streaming.config import StreamingConfig
from streaming.lakehouse.paths import LakehousePaths


def test_phase7_paths_keep_batch_and_streaming_domains_separate():
    paths = LakehousePaths("s3a://delivery-lake")

    assert paths.bronze_cdc_events == "s3a://delivery-lake/bronze/streaming/cdc_events"
    assert paths.silver_events("orders") == "s3a://delivery-lake/silver/streaming/orders/events"
    assert paths.silver_current_state("orders") == "s3a://delivery-lake/silver/streaming/orders/current_state"
    assert paths.gold("order_metrics") == "s3a://delivery-lake/gold/streaming/order_metrics"
    assert paths.checkpoint("raw-to-lakehouse") == "s3a://delivery-lake/checkpoints/phase7/raw-to-lakehouse"


def test_delta_dependencies_are_pinned_for_the_spark_image():
    config = StreamingConfig()
    compose = (Path(__file__).parents[1] / "compose.yaml").read_text(encoding="utf-8")

    assert "io.delta:delta-spark_4.3_2.13:4.5.0" in compose
    assert "org.apache.hadoop:hadoop-aws:3.5.0" in compose
    assert config.lakehouse_checkpoint_root.endswith("/checkpoints/phase7")
