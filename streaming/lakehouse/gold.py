from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    avg,
    col,
    concat_ws,
    count,
    current_timestamp,
    expr,
    lit,
    sha2,
    sum as spark_sum,
    when,
    window,
)

from streaming.config import StreamingConfig
from streaming.lakehouse.delta_utils import is_delta_table, merge_metrics
from streaming.lakehouse.paths import LakehousePaths


def _with_key(frame: DataFrame, dimensions: tuple[str, ...]) -> DataFrame:
    key_columns = [col("metric_type"), col("window_start"), col("window_end"), *[col(name) for name in dimensions]]
    return (
        frame
        .withColumn("metric_record_key", sha2(concat_ws("|", *key_columns), 256))
        .withColumn("finalized", col("window_end") <= expr("current_timestamp() - INTERVAL 10 MINUTES"))
        .withColumn("last_recomputed_at", current_timestamp())
    )


def order_metrics(events: DataFrame, duration: str) -> DataFrame:
    orders = events.filter((col("source_table") == "orders") & (col("operation") == "c") & (~col("is_snapshot")))
    order_metrics = (
        orders.groupBy(window("event_time", duration), "devise")
        .agg(
            count("id_commande").alias("new_orders"),
            spark_sum("montant_commande").alias("total_order_value"),
            avg("montant_commande").alias("average_order_value"),
        )
        .select(
            lit("new_orders").alias("metric_type"), col("window.start").alias("window_start"),
            col("window.end").alias("window_end"), "devise", "new_orders", "total_order_value",
            "average_order_value", lit(0).cast("long").alias("ordered_product_quantity"),
        )
        .withColumn("metric_key", lit("orders"))
    )
    items = events.filter((col("source_table") == "order_items") & (col("operation") == "c") & (~col("is_snapshot")))
    item_metrics = (
        items.groupBy(window("event_time", duration))
        .agg(spark_sum("quantite_commande").cast("long").alias("ordered_product_quantity"))
        .select(
            lit("ordered_product_quantity").alias("metric_type"), col("window.start").alias("window_start"),
            col("window.end").alias("window_end"), lit("UNKNOWN").alias("devise"),
            lit(0).cast("long").alias("new_orders"), lit(None).cast("decimal(18,2)").alias("total_order_value"),
            lit(None).cast("decimal(18,2)").alias("average_order_value"), "ordered_product_quantity",
        )
        .withColumn("metric_key", lit("order_items"))
    )
    return _with_key(order_metrics.unionByName(item_metrics), ("devise", "metric_key"))


def minute_order_metrics(events: DataFrame, duration: str) -> DataFrame:
    orders = events.filter((col("source_table") == "orders") & (col("operation") == "c") & (~col("is_snapshot")))
    result = (
        orders.groupBy(window("event_time", duration), "devise")
        .agg(
            count("id_commande").alias("new_orders"),
            spark_sum("montant_commande").alias("total_order_value"),
            avg("montant_commande").alias("average_order_value"),
        )
        .select(
            lit("new_orders_1m").alias("metric_type"), col("window.start").alias("window_start"),
            col("window.end").alias("window_end"), "devise", "new_orders", "total_order_value",
            "average_order_value", lit(0).cast("long").alias("ordered_product_quantity"),
        )
        .withColumn("metric_key", lit("orders"))
    )
    return _with_key(result, ("devise", "metric_key"))


def delivery_metrics(events: DataFrame, duration: str) -> DataFrame:
    deliveries = events.filter(
        (col("source_table") == "deliveries") & (col("operation") == "u")
        & (col("statut_livraison") == "DELIVERED") & (~col("is_snapshot"))
    ).withColumn(
        "delivery_duration_hours",
        (col("date_reelle_livraison").cast("long") - col("date_creation_livraison").cast("long")) / 3600.0,
    ).withColumn("late_completed", when(col("date_reelle_livraison") > col("date_promis_livraison"), 1).otherwise(0))
    completed = (
        deliveries.groupBy(window("event_time", duration), "id_transporteur")
        .agg(
            count("id_livraison").alias("completed_deliveries"),
            avg("delivery_duration_hours").alias("average_completed_delivery_hours"),
            spark_sum("late_completed").alias("late_completed_deliveries"),
        )
        .select(
            lit("completed_deliveries").alias("metric_type"), col("window.start").alias("window_start"),
            col("window.end").alias("window_end"), col("id_transporteur").alias("carrier_id"),
            lit(None).cast("string").alias("ancien_statut_livraison"), lit(None).cast("string").alias("nouveau_statut_livraison"),
            "completed_deliveries", "average_completed_delivery_hours", "late_completed_deliveries",
            lit(0).cast("long").alias("status_transitions"), lit(0).cast("long").alias("failed_delivery_attempts"),
        )
        .withColumn("metric_key", lit("deliveries"))
    )
    transitions = events.filter(
        (col("source_table") == "delivery_events") & (col("operation") == "c") & (~col("is_snapshot"))
    )
    transition_metrics = (
        transitions.groupBy(window("event_time", duration), "ancien_statut_livraison", "nouveau_statut_livraison")
        .agg(
            count("id_evenement").alias("status_transitions"),
            spark_sum(when(col("nouveau_statut_livraison") == "FAILED", 1).otherwise(0)).alias("failed_delivery_attempts"),
        )
        .select(
            lit("delivery_status_transition").alias("metric_type"), col("window.start").alias("window_start"),
            col("window.end").alias("window_end"), lit(None).cast("string").alias("carrier_id"),
            "ancien_statut_livraison", "nouveau_statut_livraison", lit(0).cast("long").alias("completed_deliveries"),
            lit(None).cast("double").alias("average_completed_delivery_hours"),
            lit(0).cast("long").alias("late_completed_deliveries"), "status_transitions", "failed_delivery_attempts",
        )
        .withColumn("metric_key", lit("delivery_events"))
    )
    return _with_key(completed.unionByName(transition_metrics), ("carrier_id", "ancien_statut_livraison", "nouveau_statut_livraison", "metric_key"))


def return_metrics(events: DataFrame, duration: str) -> DataFrame:
    returns = events.filter(
        (col("source_table") == "returns") & col("operation").isin("c", "u") & (~col("is_snapshot"))
    )
    result = (
        returns.groupBy(window("event_time", duration), "statut_retour")
        .agg(count("id_retour").alias("return_events"))
        .select(
            lit("return_status").alias("metric_type"), col("window.start").alias("window_start"),
            col("window.end").alias("window_end"), "statut_retour", "return_events",
        )
        .withColumn("metric_key", lit("returns"))
    )
    return _with_key(result, ("statut_retour", "metric_key"))


def recompute_gold(spark: SparkSession, paths: LakehousePaths, config: StreamingConfig) -> None:
    """Recompute affected Gold windows from deduplicated Silver history.

    This is deliberately simple and replay-safe for the local platform. Phase 9
    can replace the full-history scan with an event ledger and incremental merge.
    """
    def history(table: str) -> DataFrame | None:
        path = paths.silver_events(table)
        return spark.read.format("delta").load(path) if is_delta_table(spark, path) else None

    frames = [history(table) for table in ("orders", "order_items", "deliveries", "delivery_events", "returns")]
    available = [frame for frame in frames if frame is not None]
    if not available:
        return
    events = available[0]
    for frame in available[1:]:
        events = events.unionByName(frame, allowMissingColumns=True)
    order_frame = order_metrics(events, config.window_duration).unionByName(
        minute_order_metrics(events, config.minute_window_duration)
    )
    delivery_frame = delivery_metrics(events, config.window_duration)
    return_frame = return_metrics(events, config.window_duration)
    merge_metrics(order_frame, paths.gold("order_metrics"))
    merge_metrics(delivery_frame, paths.gold("delivery_metrics"))
    merge_metrics(return_frame, paths.gold("return_metrics"))
