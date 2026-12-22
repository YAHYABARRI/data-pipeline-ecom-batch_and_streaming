from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from reconciliation.paths import ReconciliationPaths


def write_dashboard_gold(
    paths: ReconciliationPaths, orders: DataFrame, deliveries: DataFrame, returns: DataFrame, events: DataFrame
) -> None:
    order_id = "id_commande_global"
    latest_delivery = Window.partitionBy(order_id).orderBy(
        F.col("last_updated_timestamp").desc_nulls_last(), F.col("id_livraison_global").desc()
    )
    deliveries = (
        deliveries.filter(~F.col("is_deleted"))
        .withColumn("rank", F.row_number().over(latest_delivery)).filter("rank = 1")
        .select(
            order_id, F.col("id_transporteur_source").alias("carrier_source"),
            F.when(F.col("statut_livraison") == "FAILED DELIVERY", F.lit("FAILED"))
            .when(F.col("statut_livraison") == "IN TRANSIT", F.lit("IN_TRANSIT"))
            .otherwise(F.col("statut_livraison")).alias("delivery_status"),
            F.col("date_livraison_prevue").alias("due_at"),
            F.col("date_livraison_effective").alias("delivered_at"),
            F.col("livraison_en_retard").alias("is_late"),
            F.col("delai_livraison_jours").alias("historical_delivery_days"),
        )
    )
    returns = returns.filter(~F.col("is_deleted")).groupBy(order_id).agg(
        F.count("*").alias("return_count"),
        F.collect_list(F.col("motif_retour")).alias("return_reasons"),
    )
    orders = orders.filter(~F.col("is_deleted")).select(
        F.col(order_id).alias("id_commande_global"), F.col("id_commande_source").alias("source_id"),
        "source_system", F.col("date_commande").alias("ordered_at"),
        F.col("ville_client").alias("city"), F.col("categorie_produit").alias("historical_category"),
        F.col("statut_commande").alias("order_status"),
        F.col("devise").alias("currency"), F.col("montant_commande").alias("order_value"),
        F.col("last_updated_timestamp").alias("observed_at"),
    )
    orders.join(deliveries, order_id, "left").join(returns, order_id, "left").select(
        F.col(order_id).alias("order_id"), "source_id", "source_system", "ordered_at", "city",
        "historical_category", "order_status", "currency", "order_value", "observed_at",
        "carrier_source", "delivery_status", "due_at", "delivered_at", "is_late",
        F.when(F.col("source_system") == "historical", F.col("historical_delivery_days") * 24.0)
        .when(F.col("delivered_at") >= F.col("ordered_at"),
              (F.col("delivered_at").cast("double") - F.col("ordered_at").cast("double")) / 3600)
        .cast("double").alias("delivery_hours"),
        F.coalesce(F.col("return_count"), F.lit(0)).alias("return_count"),
        F.coalesce(F.col("return_reasons"), F.array().cast("array<string>")).alias("return_reasons"),
    ).write.format("delta").mode("overwrite").save(paths.gold("dashboard_orders"))

    events.filter(~F.col("is_deleted")).select(
        F.col("id_evenement_global").alias("event_id"), F.col(order_id).alias("order_id"),
        F.col("event_timestamp").alias("event_at"), F.col("ancien_statut_livraison").alias("previous_status"),
        F.col("nouveau_statut_livraison").alias("delivery_status"),
        F.col("last_updated_timestamp").alias("processed_at"),
    ).write.format("delta").mode("overwrite").save(paths.gold("dashboard_delivery_events"))
