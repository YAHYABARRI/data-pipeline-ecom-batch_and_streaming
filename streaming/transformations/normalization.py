from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    coalesce,
    col,
    element_at,
    expr,
    from_unixtime,
    lit,
    sha2,
    to_json,
    to_timestamp,
    when,
)


def _value(row_name: str, field_name: str):
    return element_at(col(row_name), field_name)


def normalize_events(events: DataFrame) -> DataFrame:
    active = when(col("operation") == "d", col("before_row")).otherwise(col("after_row"))
    event_time = coalesce(
        to_timestamp(_value("after_row", "order_date")),
        to_timestamp(_value("after_row", "event_timestamp")),
        to_timestamp(_value("after_row", "request_timestamp")),
        to_timestamp(_value("after_row", "actual_delivery_date")),
        to_timestamp(from_unixtime(col("debezium_ts_ms") / lit(1000))),
        col("kafka_timestamp").cast("timestamp"),
    )
    snapshot = (
        coalesce(col("source_snapshot").isin("true", "last", "incremental"), lit(False))
        | (col("operation") == "r")
    )
    normalized = (
        events
        .withColumn("active_row", active)
        .withColumn("event_time", event_time)
        .withColumn("is_snapshot", snapshot)
        .withColumn("ingestion_time", col("kafka_timestamp"))
        .withColumn("processing_time", expr("current_timestamp()"))
        .withColumn("source_system", lit("operational"))
        .withColumn("source_snapshot", col("source_snapshot"))
        .withColumn("transaction_total_order", col("transaction_total_order"))
        .withColumn("transaction_collection_order", col("transaction_collection_order"))
        .withColumn("before_json", to_json(col("before_row")))
        .withColumn("after_json", to_json(col("after_row")))
        .withColumn("record_json", to_json(col("active_row")))
        .withColumn("event_id", sha2(col("event_identity"), 256))
        .withColumn("id_commande", _value("active_row", "order_id"))
        .withColumn("id_client", _value("active_row", "customer_id"))
        .withColumn("date_commande", to_timestamp(_value("active_row", "order_date")))
        .withColumn("montant_commande", _value("active_row", "total_amount").cast("decimal(18,2)"))
        .withColumn("devise", _value("active_row", "currency"))
        .withColumn("statut_commande", _value("active_row", "status"))
        .withColumn("id_ligne_commande", _value("active_row", "order_item_id"))
        .withColumn("id_produit", _value("active_row", "product_id"))
        .withColumn("quantite_commande", _value("active_row", "quantity").cast("int"))
        .withColumn("prix_unitaire", _value("active_row", "unit_price").cast("decimal(18,2)"))
        .withColumn("reference_sku", _value("active_row", "sku"))
        .withColumn("nom_produit", _value("active_row", "name"))
        .withColumn("prix_produit", _value("active_row", "price").cast("decimal(18,2)"))
        .withColumn("poids_produit", _value("active_row", "weight").cast("decimal(18,2)"))
        .withColumn("stock_quantite", _value("active_row", "stock_quantity").cast("int"))
        .withColumn("produit_actif", _value("active_row", "is_active").cast("boolean"))
        .withColumn("id_livraison", _value("active_row", "delivery_id"))
        .withColumn("statut_livraison", _value("active_row", "status"))
        .withColumn("cout_livraison", _value("active_row", "shipping_cost").cast("decimal(18,2)"))
        .withColumn("distance_livraison", _value("active_row", "distance").cast("decimal(18,2)"))
        .withColumn("nb_tentatives_livraison", _value("active_row", "number_of_attempts").cast("int"))
        .withColumn("date_promis_livraison", to_timestamp(_value("active_row", "promised_delivery_date")))
        .withColumn("date_reelle_livraison", to_timestamp(_value("active_row", "actual_delivery_date")))
        .withColumn("id_transporteur", _value("active_row", "carrier_id"))
        .withColumn("date_creation_livraison", to_timestamp(_value("active_row", "created_at")))
        .withColumn("id_evenement", _value("active_row", "event_id"))
        .withColumn("ancien_statut_livraison", _value("active_row", "previous_status"))
        .withColumn("nouveau_statut_livraison", _value("active_row", "new_status"))
        .withColumn("date_evenement", to_timestamp(_value("active_row", "event_timestamp")))
        .withColumn("id_retour", _value("active_row", "return_id"))
        .withColumn("motif_retour", _value("active_row", "return_reason"))
        .withColumn("statut_retour", _value("active_row", "return_status"))
        .withColumn("date_demande_retour", to_timestamp(_value("active_row", "request_timestamp")))
    )
    return normalized
