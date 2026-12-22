from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col,
    concat_ws,
    current_timestamp,
    row_number,
    sha2,
    split,
    to_date,
)
from pyspark.sql.window import Window



OUTPUT_COLUMNS = [
    "event_id", "event_identity", "source_system", "source_topic", "source_partition", "source_offset",
    "kafka_timestamp", "source_table", "operation", "is_snapshot", "source_lsn", "source_tx_id",
    "transaction_id", "event_time", "ingestion_time", "processing_time", "entity_id", "before_json",
    "after_json", "id_commande", "id_client", "date_commande", "montant_commande", "devise",
    "statut_commande", "id_ligne_commande", "id_produit", "quantite_commande", "prix_unitaire",
    "reference_sku", "nom_produit", "prix_produit", "poids_produit", "stock_quantite", "produit_actif",
    "id_livraison", "statut_livraison", "cout_livraison", "distance_livraison", "nb_tentatives_livraison",
    "date_promis_livraison", "date_reelle_livraison", "id_transporteur", "date_creation_livraison",
    "id_evenement", "ancien_statut_livraison", "nouveau_statut_livraison", "date_evenement", "id_retour",
    "motif_retour", "statut_retour", "date_demande_retour",
]


SOURCE_TABLES = (
    "orders", "order_items", "products", "deliveries", "delivery_events", "carriers", "returns",
)


def batch_deduplicate(events: DataFrame) -> DataFrame:
    """Deduplicate one micro-batch without relying on a reusable streaming state store."""
    ranking = Window.partitionBy("event_identity").orderBy(
        col("source_lsn").desc_nulls_last(),
        col("source_offset").desc(),
        col("event_id").desc(),
    )
    return events.withColumn("_event_rank", row_number().over(ranking)).filter(
        col("_event_rank") == 1
    ).drop("_event_rank")


def lineage_columns(events: DataFrame) -> DataFrame:
    processing = current_timestamp()
    return (
        events
        .select(*OUTPUT_COLUMNS, "transaction_total_order", "transaction_collection_order", "source_snapshot")
        .withColumn("kafka_topic", col("source_topic"))
        .withColumn("kafka_partition", col("source_partition"))
        .withColumn("kafka_offset", col("source_offset"))
        .withColumn("event_timestamp", col("event_time"))
        .withColumn("ingestion_timestamp", col("ingestion_time"))
        .withColumn("processing_timestamp", processing)
        .withColumn("is_deleted", col("operation") == "d")
        .withColumn("ingestion_date", to_date(col("ingestion_time")))
    )


def rejection_records(validated: DataFrame) -> DataFrame:
    return (
        validated
        .filter((~col("is_tombstone")) & (~col("is_valid")))
        .withColumn("rejection_event_id", sha2(concat_ws("||", "source_topic", "source_partition", "source_offset"), 256))
        .withColumn("processing_timestamp", current_timestamp())
        .withColumn("validation_rule_id", split(col("validation_reason"), ",").getItem(0))
        .select(
            "rejection_event_id", "raw_key", "raw_value", "validation_reason", "validation_rule_id",
            "source_topic", "source_partition", "source_offset", "kafka_timestamp", "processing_timestamp",
        )
    )


def current_state_batch(events: DataFrame) -> DataFrame:
    """Keep one newest change per entity before executing Delta MERGE."""
    ranked = Window.partitionBy("source_table", "entity_id").orderBy(
        col("source_lsn").desc_nulls_last(),
        col("source_offset").desc(),
        col("event_id").desc(),
    )
    return (
        lineage_columns(events)
        .withColumn("_entity_rank", row_number().over(ranked))
        .filter(col("_entity_rank") == 1)
        .drop("_entity_rank")
    )
