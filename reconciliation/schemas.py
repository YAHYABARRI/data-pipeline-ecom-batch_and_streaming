from __future__ import annotations

from pyspark.sql.types import (
    BooleanType,
    DecimalType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)


LINEAGE_FIELDS = (
    StructField("source_system", StringType(), False),
    StructField("source_record_id", StringType(), True),
    StructField("source_sha256", StringType(), True),
    StructField("batch_execution_id", StringType(), True),
    StructField("cdc_event_id", StringType(), True),
    StructField("kafka_topic", StringType(), True),
    StructField("kafka_partition", IntegerType(), True),
    StructField("kafka_offset", LongType(), True),
    StructField("source_lsn", LongType(), True),
    StructField("source_version", LongType(), True),
    StructField("ingestion_timestamp", TimestampType(), True),
    StructField("last_updated_timestamp", TimestampType(), True),
    StructField("schema_version", StringType(), False),
)


def _schema(fields: list[StructField]) -> StructType:
    return StructType(fields + list(LINEAGE_FIELDS))


def fact_orders_schema() -> StructType:
    return _schema([
        StructField("id_commande_global", StringType(), False),
        StructField("id_commande_source", StringType(), False),
        StructField("date_commande", TimestampType(), True),
        StructField("id_client_global", StringType(), True),
        StructField("id_client_source", StringType(), True),
        StructField("ville_client", StringType(), True),
        StructField("categorie_produit", StringType(), True),
        StructField("categorie_mapping_status", StringType(), True),
        StructField("montant_commande", DecimalType(18, 2), True),
        StructField("devise", StringType(), True),
        StructField("statut_commande", StringType(), True),
        StructField("statut_commande_mapping_status", StringType(), True),
        StructField("statut_livraison", StringType(), True),
        StructField("date_livraison_prevue", TimestampType(), True),
        StructField("date_livraison_effective", TimestampType(), True),
        StructField("livraison_en_retard", BooleanType(), True),
        StructField("cout_livraison", DecimalType(18, 2), True),
        StructField("nombre_tentatives", IntegerType(), True),
        StructField("delai_livraison_jours", IntegerType(), True),
        StructField("retour_demande", BooleanType(), True),
        StructField("motif_retour", StringType(), True),
        StructField("is_deleted", BooleanType(), False),
    ])


def fact_order_items_schema() -> StructType:
    return _schema([
        StructField("id_ligne_commande_global", StringType(), False),
        StructField("id_ligne_commande_source", StringType(), False),
        StructField("id_commande_global", StringType(), True),
        StructField("id_commande_source", StringType(), True),
        StructField("id_produit_global", StringType(), True),
        StructField("id_produit_source", StringType(), True),
        StructField("quantite_commande", IntegerType(), True),
        StructField("prix_unitaire", DecimalType(18, 2), True),
        StructField("devise", StringType(), True),
        StructField("is_deleted", BooleanType(), False),
    ])


def fact_deliveries_schema() -> StructType:
    return _schema([
        StructField("id_livraison_global", StringType(), False),
        StructField("id_livraison_source", StringType(), False),
        StructField("id_commande_global", StringType(), True),
        StructField("id_commande_source", StringType(), True),
        StructField("id_transporteur_global", StringType(), True),
        StructField("id_transporteur_source", StringType(), True),
        StructField("statut_livraison", StringType(), True),
        StructField("statut_livraison_mapping_status", StringType(), True),
        StructField("date_livraison_prevue", TimestampType(), True),
        StructField("date_livraison_effective", TimestampType(), True),
        StructField("livraison_en_retard", BooleanType(), True),
        StructField("cout_livraison", DecimalType(18, 2), True),
        StructField("devise", StringType(), True),
        StructField("nombre_tentatives", IntegerType(), True),
        StructField("delai_livraison_jours", IntegerType(), True),
        StructField("is_deleted", BooleanType(), False),
    ])


def fact_delivery_events_schema() -> StructType:
    return _schema([
        StructField("id_evenement_global", StringType(), False),
        StructField("id_evenement_source", StringType(), False),
        StructField("id_commande_global", StringType(), True),
        StructField("id_commande_source", StringType(), True),
        StructField("id_livraison_global", StringType(), True),
        StructField("id_livraison_source", StringType(), True),
        StructField("ancien_statut_livraison", StringType(), True),
        StructField("nouveau_statut_livraison", StringType(), True),
        StructField("event_timestamp", TimestampType(), True),
        StructField("is_deleted", BooleanType(), False),
    ])


def fact_returns_schema() -> StructType:
    return _schema([
        StructField("id_retour_global", StringType(), False),
        StructField("id_retour_source", StringType(), False),
        StructField("id_commande_global", StringType(), True),
        StructField("id_commande_source", StringType(), True),
        StructField("motif_retour", StringType(), True),
        StructField("statut_retour", StringType(), True),
        StructField("statut_retour_mapping_status", StringType(), True),
        StructField("date_demande_retour", TimestampType(), True),
        StructField("retour_demande", BooleanType(), True),
        StructField("is_deleted", BooleanType(), False),
    ])


FACT_SCHEMAS = {
    "fact_orders": fact_orders_schema,
    "fact_order_items": fact_order_items_schema,
    "fact_deliveries": fact_deliveries_schema,
    "fact_delivery_events": fact_delivery_events_schema,
    "fact_returns": fact_returns_schema,
}
