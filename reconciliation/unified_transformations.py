from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    coalesce,
    col,
    concat,
    current_timestamp,
    date_add,
    datediff,
    get_json_object,
    input_file_name,
    lit,
    lower,
    regexp_extract,
    to_timestamp,
    trim,
    upper,
    when,
)
from pyspark.sql.types import StringType

from reconciliation.schema_mapping import CATEGORY_MAP, DELIVERY_STATUS_MAP, ORDER_STATUS_MAP, RETURN_STATUS_MAP
from reconciliation.schemas import FACT_SCHEMAS


def empty_fact(spark: SparkSession, fact_name: str) -> DataFrame:
    return spark.createDataFrame([], FACT_SCHEMAS[fact_name]())


def align_to_schema(frame: DataFrame, fact_name: str) -> DataFrame:
    schema = FACT_SCHEMAS[fact_name]()
    return frame.select(*[
        col(field.name) if field.name in frame.columns else lit(None).cast(field.dataType).alias(field.name)
        for field in schema.fields
    ])


def _mapped_value(column, mapping: dict[str, str]):
    # element_at on a map is not available without constructing a map; use a
    # conservative CASE expression so unknown values remain visible.
    expression = upper(trim(column))
    result = expression
    for source, target in mapping.items():
        result = when(expression == source, lit(target)).otherwise(result)
    status = when(column.isNull() | (trim(column) == ""), lit("missing"))
    for source in mapping:
        status = status.when(expression == source, lit("mapped"))
    return result, status.otherwise(lit("unmapped"))


def _category_value(column):
    expression = lower(trim(column))
    result = trim(column)
    status = when(column.isNull() | (trim(column) == ""), lit("missing"))
    for source, target in CATEGORY_MAP.items():
        result = when(expression == source, lit(target)).otherwise(result)
        status = status.when(expression == source, lit("mapped"))
    return result, status.otherwise(lit("unmapped"))


def _historical_lineage(frame: DataFrame, execution_id: str, source_record_column: str = "id_commande") -> DataFrame:
    source_hash = coalesce(
        col("empreinte_source"),
        regexp_extract(input_file_name(), r"empreinte_source=([A-Fa-f0-9]{64})", 1),
    )
    return (
        frame
        .withColumn("source_system", lit("historical"))
        .withColumn("source_record_id", col(source_record_column).cast("string"))
        .withColumn("source_sha256", source_hash)
        .withColumn("batch_execution_id", lit(execution_id))
        .withColumn("cdc_event_id", lit(None).cast(StringType()))
        .withColumn("kafka_topic", lit(None).cast(StringType()))
        .withColumn("kafka_partition", lit(None).cast("int"))
        .withColumn("kafka_offset", lit(None).cast("long"))
        .withColumn("source_lsn", lit(None).cast("long"))
        .withColumn("source_version", lit(None).cast("long"))
        .withColumn("ingestion_timestamp", current_timestamp())
        .withColumn("last_updated_timestamp", current_timestamp())
        .withColumn("schema_version", lit("unified.v1"))
    )


def _operational_lineage(frame: DataFrame, execution_id: str) -> DataFrame:
    return (
        frame
        .withColumn("source_system", lit("operational"))
        .withColumn("source_record_id", col("entity_id").cast("string"))
        .withColumn("source_sha256", lit(None).cast(StringType()))
        .withColumn("batch_execution_id", lit(execution_id))
        .withColumn("cdc_event_id", col("event_id"))
        .withColumn("kafka_topic", col("source_topic"))
        .withColumn("kafka_partition", col("source_partition"))
        .withColumn("kafka_offset", col("source_offset"))
        .withColumn("source_version", col("source_lsn"))
        .withColumn("last_updated_timestamp", coalesce(col("processing_timestamp"), col("ingestion_timestamp"), col("event_timestamp")))
        .withColumn("schema_version", lit("unified.v1"))
    )


def historical_facts(spark: SparkSession, path: str, execution_id: str) -> dict[str, DataFrame]:
    historical = (
        spark.read.option("recursiveFileLookup", "true")
        .option("pathGlobFilter", "*.parquet")
        .parquet(path)
    )
    orders = _historical_lineage(historical, execution_id)
    category, category_status = _category_value(col("categorie_produit"))
    delivery_status, delivery_status_status = _mapped_value(col("statut_livraison"), DELIVERY_STATUS_MAP)

    fact_orders = align_to_schema(
        orders
        .withColumn("id_commande_global", concat(lit("HIST-"), col("id_commande").cast("string")))
        .withColumn("id_commande_source", col("id_commande").cast("string"))
        .withColumn("date_commande", to_timestamp(col("date_commande")))
        .withColumn("id_client_global", concat(lit("HIST-"), col("id_client").cast("string")))
        .withColumn("id_client_source", col("id_client").cast("string"))
        .withColumn("categorie_produit", category)
        .withColumn("categorie_mapping_status", category_status)
        .withColumn("montant_commande", col("montant_commande_usd").cast("decimal(18,2)"))
        .withColumn("devise", lit("USD"))
        .withColumn("statut_commande", lit(None).cast(StringType()))
        .withColumn("statut_commande_mapping_status", lit("unavailable"))
        .withColumn("statut_livraison", delivery_status)
        .withColumn("statut_livraison_mapping_status", delivery_status_status)
        .withColumn("date_livraison_prevue", to_timestamp(date_add(col("date_commande"), col("delai_promis_jours"))))
        .withColumn("date_livraison_effective", to_timestamp(date_add(col("date_commande"), col("delai_reel_jours"))))
        .withColumn("livraison_en_retard", col("livraison_en_retard").cast("boolean"))
        .withColumn("cout_livraison", col("cout_livraison_usd").cast("decimal(18,2)"))
        .withColumn("nombre_tentatives", col("nb_tentatives_livraison").cast("int"))
        .withColumn("delai_livraison_jours", col("delai_reel_jours").cast("int"))
        .withColumn("retour_demande", col("retour_demande").cast("boolean"))
        .withColumn("is_deleted", lit(False))
        , "fact_orders",
    )

    deliveries = align_to_schema(
        orders
        .withColumn("id_livraison_global", concat(lit("HIST-DELIVERY-"), col("id_commande").cast("string")))
        .withColumn("id_livraison_source", lit(None).cast(StringType()))
        .withColumn("id_commande_global", concat(lit("HIST-"), col("id_commande").cast("string")))
        .withColumn("id_commande_source", col("id_commande").cast("string"))
        .withColumn("id_transporteur_global", when(col("transporteur").isNotNull(), concat(lit("HIST-CARRIER-"), col("transporteur"))))
        .withColumn("id_transporteur_source", col("transporteur"))
        .withColumn("statut_livraison", delivery_status)
        .withColumn("statut_livraison_mapping_status", delivery_status_status)
        .withColumn("date_livraison_prevue", to_timestamp(date_add(col("date_commande"), col("delai_promis_jours"))))
        .withColumn("date_livraison_effective", to_timestamp(date_add(col("date_commande"), col("delai_reel_jours"))))
        .withColumn("livraison_en_retard", col("livraison_en_retard").cast("boolean"))
        .withColumn("cout_livraison", col("cout_livraison_usd").cast("decimal(18,2)"))
        .withColumn("devise", lit("USD"))
        .withColumn("nombre_tentatives", col("nb_tentatives_livraison").cast("int"))
        .withColumn("delai_livraison_jours", col("delai_reel_jours").cast("int"))
        .withColumn("is_deleted", lit(False))
        , "fact_deliveries",
    )

    returns = align_to_schema(
        orders.filter(col("retour_demande"))
        .withColumn("id_retour_global", concat(lit("HIST-RETURN-"), col("id_commande").cast("string")))
        .withColumn("id_retour_source", lit(None).cast(StringType()))
        .withColumn("id_commande_global", concat(lit("HIST-"), col("id_commande").cast("string")))
        .withColumn("id_commande_source", col("id_commande").cast("string"))
        .withColumn("motif_retour", col("motif_retour"))
        .withColumn("statut_retour", lit(None).cast(StringType()))
        .withColumn("statut_retour_mapping_status", lit("unavailable"))
        .withColumn("date_demande_retour", lit(None).cast("timestamp"))
        .withColumn("retour_demande", lit(True))
        .withColumn("is_deleted", lit(False))
        , "fact_returns",
    )
    return {
        "fact_orders": fact_orders,
        "fact_order_items": empty_fact(spark, "fact_order_items"),
        "fact_deliveries": deliveries,
        "fact_delivery_events": empty_fact(spark, "fact_delivery_events"),
        "fact_returns": returns,
    }


def _active_json(frame: DataFrame, field: str):
    return coalesce(get_json_object(col("after_json"), f"$.{field}"), get_json_object(col("before_json"), f"$.{field}"))


def operational_facts(events: DataFrame, execution_id: str) -> dict[str, DataFrame]:
    base = _operational_lineage(events, execution_id)
    order_status, order_status_status = _mapped_value(col("statut_commande"), ORDER_STATUS_MAP)
    delivery_status, delivery_status_status = _mapped_value(col("statut_livraison"), DELIVERY_STATUS_MAP)
    return_status, return_status_status = _mapped_value(col("statut_retour"), RETURN_STATUS_MAP)

    orders = align_to_schema(
        base.filter(col("source_table") == "orders")
        .withColumn("id_commande_global", concat(lit("LIVE-"), col("id_commande")))
        .withColumn("id_commande_source", col("id_commande"))
        .withColumn("date_commande", col("date_commande"))
        .withColumn("id_client_global", when(col("id_client").isNotNull(), concat(lit("LIVE-"), col("id_client"))))
        .withColumn("id_client_source", col("id_client"))
        .withColumn("categorie_produit", lit(None).cast(StringType()))
        .withColumn("categorie_mapping_status", lit("unavailable"))
        .withColumn("montant_commande", col("montant_commande").cast("decimal(18,2)"))
        .withColumn("devise", col("devise"))
        .withColumn("statut_commande", order_status)
        .withColumn("statut_commande_mapping_status", order_status_status)
        .withColumn("statut_livraison", lit(None).cast(StringType()))
        .withColumn("date_livraison_prevue", lit(None).cast("timestamp"))
        .withColumn("date_livraison_effective", lit(None).cast("timestamp"))
        .withColumn("livraison_en_retard", lit(None).cast("boolean"))
        .withColumn("cout_livraison", lit(None).cast("decimal(18,2)"))
        .withColumn("nombre_tentatives", lit(None).cast("int"))
        .withColumn("delai_livraison_jours", lit(None).cast("int"))
        .withColumn("retour_demande", lit(None).cast("boolean"))
        .withColumn("motif_retour", lit(None).cast(StringType()))
        .withColumn("is_deleted", col("operation") == "d")
        , "fact_orders",
    )

    items_base = base.filter(col("source_table") == "order_items")
    items = align_to_schema(
        items_base
        .withColumn("id_ligne_commande_global", concat(lit("LIVE-"), col("id_ligne_commande")))
        .withColumn("id_ligne_commande_source", col("id_ligne_commande"))
        .withColumn("id_commande_source", _active_json(items_base, "order_id"))
        .withColumn("id_commande_global", when(col("id_commande_source").isNotNull(), concat(lit("LIVE-"), col("id_commande_source"))))
        .withColumn("id_produit_global", when(col("id_produit").isNotNull(), concat(lit("LIVE-"), col("id_produit"))))
        .withColumn("id_produit_source", col("id_produit"))
        .withColumn("quantite_commande", col("quantite_commande").cast("int"))
        .withColumn("prix_unitaire", col("prix_unitaire").cast("decimal(18,2)"))
        .withColumn("devise", lit(None).cast(StringType()))
        .withColumn("is_deleted", col("operation") == "d")
        , "fact_order_items",
    )

    deliveries_base = base.filter(col("source_table") == "deliveries")
    deliveries = align_to_schema(
        deliveries_base
        .withColumn("id_livraison_global", concat(lit("LIVE-"), col("id_livraison")))
        .withColumn("id_livraison_source", col("id_livraison"))
        .withColumn("id_commande_source", _active_json(deliveries_base, "order_id"))
        .withColumn("id_commande_global", when(col("id_commande_source").isNotNull(), concat(lit("LIVE-"), col("id_commande_source"))))
        .withColumn("id_transporteur_global", when(col("id_transporteur").isNotNull(), concat(lit("LIVE-"), col("id_transporteur"))))
        .withColumn("id_transporteur_source", col("id_transporteur"))
        .withColumn("statut_livraison", delivery_status)
        .withColumn("statut_livraison_mapping_status", delivery_status_status)
        .withColumn("date_livraison_prevue", col("date_promis_livraison"))
        .withColumn("date_livraison_effective", col("date_reelle_livraison"))
        .withColumn("livraison_en_retard", when(col("date_reelle_livraison").isNotNull() & col("date_promis_livraison").isNotNull(), col("date_reelle_livraison") > col("date_promis_livraison")))
        .withColumn("cout_livraison", col("cout_livraison").cast("decimal(18,2)"))
        .withColumn("devise", lit(None).cast(StringType()))
        .withColumn("nombre_tentatives", col("nb_tentatives_livraison").cast("int"))
        .withColumn("delai_livraison_jours", datediff(col("date_reelle_livraison"), col("date_creation_livraison")))
        .withColumn("is_deleted", col("operation") == "d")
        , "fact_deliveries",
    )

    delivery_events_base = base.filter(col("source_table") == "delivery_events")
    delivery_events = align_to_schema(
        delivery_events_base
        .withColumn("id_evenement_global", concat(lit("LIVE-"), col("id_evenement")))
        .withColumn("id_evenement_source", col("id_evenement"))
        .withColumn("id_commande_source", _active_json(delivery_events_base, "order_id"))
        .withColumn("id_commande_global", when(col("id_commande_source").isNotNull(), concat(lit("LIVE-"), col("id_commande_source"))))
        .withColumn("id_livraison_source", _active_json(delivery_events_base, "delivery_id"))
        .withColumn("id_livraison_global", when(col("id_livraison_source").isNotNull(), concat(lit("LIVE-"), col("id_livraison_source"))))
        .withColumn("event_timestamp", col("date_evenement"))
        .withColumn("is_deleted", col("operation") == "d")
        , "fact_delivery_events",
    )

    returns_base = base.filter(col("source_table") == "returns")
    returns = align_to_schema(
        returns_base
        .withColumn("id_retour_global", concat(lit("LIVE-"), col("id_retour")))
        .withColumn("id_retour_source", col("id_retour"))
        .withColumn("id_commande_source", _active_json(returns_base, "order_id"))
        .withColumn("id_commande_global", when(col("id_commande_source").isNotNull(), concat(lit("LIVE-"), col("id_commande_source"))))
        .withColumn("motif_retour", col("motif_retour"))
        .withColumn("statut_retour", return_status)
        .withColumn("statut_retour_mapping_status", return_status_status)
        .withColumn("date_demande_retour", col("date_demande_retour"))
        .withColumn("retour_demande", col("operation").isin("c", "u", "r"))
        .withColumn("is_deleted", col("operation") == "d")
        , "fact_returns",
    )
    return {
        "fact_orders": orders,
        "fact_order_items": items,
        "fact_deliveries": deliveries,
        "fact_delivery_events": delivery_events,
        "fact_returns": returns,
    }
