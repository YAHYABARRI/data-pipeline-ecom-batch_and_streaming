from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.column import Column
from pyspark.sql.functions import (
    avg,
    coalesce,
    col,
    concat_ws,
    count,
    current_timestamp,
    date_trunc,
    lit,
    sha2,
    sum as spark_sum,
    to_date,
    when,
)

from reconciliation.delta_helpers import is_delta_table, replace_metrics
from reconciliation.dashboard_gold import write_dashboard_gold
from reconciliation.paths import ReconciliationPaths


def _metric_key(frame: DataFrame) -> DataFrame:
    return frame.withColumn(
        "metric_record_key",
        sha2(concat_ws("|", "metric_name", "metric_date", "source_system", "devise", "dimension_name", "dimension_value"), 256),
    ).withColumn("last_updated_timestamp", current_timestamp())


def _metric_frame(
    frame: DataFrame,
    metric_name: str,
    metric_date: str,
    dimensions: tuple[str, str] = ("", ""),
    metric_value=None,
    metric_numerator=None,
    metric_denominator=None,
    amount_total=None,
    devise=None,
    coverage_status: str = "available",
) -> DataFrame:
    def value_column(value):
        if isinstance(value, Column):
            return value
        if isinstance(value, str) and value in frame.columns:
            return col(value)
        return lit(value)

    dimension_name, dimension_value = dimensions
    return frame.select(
        lit(metric_name).alias("metric_name"),
        col(metric_date).alias("metric_date"),
        col("source_system"),
        (col("devise") if devise is None else value_column(devise)).alias("devise"),
        lit(dimension_name).alias("dimension_name"),
        value_column(dimension_value).alias("dimension_value"),
        metric_value.alias("metric_value") if metric_value is not None else lit(None).cast("double").alias("metric_value"),
        metric_numerator.alias("metric_numerator") if metric_numerator is not None else lit(None).cast("long").alias("metric_numerator"),
        metric_denominator.alias("metric_denominator") if metric_denominator is not None else lit(None).cast("long").alias("metric_denominator"),
        amount_total.alias("amount_total") if amount_total is not None else lit(None).cast("decimal(18,2)").alias("amount_total"),
        lit(coverage_status).alias("coverage_status"),
    )


def _order_metrics(orders: DataFrame, date_expression: str, monthly: bool = False) -> DataFrame:
    date_column = date_trunc("month", col(date_expression)).cast("date") if monthly else to_date(col(date_expression))
    base = orders.filter(~col("is_deleted")).withColumn("metric_date", date_column)
    grouped = base.groupBy("metric_date", "source_system", "devise").agg(
        count("id_commande_global").alias("order_count"),
        spark_sum("montant_commande").cast("decimal(18,2)").alias("amount_sum"),
        avg("montant_commande").cast("double").alias("amount_avg"),
    )
    return _metric_frame(grouped, "total_orders", "metric_date", metric_value=col("order_count").cast("double"), metric_numerator=col("order_count"), metric_denominator=col("order_count")).unionByName(
        _metric_frame(grouped, "total_order_value", "metric_date", amount_total=col("amount_sum"), metric_numerator=col("order_count"))
    ).unionByName(
        _metric_frame(grouped, "average_order_value", "metric_date", metric_value=col("amount_avg"), metric_numerator=col("order_count"))
    )


def _delivery_metrics(deliveries: DataFrame, date_expression: str, monthly: bool = False) -> DataFrame:
    date_column = date_trunc("month", col(date_expression)).cast("date") if monthly else to_date(col(date_expression))
    base = deliveries.filter(~col("is_deleted")).withColumn("metric_date", date_column)
    grouped = base.groupBy("metric_date", "source_system", "devise").agg(
        count(when(col("statut_livraison") == "DELIVERED", True)).alias("completed_count"),
        count(when((col("statut_livraison") == "DELIVERED") & col("livraison_en_retard"), True)).alias("late_count"),
        count(when(col("statut_livraison") == "FAILED", True)).alias("failed_count"),
        count(when(col("statut_livraison") == "CANCELLED", True)).alias("cancelled_count"),
        count("id_livraison_global").alias("delivery_count"),
        avg(when(col("statut_livraison") == "DELIVERED", col("delai_livraison_jours"))).cast("double").alias("duration_avg"),
        spark_sum(col("cout_livraison")).cast("decimal(18,2)").alias("cost_sum"),
    )
    return _metric_frame(grouped, "completed_deliveries", "metric_date", metric_value=col("completed_count").cast("double"), metric_numerator=col("completed_count"), metric_denominator=col("delivery_count")).unionByName(
        _metric_frame(grouped, "active_deliveries", "metric_date", metric_value=(col("delivery_count") - col("completed_count") - col("failed_count") - col("cancelled_count")).cast("double"), metric_numerator=(col("delivery_count") - col("completed_count") - col("failed_count") - col("cancelled_count")), metric_denominator=col("delivery_count"))
    ).unionByName(
        _metric_frame(grouped, "failed_deliveries", "metric_date", metric_value=col("failed_count").cast("double"), metric_numerator=col("failed_count"), metric_denominator=col("delivery_count"))
    ).unionByName(
        _metric_frame(grouped, "cancelled_deliveries", "metric_date", metric_value=col("cancelled_count").cast("double"), metric_numerator=col("cancelled_count"), metric_denominator=col("delivery_count"))
    ).unionByName(
        _metric_frame(grouped, "late_delivery_rate", "metric_date", metric_value=(col("late_count") / when(col("completed_count") == 0, None).otherwise(col("completed_count"))).cast("double"), metric_numerator=col("late_count"), metric_denominator=col("completed_count"))
    ).unionByName(
        _metric_frame(grouped, "average_delivery_duration_days", "metric_date", metric_value=col("duration_avg"), metric_numerator=col("completed_count"))
    ).unionByName(
        _metric_frame(grouped, "delivery_cost", "metric_date", amount_total=col("cost_sum"), metric_numerator=col("delivery_count"))
    )


def _return_metrics(returns: DataFrame, date_expression: str) -> DataFrame:
    base = returns.filter(~col("is_deleted")).withColumn("metric_date", to_date(col(date_expression)))
    grouped = base.groupBy("metric_date", "source_system", "statut_retour").agg(count("id_retour_global").alias("return_count"))
    grouped = grouped.withColumn("devise", lit(None).cast("string"))
    return _metric_frame(
        grouped,
        "return_requests",
        "metric_date",
        dimensions=("statut_retour", "statut_retour"),
        metric_value=col("return_count").cast("double"),
        metric_numerator=col("return_count"),
        metric_denominator=col("return_count"),
        coverage_status="partial_when_date_missing",
    )


def _dimension_metrics(orders: DataFrame, column_name: str, dimension_name: str) -> DataFrame:
    base = orders.filter(~col("is_deleted")).withColumn("metric_date", to_date(col("date_commande")))
    grouped = base.groupBy("metric_date", "source_system", "devise", col(column_name).alias("dimension_value")).agg(
        count("id_commande_global").alias("order_count"),
        spark_sum("montant_commande").cast("decimal(18,2)").alias("amount_sum"),
    ).withColumn("dimension_value", coalesce(col("dimension_value"), lit("UNKNOWN")))
    return _metric_frame(
        grouped,
        f"orders_by_{dimension_name}",
        "metric_date",
        dimensions=(dimension_name, "dimension_value"),
        metric_value=col("order_count").cast("double"),
        metric_numerator=col("order_count"),
        amount_total=col("amount_sum"),
    )


def _carrier_metrics(deliveries: DataFrame) -> DataFrame:
    base = deliveries.filter(~col("is_deleted")).withColumn("metric_date", to_date(col("date_livraison_effective")))
    grouped = base.groupBy("metric_date", "source_system", "id_transporteur_global").agg(
        count(when(col("statut_livraison") == "DELIVERED", True)).alias("completed_count"),
        count("id_livraison_global").alias("delivery_count"),
        avg(when(col("statut_livraison") == "DELIVERED", col("delai_livraison_jours"))).cast("double").alias("duration_avg"),
    ).withColumn("devise", lit(None).cast("string"))
    return _metric_frame(
        grouped,
        "carrier_delivery_performance",
        "metric_date",
        dimensions=("carrier", coalesce(col("id_transporteur_global"), lit("UNKNOWN"))),
        metric_value=col("completed_count").cast("double"),
        metric_numerator=col("completed_count"),
        metric_denominator=col("delivery_count"),
    )


def _read_fact(spark: SparkSession, paths: ReconciliationPaths, name: str) -> DataFrame:
    path = paths.fact(name)
    if not is_delta_table(spark, path):
        raise FileNotFoundError(f"Unified fact is not initialized: {path}")
    return spark.read.format("delta").load(path)


def build_and_write_gold(spark: SparkSession, paths: ReconciliationPaths) -> dict[str, int]:
    orders = _read_fact(spark, paths, "fact_orders")
    deliveries = _read_fact(spark, paths, "fact_deliveries")
    returns = _read_fact(spark, paths, "fact_returns")

    daily = _order_metrics(orders, "date_commande").unionByName(_delivery_metrics(deliveries, "date_livraison_effective"), allowMissingColumns=True)
    monthly = _order_metrics(orders, "date_commande", monthly=True)
    monthly = monthly.unionByName(_delivery_metrics(deliveries, "date_livraison_effective", monthly=True), allowMissingColumns=True)
    category = _dimension_metrics(orders, "categorie_produit", "category")
    geographic = _dimension_metrics(orders, "ville_client", "city")
    carrier = _carrier_metrics(deliveries)
    return_metrics = _return_metrics(returns, "date_demande_retour")

    outputs = {
        "daily_metrics": daily,
        "monthly_metrics": monthly,
        "category_metrics": category,
        "geographic_metrics": geographic,
        "carrier_metrics": carrier,
        "return_metrics": return_metrics,
    }
    counts = {}
    for name, frame in outputs.items():
        keyed = _metric_key(frame)
        replace_metrics(keyed, paths.gold(name))
        counts[name] = keyed.count()
    write_dashboard_gold(paths, orders, deliveries, returns, _read_fact(spark, paths, "fact_delivery_events"))
    return counts
