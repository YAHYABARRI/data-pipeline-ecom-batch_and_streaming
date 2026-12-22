"""Stable input contract for historical orders and CDC creation events."""

from datetime import timezone
from math import isfinite

FEATURES = ["amount_usd", "promised_days", "weekday", "month"]
PREFIX = "models/delivery_delay"


def features(created, amount, promised_days):
    return [float(amount), promised_days, str(created.isoweekday()), str(created.month)]


def creation_features(created, amount, currency, promised, limits):
    if None in (created, amount, currency, promised):
        return None, "MISSING"
    created = created.astimezone(timezone.utc)
    days = (promised - created).total_seconds() / 86400
    # The application sets the promise a few milliseconds after the order timestamp.
    if (
        currency != "USD"
        or not isfinite(float(amount))
        or amount < 0
        or days < 0
        or abs(days - round(days)) > 1 / 1440
        or round(days) not in limits["promised_days"]
        or not limits["min_amount"] <= float(amount) <= limits["max_amount"]
    ):
        return None, "INCOMPATIBLE"
    return features(created, amount, round(days)), "SCORED"


def ensure_predictions(connection):
    connection.execute("""
        CREATE TABLE IF NOT EXISTS analytics.delivery_predictions (
            order_id text PRIMARY KEY,
            order_created_at timestamptz,
            amount numeric(18,2), currency text, promised_at timestamptz,
            delay_probability double precision CHECK (delay_probability BETWEEN 0 AND 1),
            risk_level text CHECK (risk_level IN ('LOW','MEDIUM','HIGH')),
            prediction_timestamp timestamptz, model_version text,
            prediction_status text NOT NULL DEFAULT 'PENDING'
                CHECK (prediction_status IN ('PENDING','MISSING','INCOMPATIBLE','SCORED')),
            CHECK ((prediction_status='SCORED') =
                   (delay_probability IS NOT NULL AND risk_level IS NOT NULL
                    AND prediction_timestamp IS NOT NULL AND model_version IS NOT NULL))
        )
    """)


def capture_creations(spark, connection, event_root):
    """Reuse the running Spark session. Only Debezium inserts carry the original inputs."""
    ensure_predictions(connection)
    ids = connection.execute("""
        SELECT o.source_id FROM analytics.dashboard_orders o
        LEFT JOIN analytics.delivery_predictions p USING(order_id)
        WHERE o.source_system='operational' AND p.order_id IS NULL
    """).fetchall()
    if not ids:
        return 0
    from pyspark.sql import functions as F

    def inserts(table):
        return (
            spark.read.format("delta")
            .load(f"{event_root}/{table}/events")
            .filter((F.col("operation") == "c") & ~F.col("is_snapshot"))
            .filter(F.col("id_commande").isin([row[0] for row in ids]))
        )

    # The application inserts the order and its promise in one database transaction.
    keys = ["id_commande", "source_tx_id"]
    orders = inserts("orders").select(*keys, "date_commande", "montant_commande", "devise")
    deliveries = inserts("deliveries").select(*keys, "date_promis_livraison")
    creation = (
        orders.join(deliveries, keys, "inner")
        .select("id_commande", "date_commande", "montant_commande", "devise", "date_promis_livraison")
        .distinct()
    )
    count = 0
    for source_id, created, amount, currency, promised in creation.toLocalIterator():
        count += connection.execute(
            """
            INSERT INTO analytics.delivery_predictions
                (order_id, order_created_at, amount, currency, promised_at)
            SELECT order_id, %s, %s, %s, %s FROM analytics.dashboard_orders
            WHERE source_system='operational' AND source_id=%s
            ON CONFLICT (order_id) DO NOTHING
        """,
            (created, amount, currency, promised, source_id),
        ).rowcount
    return count
