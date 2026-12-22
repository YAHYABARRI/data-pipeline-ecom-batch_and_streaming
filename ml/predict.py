"""Score new creation snapshots once. The only model source is the internal MinIO bucket."""

import io
import json
import logging
import re
from datetime import datetime, timezone
from hashlib import sha256
from importlib.metadata import version

import psycopg

from analytics.sync_gold import AnalyticsConfig, publish_monitoring_health
from etl.minio_storage import get_bucket, get_minio_client
from ml.features import FEATURES, PREFIX, creation_features, ensure_predictions


def read_object(client, key):
    response = client.get_object(get_bucket(), key)
    try:
        return response.read()
    finally:
        response.close()
        response.release_conn()


def model_artifact(client):
    meta = json.loads(read_object(client, f"{PREFIX}/metadata.json"))
    if not re.fullmatch(r"\d{8}T\d{12}Z", meta["version"]) or meta["features"] != FEATURES:
        raise ValueError("Unexpected internal model contract")
    for name in ("scikit-learn", "joblib", "numpy", "scipy"):
        if version(name) != meta["libraries"][name]:
            raise ValueError(f"Incompatible {name} version")
    data = read_object(client, f"{PREFIX}/{meta['version']}/model.joblib")
    if sha256(data).hexdigest() != meta["sha256"]:
        raise ValueError("Model integrity check failed")
    return data, meta


def load_model():
    import joblib

    data, meta = model_artifact(get_minio_client())
    return joblib.load(io.BytesIO(data)), meta


def monitor_model():
    """Keep verified availability separate from scoring coverage and delivery outcomes."""
    try:
        _, meta = model_artifact(get_minio_client())
    except Exception as error:
        return {"status": "unavailable", "error": type(error).__name__}
    health = {"status": "healthy", "version": meta["version"], "assessment": meta["assessment"]}
    try:
        with psycopg.connect(AnalyticsConfig().postgres_dsn, connect_timeout=5) as connection:
            connection.execute("SET LOCAL statement_timeout = '5s'")
            row = connection.execute(
                """
                SELECT jsonb_build_object(
                    'orders', count(*), 'scored', count(p.delay_probability),
                    'coverage', count(p.delay_probability)::numeric / nullif(count(*),0),
                    'missing_snapshot', count(*) FILTER (WHERE p.order_id IS NULL),
                    'missing_values', count(*) FILTER (WHERE prediction_status='MISSING'),
                    'incompatible', count(*) FILTER (WHERE prediction_status='INCOMPATIBLE'),
                    'pending', count(*) FILTER (WHERE prediction_status='PENDING'),
                    'unknown_category', count(*) FILTER (WHERE NOT o.categories <@ %s::text[]),
                    'missing_category', count(*) FILTER (WHERE cardinality(o.categories)=0),
                    'unknown_city', count(*) FILTER (WHERE NOT o.city=ANY(%s::text[])),
                    'last_score', max(prediction_timestamp),
                    'age_seconds', extract(epoch FROM now() - max(prediction_timestamp)),
                    'oldest_unscored_at', min(o.ordered_at) FILTER (WHERE prediction_status='PENDING'),
                    'last_scoring_status', (SELECT status FROM analytics.pipeline_health
                                            WHERE component='delivery_scoring'))
                FROM analytics.dashboard_orders o LEFT JOIN analytics.delivery_predictions p USING(order_id)
                WHERE o.source_system='operational'
            """,
                (meta["categories"], meta["cities"]),
            ).fetchone()
            health.update(row[0])
            distribution = connection.execute("""
                SELECT jsonb_build_object('day',prediction_timestamp::date,'model',model_version,
                    'simulated',is_simulated,'count',count(*),'mean',avg(delay_probability),
                    'low',count(*) FILTER (WHERE risk_level='LOW'),
                    'medium',count(*) FILTER (WHERE risk_level='MEDIUM'),
                    'high',count(*) FILTER (WHERE risk_level='HIGH'),
                    'observed_count',count(*) FILTER (WHERE eligible),
                    'expected',avg(delay_probability) FILTER (WHERE eligible),
                    'observed',avg((delivered_at>promised_at)::int) FILTER (WHERE eligible))
                FROM (
                    SELECT p.*, o.is_simulated, o.delivered_at,
                           o.delivery_status='DELIVERED' AND o.delivered_at>p.prediction_timestamp AS eligible
                    FROM analytics.delivery_predictions p JOIN analytics.dashboard_orders o USING(order_id)
                    WHERE p.prediction_timestamp >= current_date - 30
                ) events GROUP BY prediction_timestamp::date, model_version, is_simulated
                ORDER BY prediction_timestamp::date DESC
            """).fetchall()
            health["distribution"] = [record[0] for record in distribution]
    except psycopg.Error as error:
        health["monitor_error"] = type(error).__name__
    return health


def risk_level(score, thresholds):
    # Strict comparisons keep tied scores together without exceeding the queue capacity.
    if score > thresholds["high"]:
        return "HIGH"
    if score > thresholds["medium"]:
        return "MEDIUM"
    return "LOW"


def score_pending(connection, model, meta):
    import numpy as np

    rows = connection.execute("""
        SELECT order_id, order_created_at, amount, currency, promised_at
        FROM analytics.delivery_predictions WHERE prediction_status='PENDING'
        ORDER BY order_id FOR UPDATE SKIP LOCKED
    """).fetchall()
    valid, invalid = [], []
    for order_id, *inputs in rows:
        values, status = creation_features(*inputs, meta["limits"])
        if values is None:
            invalid.append((status, order_id))
        else:
            valid.append((order_id, values))
    with connection.cursor() as cursor:
        cursor.executemany(
            """
            UPDATE analytics.delivery_predictions SET prediction_status=%s
            WHERE order_id=%s AND prediction_status='PENDING'
        """,
            invalid,
        )
        if valid:
            x = np.array([values for _, values in valid], dtype=object)
            probabilities = model.predict_proba(x)[:, 1]
            cursor.executemany(
                """
                UPDATE analytics.delivery_predictions
                SET delay_probability=%s, risk_level=%s, prediction_timestamp=clock_timestamp(),
                    model_version=%s, prediction_status='SCORED'
                WHERE order_id=%s AND prediction_status='PENDING'
            """,
                [
                    (float(score), risk_level(score, meta["thresholds"]), meta["version"], order_id)
                    for (order_id, _), score in zip(valid, probabilities, strict=True)
                ],
            )
    return {"status": "healthy", "scored": len(valid), "excluded": len(invalid), "version": meta["version"]}


def predict():
    config = AnalyticsConfig()
    try:
        with psycopg.connect(config.postgres_dsn, connect_timeout=5) as connection:
            ensure_predictions(connection)
            connection.commit()
            model, meta = load_model()
            result = score_pending(connection, model, meta)
    except Exception as error:
        logging.exception("Scoring unavailable. Unscored snapshots will be retried next run.")
        result = {"status": "error", "error": type(error).__name__}
    publish_monitoring_health(
        {"execution_timestamp": datetime.now(timezone.utc).isoformat(), "services": {"delivery_scoring": result}}
    )
    return result


if __name__ == "__main__":
    print(json.dumps(predict()))
