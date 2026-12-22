"""Manual training from Silver. Run with python -m ml.train in the Airflow container."""

import io
import json
import math
import tempfile
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from importlib.metadata import version

import duckdb
import joblib
import numpy as np
from sklearn.compose import ColumnTransformer
from sklearn.dummy import DummyClassifier
from sklearn.ensemble import RandomForestClassifier
from sklearn.impute import SimpleImputer
from sklearn.inspection import permutation_importance
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import (
    accuracy_score,
    auc,
    average_precision_score,
    brier_score_loss,
    confusion_matrix,
    f1_score,
    precision_recall_curve,
    precision_score,
    recall_score,
    roc_auc_score,
)
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler
from threadpoolctl import threadpool_limits

from etl.minio_storage import download_parquet_tree, get_bucket, get_minio_client, upload_json
from ml.features import FEATURES, PREFIX, features

SEED = 42
MATURITY_DAYS = 30
# A high-priority queue of 10% plus a secondary watch list of up to 20%.
CAPACITY = {"high": 0.10, "medium": 0.30}


def explore(db):
    fields = [row[0] for row in db.execute("DESCRIBE silver").fetchall()]
    missing = db.execute(
        "SELECT " + ", ".join(f"count(*)-count({name})" for name in fields) + " FROM silver"
    ).fetchone()
    summary = dict(zip(fields, missing))
    stats = db.execute("""
        SELECT count(*) AS total, count(*)-count(DISTINCT id_commande) AS duplicate_or_missing_ids,
               count(*) FILTER(WHERE livraison_en_retard) AS late_flags,
               count(*) FILTER(WHERE livraison_en_retard <> (delai_reel_jours>delai_promis_jours)) AS conflicts,
               count(*) FILTER(WHERE statut_livraison='Delivered') AS delivered,
               max(delai_reel_jours) AS max_days
        FROM silver
    """).fetchone()
    result = dict(zip([column[0] for column in db.description], stats))
    result["missing"] = summary
    if result["duplicate_or_missing_ids"]:
        raise ValueError("Silver has duplicate or missing order IDs")
    result["status_counts"] = db.execute("""
        SELECT statut_livraison, count(*), sum(livraison_en_retard::int)
        FROM silver GROUP BY 1 ORDER BY 1
    """).fetchall()
    return result


def split_data(db, as_of):
    # Leave a fixed maturity gap between cohorts so slower deliveries have time to resolve.
    gap = timedelta(days=MATURITY_DAYS)
    start = db.execute("SELECT min(date_commande) FROM silver").fetchone()[0]
    end = min(as_of - gap, db.execute("SELECT max(date_commande)+1 FROM silver").fetchone()[0])
    usable = (end - start - 2 * gap).days
    if usable < 30:
        raise ValueError("Insufficient mature order history")
    validation = start + timedelta(days=round(usable * 0.70)) + gap
    test = start + timedelta(days=round(usable * 0.85)) + 2 * gap
    windows = [(start, validation - gap, validation), (validation, test - gap, test), (test, end, as_of)]
    datasets, periods = {}, {}
    for name, (lo, hi, cutoff) in zip(("train", "validation", "test"), windows):
        rows = db.execute(
            """
            SELECT date_commande, montant_commande_usd, delai_promis_jours, livraison_en_retard
            FROM silver
            WHERE date_commande >= ? AND date_commande < ? AND date_commande + delai_reel_jours < ?
              AND statut_livraison='Delivered' AND delai_reel_jours >= 0 AND delai_promis_jours >= 0
              AND livraison_en_retard = (delai_reel_jours > delai_promis_jours)
              AND montant_commande_usd >= 0
            ORDER BY date_commande, id_commande
        """,
            [lo, hi, cutoff],
        ).fetchall()
        x = np.array([features(*row[:3]) for row in rows], dtype=object)
        y = np.array([int(row[3]) for row in rows])
        if len(np.unique(y)) != 2:
            raise ValueError(f"{name} needs both outcomes")
        datasets[name] = (x, y)
        periods[name] = dict(
            start=str(lo),
            end_exclusive=str(hi),
            known_before=str(cutoff),
            rows=len(y),
            late=int(y.sum()),
            rate=float(y.mean()),
        )
    return datasets, periods


def training_profile(db, period):
    db.execute(
        """
        CREATE TEMP TABLE cohort AS SELECT *, livraison_en_retard::int AS late FROM silver
        WHERE date_commande >= ? AND date_commande < ? AND date_commande + delai_reel_jours < ?
          AND statut_livraison='Delivered' AND delai_reel_jours >= 0 AND delai_promis_jours >= 0
          AND livraison_en_retard = (delai_reel_jours > delai_promis_jours) AND montant_commande_usd >= 0
    """,
        [period["start"], period["end_exclusive"], period["known_before"]],
    )
    profile = {}
    for field in (
        "ville_client",
        "categorie_produit",
        "delai_promis_jours",
        "isodow(date_commande)",
        "month(date_commande)",
        "floor(montant_commande_usd/100)::int",
    ):
        profile[field] = db.execute(f"""
            SELECT {field}, count(*), avg(late) FROM cohort GROUP BY 1 ORDER BY 1
        """).fetchall()
    for field in ("montant_commande_usd", "delai_promis_jours"):
        profile[field + "_quantiles"] = db.execute(f"""
            SELECT quantile_cont({field}::double, [0, .25, .5, .75, .95, 1]) FROM cohort
        """).fetchone()[0]
    return profile


def pipeline(estimator):
    prep = ColumnTransformer(
        [
            ("numeric", make_pipeline(SimpleImputer(strategy="median"), StandardScaler()), [0, 1]),
            (
                "calendar",
                make_pipeline(SimpleImputer(strategy="most_frequent"), OneHotEncoder(handle_unknown="ignore")),
                [2, 3],
            ),
        ]
    )
    return make_pipeline(prep, estimator)


def evaluate(y, prob):
    predicted = prob >= 0.5
    precision, recall, _ = precision_recall_curve(y, prob)
    # Random tie-breaking independent of the label, also for the constant baseline.
    ranking = np.lexsort((np.random.default_rng(SEED).random(len(y)), -prob))
    top = y[ranking[: math.ceil(0.10 * len(y))]]
    bins = []
    for i in range(10):
        mask = np.minimum((prob * 10).astype(int), 9) == i
        if mask.any():
            bins.append(dict(n=int(mask.sum()), expected=float(prob[mask].mean()), observed=float(y[mask].mean())))
    return dict(
        accuracy=accuracy_score(y, predicted),
        precision=precision_score(y, predicted, zero_division=0),
        recall=recall_score(y, predicted),
        f1=f1_score(y, predicted),
        roc_auc=roc_auc_score(y, prob),
        pr_auc=auc(recall, precision),
        average_precision=average_precision_score(y, prob),
        brier=brier_score_loss(y, prob),
        confusion=confusion_matrix(y, predicted, labels=[0, 1]).tolist(),
        calibration=bins,
        recall_at_10=float(top.sum() / y.sum()),
        precision_at_10=float(top.mean()),
    )


def train(db, now):
    eda = explore(db)
    data, periods = split_data(db, now.date())
    profile = training_profile(db, periods["train"])
    x_train, y_train = data["train"]
    x_val, y_val = data["validation"]
    models = {
        "dummy": DummyClassifier(strategy="prior"),
        "logistic": LogisticRegression(max_iter=500, random_state=SEED),
        "forest": RandomForestClassifier(
            n_estimators=100, max_depth=7, min_samples_leaf=60, n_jobs=1, random_state=SEED
        ),
    }
    scores, fitted, predictions = {}, {}, {}
    for name, estimator in models.items():
        fitted[name] = pipeline(estimator).fit(x_train, y_train)
        predictions[name] = fitted[name].predict_proba(x_val)[:, 1]
        scores[name] = evaluate(y_val, predictions[name])
    # Prefer logistic regression unless the forest improves both ranking and calibration.
    linear, forest = scores["logistic"], scores["forest"]
    winner = "logistic"
    if forest["brier"] < linear["brier"] and forest["recall_at_10"] > linear["recall_at_10"] + 0.005:
        winner = "forest"
    selected = scores[winner]
    useful = (
        selected["brier"] < scores["dummy"]["brier"]
        and selected["roc_auc"] >= 0.55
        and selected["recall_at_10"] >= 0.12
    )
    model = fitted[winner]
    importance = permutation_importance(model, x_val, y_val, scoring="neg_brier_score", n_repeats=5, random_state=SEED)
    thresholds = {
        name: float(np.quantile(predictions[winner], 1 - capacity, method="higher"))
        for name, capacity in CAPACITY.items()
    }
    # The test cohort is evaluated only after model and queue thresholds are frozen.
    x_test, y_test = data["test"]
    final = {name: evaluate(y_test, fitted[name].predict_proba(x_test)[:, 1]) for name in ("dummy", winner)}
    used = sum(p["rows"] for p in periods.values())
    metrics = dict(
        validation=scores,
        test=final,
        periods=periods,
        used=used,
        excluded=eda["total"] - used,
        late_rate=sum(p["late"] for p in periods.values()) / used,
        importance=dict(zip(FEATURES, importance.importances_mean.tolist())),
        eda=eda,
        training_profile=profile,
    )
    amounts = profile["montant_commande_usd_quantiles"]
    limits = dict(
        min_amount=amounts[0], max_amount=amounts[-1], promised_days=[row[0] for row in profile["delai_promis_jours"]]
    )
    metadata = dict(
        version=now.strftime("%Y%m%dT%H%M%S%fZ"),
        trained_at=now.isoformat(),
        features=FEATURES,
        estimator=winner,
        assessment="validation_signal" if useful else "experimental",
        libraries={name: version(name) for name in ("scikit-learn", "numpy", "joblib", "scipy", "duckdb")},
        limits=limits,
        thresholds=thresholds,
        capacity=CAPACITY,
        periods=periods,
        categories=[row[0] for row in profile["categorie_produit"]],
        cities=[row[0] for row in profile["ville_client"]],
        validation=selected,
        test=final[winner],
    )
    return model, metrics, metadata


def main():
    client, bucket = get_minio_client(), get_bucket()
    with tempfile.TemporaryDirectory() as directory, duckdb.connect() as db, threadpool_limits(limits=1):
        files = download_parquet_tree(client, bucket, "silver/commandes/", directory)
        db.read_parquet([str(f) for f in files]).create_view("silver")
        model, metrics, meta = train(db, datetime.now(timezone.utc))
    path = f"{PREFIX}/{meta['version']}"
    payload = io.BytesIO()
    joblib.dump(model, payload, compress=3)
    meta["sha256"] = sha256(payload.getvalue()).hexdigest()
    payload.seek(0)
    client.put_object(bucket, f"{path}/model.joblib", payload, len(payload.getvalue()))
    upload_json(client, bucket, f"{path}/metrics.json", metrics)
    upload_json(client, bucket, f"{path}/metadata.json", meta)
    # Publish the pointer last so readers always see a complete version.
    upload_json(client, bucket, f"{PREFIX}/metadata.json", meta)
    print(
        json.dumps(
            {k: metrics[k] for k in ("used", "excluded", "late_rate", "periods", "validation", "test", "importance")}
        )
    )
    print(meta["version"], meta["estimator"], meta["assessment"], meta["thresholds"])


if __name__ == "__main__":
    main()
