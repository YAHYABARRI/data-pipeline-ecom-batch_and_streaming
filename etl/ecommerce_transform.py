from __future__ import annotations

from pathlib import Path
from typing import Any

import duckdb

from etl.ecommerce_schema import COLUMN_DEFINITIONS, FRENCH_COLUMNS, OPTIONAL_COLUMNS


def _identifier(value: str) -> str:
    return '"' + value.replace('"', '""') + '"'


def _literal(value: str | Path) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def _typed_expression(source: str, target: str, data_type: str) -> str:
    raw = f"NULLIF(TRIM(CAST({_identifier(source)} AS VARCHAR)), '')"
    if data_type == "VARCHAR":
        if source == "return_reason":
            raw = f"CASE WHEN LOWER({raw}) IN ('none', 'null', 'n/a') THEN NULL ELSE {raw} END"
        return f"{raw} AS {_identifier(target)}"
    if data_type == "BOOLEAN":
        expression = f"CASE LOWER({raw}) WHEN 'yes' THEN TRUE WHEN 'no' THEN FALSE END"
        return f"{expression} AS {_identifier(target)}"
    return f"TRY_CAST({raw} AS {data_type}) AS {_identifier(target)}"


def _validity_conditions() -> list[str]:
    conditions = [
        f"{_identifier(column)} IS NOT NULL"
        for column in FRENCH_COLUMNS
        if column not in OPTIONAL_COLUMNS
    ]
    conditions.extend([
        '"poids_produit_kg" >= 0',
        '"montant_commande_usd" >= 0',
        '"distance_km" >= 0',
        '"delai_promis_jours" >= 0',
        '"delai_reel_jours" >= 0',
        '"cout_livraison_usd" >= 0',
        '"note_client" BETWEEN 1 AND 5',
        '"nb_tentatives_livraison" > 0',
        '"heures_preparation_entrepot" >= 0',
    ])
    return conditions


def _rejection_reason() -> str:
    labels = [column for column in FRENCH_COLUMNS if column not in OPTIONAL_COLUMNS]
    missing_reasons = [
        f"CASE WHEN {_identifier(column)} IS NULL THEN 'Champ invalide: {column}' END"
        for column in labels
    ]
    range_reasons = [
        "CASE WHEN \"poids_produit_kg\" < 0 THEN 'poids_produit_kg negatif' END",
        "CASE WHEN \"montant_commande_usd\" < 0 THEN 'montant_commande_usd negatif' END",
        "CASE WHEN \"distance_km\" < 0 THEN 'distance_km negative' END",
        "CASE WHEN \"delai_promis_jours\" < 0 THEN 'delai_promis_jours negatif' END",
        "CASE WHEN \"delai_reel_jours\" < 0 THEN 'delai_reel_jours negatif' END",
        "CASE WHEN \"cout_livraison_usd\" < 0 THEN 'cout_livraison_usd negatif' END",
        "CASE WHEN \"note_client\" NOT BETWEEN 1 AND 5 THEN 'note_client hors limites' END",
        "CASE WHEN \"nb_tentatives_livraison\" <= 0 THEN 'nb_tentatives_livraison invalide' END",
        "CASE WHEN \"heures_preparation_entrepot\" < 0 THEN 'heures_preparation_entrepot negative' END",
    ]
    return "CONCAT_WS('; ', " + ", ".join(missing_reasons + range_reasons) + ")"


def build_silver(csv_path: str | Path, silver_dir: str | Path,
                 rejects_path: str | Path, source_sha256: str) -> dict[str, Any]:
    silver_dir = Path(silver_dir)
    rejects_path = Path(rejects_path)
    silver_dir.mkdir(parents=True, exist_ok=True)

    connection = duckdb.connect()
    try:
        connection.execute(
            "CREATE TEMP TABLE raw_csv AS "
            "SELECT * FROM read_csv(?, header=true, all_varchar=true)",
            [str(Path(csv_path).resolve())],
        )
        expressions = ",\n".join(
            _typed_expression(source, target, data_type)
            for source, target, data_type, _ in COLUMN_DEFINITIONS
        )
        connection.execute(
            f"""CREATE TEMP TABLE typed_orders AS
                SELECT DISTINCT {expressions},
                       STRFTIME(TRY_CAST(order_date AS DATE), '%Y-%m') AS annee_mois
                FROM raw_csv"""
        )

        conditions = _validity_conditions()
        valid_where = " AND ".join(f"({condition})" for condition in conditions)
        total_rows = connection.execute("SELECT COUNT(*) FROM typed_orders").fetchone()[0]
        valid_rows = connection.execute(
            f"SELECT COUNT(*) FROM typed_orders WHERE {valid_where}"
        ).fetchone()[0]
        invalid_rows = total_rows - valid_rows
        if total_rows and not valid_rows:
            raise ValueError("No valid rows available for the Silver layer")

        source_hash = f"'{source_sha256}' AS empreinte_source"
        if valid_rows:
            connection.execute(
                f"""COPY (
                    SELECT *, {source_hash} FROM typed_orders WHERE {valid_where}
                ) TO {_literal(silver_dir)}
                (FORMAT PARQUET, PARTITION_BY (annee_mois), COMPRESSION ZSTD)"""
            )

        if invalid_rows:
            rejects_path.parent.mkdir(parents=True, exist_ok=True)
            connection.execute(
                f"""COPY (
                    SELECT *, {source_hash}, {_rejection_reason()} AS raison_rejet
                    FROM typed_orders WHERE NOT ({valid_where})
                ) TO {_literal(rejects_path)}
                (FORMAT PARQUET, COMPRESSION ZSTD)"""
            )
    finally:
        connection.close()

    return {
        "rows_seen": total_rows,
        "valid_rows": valid_rows,
        "invalid_rows": invalid_rows,
        "silver_dir": silver_dir,
        "rejects_path": rejects_path if invalid_rows else None,
    }


def build_daily_gold(silver_dir: str | Path, output_path: str | Path) -> int:
    silver_dir = Path(silver_dir)
    output_path = Path(output_path)
    parquet_glob = Path(silver_dir.as_posix(), "**", "*.parquet")
    if not list(silver_dir.rglob("*.parquet")):
        return 0
    output_path.parent.mkdir(parents=True, exist_ok=True)

    connection = duckdb.connect()
    try:
        connection.execute(
            f"""COPY (
                SELECT date_commande,
                       COUNT(*) AS nombre_commandes,
                       COUNT(*) FILTER (WHERE statut_livraison = 'Delivered') AS commandes_livrees,
                       COUNT(*) FILTER (WHERE livraison_en_retard) AS commandes_en_retard,
                       COUNT(*) FILTER (WHERE retour_demande) AS retours_demandes,
                       ROUND(AVG(livraison_en_retard::INTEGER), 4) AS taux_retard,
                       ROUND(AVG(delai_reel_jours), 2) AS delai_moyen_jours,
                       ROUND(SUM(montant_commande_usd), 2) AS montant_total_usd,
                       ROUND(SUM(cout_livraison_usd), 2) AS cout_total_livraison_usd
                FROM read_parquet({_literal(parquet_glob)}, hive_partitioning=true)
                GROUP BY date_commande
                ORDER BY date_commande
            ) TO {_literal(output_path)} (FORMAT PARQUET, COMPRESSION ZSTD)"""
        )
        return connection.execute(
            f"SELECT COUNT(*) FROM read_parquet({_literal(output_path)})"
        ).fetchone()[0]
    finally:
        connection.close()
