"""Source fields, French lakehouse names, and Silver data types."""

COLUMN_DEFINITIONS = (
    ("order_id", "id_commande", "VARCHAR", False),
    ("order_date", "date_commande", "DATE", False),
    ("customer_id", "id_client", "VARCHAR", False),
    ("customer_segment", "segment_client", "VARCHAR", False),
    ("customer_city", "ville_client", "VARCHAR", False),
    ("customer_country", "pays_client", "VARCHAR", False),
    ("warehouse_id", "id_entrepot", "VARCHAR", False),
    ("warehouse_city", "ville_entrepot", "VARCHAR", False),
    ("product_category", "categorie_produit", "VARCHAR", False),
    ("product_weight_kg", "poids_produit_kg", "DECIMAL(12,2)", False),
    ("order_value_usd", "montant_commande_usd", "DECIMAL(16,2)", False),
    ("shipping_method", "mode_expedition", "VARCHAR", False),
    ("carrier", "transporteur", "VARCHAR", False),
    ("distance_km", "distance_km", "DECIMAL(12,2)", False),
    ("promised_delivery_days", "delai_promis_jours", "INTEGER", False),
    ("actual_delivery_days", "delai_reel_jours", "INTEGER", False),
    ("delivery_status", "statut_livraison", "VARCHAR", False),
    ("late_delivery", "livraison_en_retard", "BOOLEAN", False),
    ("delivery_delay_days", "retard_jours", "INTEGER", False),
    ("shipping_cost_usd", "cout_livraison_usd", "DECIMAL(16,2)", False),
    ("package_size", "taille_colis", "VARCHAR", False),
    ("payment_method", "mode_paiement", "VARCHAR", False),
    ("order_priority", "priorite_commande", "VARCHAR", False),
    ("weather_condition", "conditions_meteo", "VARCHAR", False),
    ("customer_rating", "note_client", "SMALLINT", False),
    ("return_requested", "retour_demande", "BOOLEAN", False),
    ("return_reason", "motif_retour", "VARCHAR", True),
    ("delivery_attempts", "nb_tentatives_livraison", "SMALLINT", False),
    ("warehouse_processing_hours", "heures_preparation_entrepot", "DECIMAL(12,2)", False),
    ("tracking_status", "statut_suivi", "VARCHAR", False),
)

SOURCE_COLUMNS = tuple(source for source, _, _, _ in COLUMN_DEFINITIONS)
FRENCH_COLUMNS = tuple(french for _, french, _, _ in COLUMN_DEFINITIONS)
OPTIONAL_COLUMNS = frozenset(french for _, french, _, optional in COLUMN_DEFINITIONS if optional)
