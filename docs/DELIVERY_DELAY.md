# Prédiction du risque de retard

[Ouvrir Predictive Delivery Analytics dans Grafana](http://localhost:3001/d/ecommerce-delivery-analytics/e-commerce-delivery-analytics)

**Usage expérimental.** Le classement apporte un gain modeste sur le test historique global. Sur les seules commandes promises à sept jours, le modèle sous-estime sensiblement le risque. L’application applique ce même délai à chaque commande. Le classement opérationnel reste à valider sur des livraisons réelles.

## Utilisation

Depuis la racine du projet, avec les services Compose démarrés et l’historique Silver chargé, lancer une seule fois l’entraînement manuel dans le conteneur Airflow.

```powershell
docker compose exec -T airflow python -m ml.train
```

Le DAG `reconciliation_pipeline` publie les données et appelle automatiquement `predict_delivery_delay`. Pour traiter manuellement les entrées déjà capturées en attente, utiliser la commande suivante.

```powershell
docker compose exec -T airflow python -m ml.predict
```

Les deux commandes utilisent la configuration MinIO et PostgreSQL du conteneur. Sur une installation existante avec une ancienne image dépourvue des bibliothèques, la construction se fait avec `docker compose build airflow` puis `docker compose up -d --no-deps airflow`. Les DAGs sont montés depuis le projet. Le nouveau calcul suit la cadence de réconciliation existante, programmée toutes les cinq minutes. La disponibilité effective dépend du temps de traitement de Spark et de la file Airflow. L’API de commande répond sans attendre le modèle.

## Du panier au score

1. FastAPI insère la commande, ses lignes et sa livraison dans une transaction PostgreSQL. Debezium envoie les événements dans Kafka. Spark les écrit dans les tables Delta Silver.
2. La tâche `sync_analytics` réutilise sa session Spark après la publication Gold. Pour les nouvelles commandes opérationnelles, elle associe les événements de création `orders` et `deliveries` via l’identifiant de commande et la transaction source. Elle ignore les mises à jour et les instantanés initiaux de Debezium. Une création incomplète attend le prochain cycle. La couverture inclut ces commandes.
3. La prédiction utilise le montant **total** en USD, le délai promis en jours, le jour de semaine et le mois UTC. Le montant est lu une fois par commande, quel que soit le nombre d’articles. La promesse de sept jours est créée quelques millisecondes après la date de commande. On accepte une tolérance de 60 secondes sur les jours entiers. Une devise différente, une durée hors domaine ou un montant hors de la plage d’apprentissage donnent `INCOMPATIBLE`. Un champ essentiel absent donne `MISSING`. Ces deux statuts ont une probabilité nulle au sens SQL (`NULL`).
4. La date effective et le statut final servent à vérifier la cible et les résultats. Ville et catégorie servent au suivi et aux filtres. Les villes de l’application observées à Casablanca sont absentes du jeu d’apprentissage. Les clients et les catégories ne sont pas répliqués à la création par le connecteur. Les paniers opérationnels peuvent couvrir plusieurs catégories, tandis que Silver historique fournit une catégorie par commande. Une jointure sur les dimensions courantes introduirait une information susceptible de changer. Le transporteur, les tentatives, les notes, les motifs de retour et les durées réelles sont écartés des entrées.
5. Le pipeline scikit-learn contient un `ColumnTransformer` pour les données numériques (imputation médiane et standardisation) et pour le calendrier (imputation du mode et encodage one-hot avec catégories inconnues ignorées). Tout est ajusté sur l’entraînement. Les mois absents de cette période sont ignorés par l’encodeur. Le même objet Joblib applique ensuite `predict_proba` pour la classe 1.
6. PostgreSQL conserve l’instantané et le résultat dans `analytics.delivery_predictions`, avec la clé globale de la projection Gold. `ON CONFLICT DO NOTHING` protège la création. `FOR UPDATE SKIP LOCKED` évite les collisions entre exécutions. Seules les lignes `PENDING` peuvent recevoir un score. Un échec laisse le lot en attente. Le connecteur utilise une liste explicite de tables `public`, excluant les écritures Analytics.
7. Le DAG `monitoring_pipeline` vérifie la disponibilité et l’intégrité de l’artefact, les erreurs du dernier calcul, la couverture, les valeurs manquantes, les dimensions inconnues, l’âge des scores et les distributions quotidiennes par origine et version. Les résultats sont publiés dans `analytics.pipeline_health` et les rapports MinIO. Une panne ML est isolée de la publication métier. L’évaluation opérationnelle utilise uniquement les livraisons effectuées après le calcul, avec comparaison à la promesse originale.

## Analyse Silver et séparation temporelle

Le 22 décembre 2026 UTC, DuckDB a lu les 12 fichiers Parquet de `silver/commandes/`. Sur 50 000 commandes distinctes, 28 162 portaient le drapeau de retard. Il concordait dans chaque cas avec la comparaison des deux durées. Les 4 007 lignes en transit, 1 806 retardées et 3 en échec ont été exclues pour éviter de considérer une livraison en cours comme terminée. Sur les 44 184 livraisons effectuées, 23 902 étaient tardives. Les entrées utilisées étaient complètes. Le motif de retour était absent sur 41 375 lignes. Aucun identifiant dupliqué.

La cible vaut 1 si la durée réelle dépasse le délai promis, 0 sinon. Le fichier indique aussi des livraisons datées dans le futur. Le calcul réserve 30 jours de maturation avant validation, test et date d’analyse pour limiter le biais en faveur des livraisons rapides. La durée maximale lue dans Silver est de 27 jours. On contrôle en plus que la date de commande augmentée de la durée réelle précède chaque coupure. L’historique ne permet pas de reconstituer l’heure exacte d’ingestion ni les révisions de promesse.

| Cohorte | Dates de création incluses en 2026 | Résultat connu avant | Commandes | Retards |
| --- | --- | --- | ---: | ---: |
| Entraînement | 1 janvier au 5 juillet | 5 août | 22 561 | 12 187 |
| Validation | 5 août au 12 septembre | 13 octobre | 4 756 | 2 507 |
| Test | 13 octobre au 21 novembre | 22 décembre | 4 781 | 2 632 |

Le total est de **32 098 commandes retenues** et **17 902 exclues**, dont 5 816 sans statut livré et 12 086 hors fenêtres. La classe retard représente 53,98 % des commandes retenues. Aucun rééquilibrage. Les montants d’apprentissage vont de 10 à 3 407,38 USD, avec une médiane de 76,26 USD. La moitié centrale va de 28,77 à 171,13 USD. Les délais promis varient de 0 à 15 jours. Les taux de retard vont de 52,46 % à 56,41 % selon les 12 catégories, de 53,00 % à 55,20 % selon le jour de semaine et de 51,72 % à 55,52 % selon le mois. Les écarts entre villes vont de 36,02 % à 73,68 %. Les effectifs par modalité et les quantiles sont dans `metrics.json`.

## Comparaison des modèles

Le seuil de classification utilisé pour la matrice de confusion est 0,5. Le budget de revue est une hypothèse de 10 % des commandes. Les égalités du classement sont départagées avec une graine fixe indépendante de la cible. La précision à 10 % mesure la part des commandes réellement tardives parmi les premières du classement. Le rappel à 10 % mesure la part de tous les retards capturée par cette sélection.

| Étape et modèle | Accuracy | Précision | Rappel | F1 | ROC-AUC | PR-AUC¹ | AP¹ | Brier ↓ | Rappel à 10 % | Précision à 10 % |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Validation · Dummy | 52,71 % | 52,71 % | 100 % | 0,690 | 0,500 | 0,764 | 0,527 | 0,2494 | 9,69 % | 51,05 % |
| Validation · logistique | 61,59 % | 63,96 % | 62,15 % | 0,630 | 0,660 | 0,664 | 0,665 | 0,2311 | 14,24 % | 75,00 % |
| Validation · forêt | 61,61 % | 58,76 % | 91,07 % | 0,714 | 0,666 | 0,667 | 0,667 | 0,2278 | 13,68 % | 72,06 % |
| Test · Dummy | 55,05 % | 55,05 % | 100 % | 0,710 | 0,500 | 0,775 | 0,551 | 0,2476 | 10,14 % | 55,74 % |
| Test · logistique | 61,77 % | 66,67 % | 61,09 % | 0,638 | 0,659 | 0,680 | 0,680 | 0,2306 | 13,83 % | 75,99 % |

¹ La PR-AUC utilise les trapèzes. Pour le Dummy à score constant, l’interpolation jusqu’au point conventionnel de précision 1 à rappel nul gonfle cette aire. La précision moyenne AP permet d’interpréter la référence à score constant, égale à la fréquence des retards.

La régression logistique est retenue en validation pour la précision et le rappel dans la file prioritaire, ainsi que sa simplicité. La forêt (100 arbres, profondeur maximale 7, 60 exemples au minimum par feuille) améliore le Brier, avec un rappel à 10 % moindre. La règle de choix exigeait un gain de plus de 0,5 point de rappel à 10 % et une baisse du Brier pour privilégier la forêt. Aucune optimisation sur le test. Le Dummy utilise les proportions d’entraînement.

Les matrices ci-dessous utilisent les lignes réel à temps / réel tardif et les colonnes prédit à temps / prédit tardif.

| Cohorte et modèle | Vrais négatifs | Faux positifs | Faux négatifs | Vrais positifs |
| --- | ---: | ---: | ---: | ---: |
| Validation Dummy | 0 | 2 249 | 0 | 2 507 |
| Validation logistique | 1 371 | 878 | 949 | 1 558 |
| Validation forêt | 647 | 1 602 | 224 | 2 283 |
| Test Dummy | 0 | 2 149 | 0 | 2 632 |
| Test logistique | 1 345 | 804 | 1 024 | 1 608 |

La permutation sur validation augmente le Brier de 0,0380 pour le délai promis. Les contributions du jour de semaine (+0,000034), du montant (−0,000017) et du mois (0) sont négligeables. Sur le test, les 600 commandes entre 50 % et 60 % de risque ont une estimation moyenne de 54,84 % pour 70,50 % de retards observés. Sur les 183 commandes promises à sept jours, le risque estimé moyen est de 53,10 %, contre 79,78 % observés. La ROC-AUC de ce sous-groupe tombe à 0,540 et le rappel à 10 % à 9,59 %. Il s’agit d’un diagnostic sur l’historique, indépendant de la démonstration technique avec le simulateur.

Les seuils de la version `20261222T022210366324Z` utilisent les quantiles de validation. **HIGH** au-dessus de 71,0988 % (9,99 % de la validation), **MEDIUM** au-dessus de 66,6520 % jusqu’au seuil HIGH et **LOW** pour les autres scores. Le budget secondaire est de 20 % supplémentaires. Les égalités restent dans la bande inférieure. LOW désigne une priorité relative. Ces parts peuvent varier sur les nouvelles commandes.

## Artefacts et fichiers

Le bucket interne contient `models/delivery_delay/20261222T022210366324Z/` avec `model.joblib`, `metrics.json` et `metadata.json`. Le pointeur `models/delivery_delay/metadata.json` est écrit en dernier. Le chargement vérifie la version, la liste d’entrées, les versions des bibliothèques et l’empreinte SHA-256 avant désérialisation. La confiance repose sur le contrôle d’écriture du bucket interne.

| Fichier | Fonction |
| --- | --- |
| `ml/features.py` · créé | Contrat commun des variables, vérification des unités et capture des créations Silver. |
| `ml/train.py` · créé | Analyse DuckDB, cohortes temporelles, comparaison, test et publication du pipeline. |
| `ml/predict.py` · créé | Lecture contrôlée du modèle, scores idempotents et suivi des résultats. |
| `tests/test_delivery_ml.py` · créé | Vérifie les entrées invalides, les seuils et le comportement sans modèle. |
| `analytics/sync_gold.py` · modifié | Réutilise la session Spark pour charger les valeurs originales après publication. |
| `dags/reconciliation_pipeline.py` · modifié | Ajoute une tâche de prédiction après la synchronisation. |
| `dags/monitoring_pipeline.py` · modifié | Intègre les mesures ML au rapport existant. |
| `Dockerfile.airflow` · modifié | Déclare explicitement scikit-learn et Joblib déjà présents dans le conteneur testé. |
| `compose.yaml` · modifié | Limite par défaut Spark Streaming à un cœur pour laisser de la mémoire à la réconciliation locale. `SPARK_STREAMING_CORES_MAX=2` rétablit le parallélisme initial. |
| `scripts/build_grafana_dashboard.py` et `grafana/dashboards/ecommerce_analytics.json` · modifiés | Six KPI, cinq graphiques ou comparaisons, table de suivi et file de commandes actives. |
| `README.md` · modifié et `docs/DELIVERY_DELAY.md` · créé | Accès à ce guide et aux résultats. |
| [delivery_delay_metrics.json](delivery_delay_metrics.json) · créé | Export des métriques et métadonnées MinIO de l’entraînement évalué, comprenant les distributions, les matrices et la calibration. |

## Vérification locale

La commande simulée `LIVE-44533443653D4623AA8B170D` contient trois lignes, pour 149,96 USD au total. La création PostgreSQL et l’événement Debezium `c` du topic `ecommerce.public.orders` ont été vérifiés. La transaction 23202 a produit dans Silver la commande (partition 1, offset 1) et sa livraison (partition 0, offset 3), avec une promesse initiale au 29 décembre 2026 à 02 h 19 UTC.

Après redémarrage de Docker Desktop, la réconciliation a repris sur les mêmes événements. Les six tâches du DAG ont réussi et le rapprochement a retourné `PASSED`. Gold a publié 50 005 commandes. La tâche ML a calculé quatre scores en six secondes, dont deux pour des commandes simulées. Toutes les probabilités sont comprises entre 52,28 % et 52,34 %, dans la bande LOW. La cinquième commande opérationnelle provenait d’un instantané initial `r`, sans création CDC vérifiable. La couverture mesurée est donc de 80 %. Une seconde exécution manuelle a traité zéro commande supplémentaire. La publication PostgreSQL `ecommerce_cdc` contient zéro table du schéma Analytics.

La commande de démonstration a été créée à 02:19:46 UTC puis évaluée à 02:50:12 UTC, soit environ 30 min 26 s avec l’interruption Docker. Grafana a renvoyé 52,33 % avec les filtres Operational, Simulated, Casablanca et Books, une seule ligne et les trois catégories du panier. Les 63 requêtes du dashboard, des variables et des alertes sont passées avec puis sans ces filtres. La comparaison prédite/observée est vide, en l’absence de livraison postérieure au score. La vérification de Grafana a porté sur son API de requêtes, la fenêtre Edge était réduite.

Le rechargement du pipeline depuis MinIO a reproduit les métriques de test. Les 33 tests automatisés ciblés ont réussi. Une transaction de vérification annulée après lecture a confirmé le traitement d’un doublon, la conservation du premier horodatage et les statuts `MISSING` et `INCOMPATIBLE`. Un chemin de modèle absent dans MinIO a donné `unavailable`. Le test unitaire de panne confirme que les scores sont différés et l’erreur est enregistrée. Le contrôle d’accès a confirmé que Grafana peut lire les prédictions et ne dispose pas du droit UPDATE.

Pour retrouver la prédiction initiale et son résultat éventuel dans PostgreSQL, utiliser la requête suivante.

```sql
SELECT o.order_reference, o.is_simulated, p.order_created_at, p.amount, p.promised_at,
       p.delay_probability, p.risk_level, p.prediction_timestamp, p.model_version,
       p.prediction_status,
       CASE WHEN o.delivery_status = 'DELIVERED' AND o.delivered_at > p.prediction_timestamp
            THEN o.delivered_at > p.promised_at END AS observed_late
FROM analytics.dashboard_orders o
LEFT JOIN analytics.delivery_predictions p USING (order_id)
WHERE o.source_system = 'operational'
ORDER BY o.ordered_at DESC
```
