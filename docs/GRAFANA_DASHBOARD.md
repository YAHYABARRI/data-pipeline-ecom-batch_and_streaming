# E-commerce Delivery Analytics

[Ouvrir le dashboard dans Grafana](http://localhost:3001/d/ecommerce-delivery-analytics/e-commerce-delivery-analytics)

Docker Compose provisionne le dashboard, la source PostgreSQL et les quatre alertes au démarrage. Le DAG `reconciliation_pipeline` publie les données Gold dans le schéma `analytics`. La première publication est nécessaire pour peupler les panels. `monitoring_pipeline` conserve ses rapports dans MinIO et publie aussi ses contrôles dans la table de santé existante dès qu’Analytics est accessible. Le compte `GRAFANA_DB_USER` lit le schéma Analytics. Configurez son mot de passe via `GRAFANA_DB_PASSWORD` dans `.env`.

## Filtres et lecture des mesures

- La période initiale couvre les 90 derniers jours en UTC. Les mesures métier suivent la date de création des commandes. Les événements de livraison suivent leur horodatage CDC et les dernières mises à jour suivent leur horodatage d’observation.
- **Data source**, **Currency**, **Product category**, **City**, **Order status**, **Carrier** et **Origin** filtrent les données. Les graphiques de flux utilisent les commandes opérationnelles. La publication, la santé et les alertes ont une portée globale. La médiane CDC tient compte de la période et des filtres opérationnels.
- **Simulated** sélectionne les commandes portant le marqueur d’idempotence du simulateur. **Non-simulated operational** sélectionne les autres commandes opérationnelles. **All** inclut aussi les lignes d’origine inconnue, dont l’historique. Les filtres par ville, statut ou transporteur excluent les valeurs inconnues lorsque l’on sélectionne une valeur précise.
- Le montant brut est affiché dans la devise sélectionnée avec deux décimales. Il inclut les commandes annulées. Les encaissements, remboursements et conversions de devises sont indisponibles dans cette projection.
- Une commande qui contient plusieurs catégories peut apparaître dans plusieurs barres. Les montants et KPI globaux utilisent toujours une ligne par commande. Les retours sont rattachés à la commande et attribués à ses catégories connues.

## Formules

| KPI | Calcul |
| --- | --- |
| Total Orders | Nombre d’identifiants de commande uniques dans la cohorte. |
| Total Order Value | Somme des montants bruts connus dans la devise sélectionnée. |
| Delivered Orders | Nombre de commandes dont la dernière livraison est `DELIVERED`. |
| Active Deliveries | Nombre de commandes dont le dernier statut de livraison est `PENDING`, `ASSIGNED`, `SHIPPED`, `OUT_FOR_DELIVERY`, `IN_TRANSIT` ou `DELAYED`. |
| Late Delivery Rate | Livraisons tardives ÷ livraisons effectuées dont la ponctualité est connue. |
| Average Delivery Time | Moyenne des durées connues des livraisons effectuées. L’historique d’origine est exprimé en jours entiers et converti en heures. |
| Return Rate | Commandes avec au moins une demande de retour ÷ commandes de la cohorte. |
| Orders Per Minute | Commandes opérationnelles publiées ÷ minutes écoulées sur une fenêtre glissante de 15 minutes maximum qui se termine à la dernière publication et respecte le filtre de dates. |
| Delivery Success Rate | Livraisons effectuées ÷ livraisons terminées (`DELIVERED`, `FAILED`, `RETURNED`). |
| Total Returns | Somme des demandes de retour. Plusieurs demandes peuvent appartenir à la même commande. |

La variation relative vaut `(valeur actuelle − valeur précédente) / abs(valeur précédente)`. La comparaison porte sur la période contiguë précédente de même durée. Un dénominateur nul ou une période précédente sans mesure laisse la variation indisponible. Les courbes des cartes montrent les valeurs cumulées dans leur fenêtre.

Les panels se rafraîchissent toutes les **30 secondes**. La synchronisation Airflow est programmée toutes les **5 minutes** par défaut. La publication intervient quand le DAG a terminé la synchronisation, avec un retard possible lorsque les exécutions s’accumulent. Les graphiques de débit court cessent d’afficher une valeur lorsque la dernière publication a plus de 15 minutes. La médiane CDC mesure le délai entre l’événement de livraison PostgreSQL et son traitement par Spark pour les événements disposant de deux horodatages. L’âge de publication inclut l’attente côté Analytics.

Les catégories et le statut de commande dépendent de la couverture source. L’historique ne contient pas l’horodatage de demande de retour. **Returns Over Time** groupe donc par date de commande. **Latest Order Events** affiche la dernière mise à jour connue par commande. **Delivery Status Updates** compte les transitions CDC uniques.

## SQL et provisioning

Les requêtes exécutées, avec les macros et variables de Grafana, sont enregistrées dans le champ `targets[].rawSql` de [ecommerce_analytics.json](../grafana/dashboards/ecommerce_analytics.json). Le [générateur Python](../scripts/build_grafana_dashboard.py) regroupe les filtres, les définitions des KPI et les requêtes de variables. Pour extraire le SQL des panels depuis la racine du projet avec PowerShell :

```powershell
$dashboard = Get-Content -Raw -Encoding UTF8 .\grafana\dashboards\ecommerce_analytics.json | ConvertFrom-Json
foreach ($panel in $dashboard.panels) {
    foreach ($query in $panel.targets) {
        Write-Output "-- $($panel.title) [$($query.refId)]"
        Write-Output $query.rawSql
    }
}
```

| Relation Analytics | Contenu et clé |
| --- | --- |
| `dashboard_orders` | Projection Gold avec une ligne par `order_id`. La livraison la plus récente et les retours agrégés sont rattachés avant publication. Les catégories opérationnelles sont dédupliquées dans un tableau. |
| `dashboard_delivery_events` | Projection Gold avec une ligne par `event_id`. Les transitions et la latence utilisent cette table. |
| `pipeline_health` | Dernière observation par `component`, dernier succès de publication et configuration des seuils. |

Les agrégats Analytics existants restent alimentés. Les tables de détail utilisent des clés primaires et des index sur les dates interrogées. La synchronisation charge des tables temporaires puis publie les changements dans une transaction. Les horodatages de succès proviennent de cette publication.

Les quatre requêtes d’alerte figurent dans [alerts.yaml](../grafana/provisioning/alerting/alerts.yaml). Grafana les évalue chaque minute. Les réglages de `.env` sont chargés par le conteneur Airflow et publiés lors de la prochaine synchronisation réussie après sa recréation.

| Alerte | Condition par défaut | Variables |
| --- | --- | --- |
| Retards élevés | Plus de 15 % parmi au moins 20 livraisons effectuées avec ponctualité connue sur 7 jours, pendant 5 min. | `GRAFANA_ALERT_LATE_RATE`, `GRAFANA_ALERT_MIN_DELIVERED` |
| Livraison active hors délai | Plus de 0 livraison opérationnelle active au-delà de sa date promise, pendant 5 min. | `GRAFANA_ALERT_OVERDUE_COUNT` |
| Publication obsolète | Dernier succès remontant à plus de 15 min ou absence de première publication. | `GRAFANA_ALERT_STALE_MINUTES` |
| Service critique indisponible | Plus de 0 panne constatée lors de contrôles récents, pendant 2 min. Zéro requête Spark active est traité comme un état `Idle` vérifié. | `GRAFANA_ALERT_CRITICAL_COUNT`, `GRAFANA_ALERT_STALE_MINUTES` |

Un état de service absent reste **Unknown** et un rapport ancien devient **Stale**. PostgreSQL et Kafka sont sondés par connexion TCP. Debezium vérifie le connecteur et ses tâches. Spark vérifie le nombre de requêtes actives et Airflow son endpoint de santé. MinIO vérifie l’accès au bucket. La qualité exploite les contrôles de présence, de clés, de doublons et de valeurs non mappées. Les rapprochements applicatifs restent visibles séparément. Les notifications par e-mail nécessitent un canal de contact Grafana et un serveur SMTP configurés.

## Fichiers

| Changement | Fichiers |
| --- | --- |
| Créés | `analytics/dashboard.py`, `reconciliation/dashboard_gold.py`, `scripts/build_grafana_dashboard.py`, `docs/GRAFANA_DASHBOARD.md`, `docs/grafana-dashboard.jpeg` |
| Modifiés | `.env.example`, `compose.yaml`, `README.md`, `analytics/sync_gold.py`, `dags/monitoring_pipeline.py`, `reconciliation/gold_aggregations.py`, `tests/test_analytics.py`, `grafana/dashboards/ecommerce_analytics.json` |
| Renommés et mis à jour | `grafana/provisioning/datasources/postgres.yaml` → `datasource.yaml`, `grafana/provisioning/alerting/alert-rules.yaml` → `alerts.yaml` |
| Supprimé | `grafana/dashboards/pipeline_health.json`, dont les mesures sont intégrées au dashboard principal. |

Après modification de `scripts/build_grafana_dashboard.py`, régénérez le JSON avec `python scripts/build_grafana_dashboard.py`. Le fournisseur de dashboards existant charge ce fichier depuis le volume Grafana. [Variables PostgreSQL](https://grafana.com/docs/grafana/latest/datasources/postgres/template-variables/), [panneaux Stat](https://grafana.com/docs/grafana/latest/visualizations/panels-visualizations/visualizations/stat/), [provisioning des alertes](https://grafana.com/docs/grafana/latest/alerting/set-up/provision-alerting-resources/file-provisioning/)

## Validation locale du 22 décembre 2026

- La première publication a chargé 50 003 commandes distinctes et 3 événements de livraison. Le compte `grafana_reader` a `SELECT` sur la projection et aucun droit `INSERT`.
- Les 50 requêtes des panels, variables et alertes se sont exécutées sans erreur SQL via Grafana. Les contrôles sont passés sur un schéma vide, puis avec les données publiées.
- La page ouverte dans Edge a affiché 12 186 commandes sur 90 jours, pour un montant brut de 2 203 343,41 USD, ainsi que 10 790 livraisons effectuées et 428 actives. Un recalcul PostgreSQL a confirmé ces valeurs, avec 54,55 % de retards, 197,88 heures de délai moyen et 17,32 % de commandes avec retour.
- Le sélecteur **Operational** dans Edge a réduit le compte aux 3 commandes opérationnelles déjà publiées. Les requêtes filtrées simultanément sur source opérationnelle, Casablanca, Beauty, `CREATED` et origine non simulée ont confirmé ce compte sans erreur SQL.
- Les alertes de taux de retard élevé et de fraîcheur se sont déclenchées. L’alerte de livraison active hors délai est restée inactive. Le contrôle de service a signalé l’absence de données récentes pendant la reprise.
- Après redémarrage, le dashboard était toujours marqué comme provisionné et l’ancienne URL du dashboard de santé retournait HTTP 404.
- 30 tests Python du projet sont passés. Ruff a validé les fichiers Python modifiés.

[Capture réelle de la vue exécutive dans Edge](grafana-dashboard.jpeg)
