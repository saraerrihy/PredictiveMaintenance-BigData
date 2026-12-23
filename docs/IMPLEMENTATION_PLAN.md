# Plan d'implémentation

Ce plan part de l'état décrit dans [PROJECT_AUDIT.md](./PROJECT_AUDIT.md).
Les priorités tiennent compte des dépendances réelles et visent à garder
exécutable le socle local existant.

## Ordre de réalisation

| Priorité | Tâche | Dépendances | Critères de sortie |
|---|---|---|---|
| P0 | Finaliser l'ingestion Kafka Connect et valider l'ETL sur petit échantillon | Broker/Connect Compose et pipeline existant | Kafka KRaft/Connect sains, rejeu contrôlé de données réelles et consommation/dead-letter vérifiées; exécuter le DAG sur un fixture borné sans déclencher le CSV complet. |
| P0 | Rendre le pipeline Bronze → Silver → Gold sûr et reproductible | Aucune | Bronze append-only avec provenance, schéma explicite, déduplication/typage documentés, validation GX exécutée avant publication Silver et tests de non-régression sur un petit échantillon. |
| P1 | Construire les analytics métier Spark SQL à partir de Gold | P0 ETL | Tables et requêtes versionnées, résultat par période/capteur, API ou source dashboard branchée à Gold; résultats testés sur les données du dataset. |
| P1 | Ajouter un entraînement Spark MLlib adapté aux données non annotées | Silver/Gold et features définies | Modèle non supervisé ou autre approche justifiée, séparation/reproductibilité, métriques honnêtes, persistance/rechargement et prédictions intégrées; aucune affirmation de panne future sans labels. |
| P1 | Intégrer le tracking MLflow | Entraînement reproductible | Tracking local persistant, paramètres et métriques enregistrés, artefact modèle consultable et vérification depuis l'interface/API MLflow. |
| P1 | Étendre l'orchestration de bout en bout par Airflow | P0 ingestion, ETL, analytics, MLflow | DAG actuel ingestion → ETL/qualité; compléter ensuite analytics → entraînement/tracking, puis valider les reprises, logs et run borné de bout en bout. |
| P2 | Brancher le dashboard actuel sur les résultats Gold et ML | Analytics et API | Les vues affichent des résultats calculés depuis Gold/modèle; états d'erreur explicites et validation fonctionnelle par navigateur. |
| P2 | Ajouter le monitoring technique Grafana si une source de métriques utile est exposée | Services stables et métriques disponibles | Datasource réelle, dashboard importable et health/flux/performance reliés aux services. Éviter les panels statiques ou des métriques inventées. |
| P2 | Compléter gouvernance, sécurité, catalogue et rétention | Schémas/provenance stabilisés | Premiers documents créés; restent à stabiliser le schéma/provenance, définir une durée de rétention avec le responsable de données et implémenter les protections d'accès adaptées au déploiement. |
| P3 | Finaliser les livrables de démonstration académique | Chaîne intégrée et mesures réelles | README exact, diagramme Kappa/Medallion, procédure reproductible, résultats ML issus d'une exécution réelle; trames rapport 15–20 pages, soutenance 10–15 diapositives et fiche de contribution sans inventer de contenu ou de résultats. |
| P3 | Validation complète et revue finale | Toutes les tâches précédentes | Tests unitaires et d'intégration, Compose, Kafka, Delta/GX, Spark SQL, MLlib, Airflow/MLflow, API et interface; écarts résiduels explicitement consignés. |

## Règles d'exécution

1. Préserver les modifications existantes et le CSV local; ne pas ajouter les
   données brutes, modèles entraînés ou secrets au dépôt.
2. Mettre à jour ce plan et l'audit à mesure que chaque exigence est réellement
   implémentée et vérifiée.
3. Garder les services optionnels raisonnables pour un poste local; définir des
   healthchecks et volumes persistants utiles.
4. Mesurer les modèles sur les données et hypothèses disponibles. Sans labels
   de panne fiables, rapporter uniquement des métriques non supervisées et des
   limites explicites.
5. Ne pas déclarer une validation réussie sans commande exécutée et résultat
   observé.

## Avancement de l'implémentation

- **Terminé et vérifié en exécution réelle (2026-12-22) :** la chaîne complète
  Kafka → archive JSONL → Spark Bronze/Silver/Gold → Great Expectations →
  Spark SQL (4 tables Gold) → Spark MLlib KMeans → MLflow → Airflow a été
  exécutée sur les 5000 événements archivés. Le DAG `metropt_spark_batch_etl`
  s'est terminé `success` sur ses tâches ; 18 attentes GX passent (dont les
  nouveaux contrôles `gold_duty_cycle`).
- **Terminé — export BI Superset :** ajout de `backend/processing/export_bi.py`
  (snapshots Delta Gold actifs → base SQLite `data/analytics/gold_bi.db`) et
  d'une tâche DAG `export_gold_to_superset`. Superset est configuré (base
  `MetroPT Gold BI`, datasets et charts).
- **Terminé — authentification API optionnelle :** middleware `enforce_optional_api_auth`
  activé uniquement si `API_AUTH_TOKEN` est défini (routes publiques
  health/metrics/docs). 5 tests unitaires associés.
- **Terminé — cohérence & tests :** topic par défaut aligné sur
  `metropt.telemetry.raw`; couverture GX `gold_duty_cycle`; **50 tests backend**
  passent dans le conteneur (`pytest backend/tests`), build Vite frontend OK.
- **Validé en runtime réel :** backend, MLflow, Prometheus, Grafana, Superset,
  Kafka, Kafka Connect, Airflow webserver/scheduler actifs et sains.
- **Terminé (2026-12-23) — gouvernance, sécurité, catalogue, rétention :**
  politique versionnée `docs/retention-policy.json` + outil `backend/governance/retention.py`
  (plan par défaut, `execute --confirm` avec audit JSONL, purge des alertes résolues);
  Basic auth REST Kafka Connect (Compose + `register_file_source.py`);
  catalogue `docs/metadata_catalog.json` + endpoints `/api/governance/retention`,
  `/api/governance/retention/plan`, `/api/governance/catalog`; contrôle
  `backend/governance/compliance_check.py` (`compliant: true`); **68 tests backend** OK.
- **Reste à faire :** livrables académiques (rapport, soutenance), validation
  runtime de Kafka Connect avec Basic auth (reconstruction de l'image/redémarrage),
  et validation des durées de rétention par le responsable de données.

## Avancement initial de l'implémentation

- **Terminé :** le code ne publie plus Silver/Gold lorsque les attentes Great
  Expectations échouent; deux tests unitaires couvrent succès et échec. La
  validation GX sur un vrai Spark reste à faire.
- **Terminé pour un échantillon :** Compose déploie Kafka KRaft et Kafka
  Connect; le connecteur FileStream et le consommateur backend ont archivé
  trois lignes MetroPT réelles en JSONL. Le connecteur temporaire et son topic
  de test ont été supprimés; l'enregistrement de sources reste manuel.
- **Terminé côté orchestration, non validé en exécution :** le DAG Airflow
  archive Kafka puis lance l'ETL Spark; l'image reconstruite inclut les
  dépendances et le DAG se charge sans erreur. Il reste en pause et n'a pas été
  exécuté pour éviter de déclencher le fallback sur le CSV complet.
- **Terminé côté documentation initiale :** diagramme d'architecture,
  catalogue de données et état de gouvernance/confidentialité ajoutés et liés
  depuis le README.
- **Terminé — Analytics Gold Spark SQL & lecteur Delta léger :** ajout de
  `backend/processing/analytics_sql.py` (`gold`, `gold_hourly`,
  `gold_sensor_summary`, `gold_duty_cycle`), intégration dans
  `backend/processing/spark_etl.py` avec contrôles GX additionnels, et lecteur
  Delta Lake sans JVM (`backend/processing/delta_reader.py`, PyArrow). Les 4
  requêtes Spark SQL ont été exécutées réellement sur 200 lignes MetroPT
  (`daily: 1`, `hourly: 1`, `summary: 17`, `duty: 1`).
- **Terminé — Branchement API & dashboard React :** nouveaux endpoints
  `GET /api/analytics/gold`, `GET /api/analytics/quality` et
  `GET /api/model/spark-mllib/predictions`, plus la nouvelle vue **Lakehouse**
  dans `frontend/src/App.jsx` (build Vite validé).
- **Terminé — Provenance, monitoring étendu & profils optionnels :** script
  `backend/ingestion/dataset_provenance.py` exécuté sur le CSV local (empreinte
  préfixe SHA-256 documentée), nouvelles jauges Prometheus `pm_*` et panneaux
  Grafana, services optionnels `kafka-exporter` (`--profile monitoring-full`)
  et **Apache Superset** (`--profile bi`) dans `docker-compose.yml`.
- **Tests validés :** 41/41 tests unitaires passent (`unittest discover`),
  `npm --prefix frontend run build` réussi, YAML Compose et JSON Grafana valides.
- **Reste à exécuter côté runtime :** démarrer la stack Docker Compose pour
  déclencher un run Airflow complet (ingestion Kafka → Spark/Delta/GX →
  MLlib → MLflow) sur un échantillon borné puis, si souhaité, sur les 1,65 Go
  complets; valider Superset/Kafka Exporter avec leurs profils et durcir les
  accès/secrets en cas de déploiement hors poste local.
