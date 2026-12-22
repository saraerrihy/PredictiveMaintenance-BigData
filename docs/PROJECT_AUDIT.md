# Audit du projet PredictiveMaintenance-BigData

Date de l'audit : 2026-12-21

Cet audit décrit l'état observé du dépôt et des services locaux. Une dépendance
installée ou un fichier présent ne suffit pas à qualifier une fonctionnalité de
terminée. Les vérifications d'exécution sont détaillées après la matrice.

## Matrice de conformité

| Exigence | État actuel | Fichiers concernés | Travail restant |
|---|---|---|---|
| Données MetroPT-3 présentes | PARTIELLEMENT IMPLÉMENTÉ | `data/raw/dataset_train.csv`, `README.md` | Le CSV local existe (environ 1,65 Go) et contient des champs de télémétrie MetroPT. Le dépôt ne fournit ni preuve de provenance, ni procédure d'importation/téléchargement vérifiée, ni description complète des données. Le fichier est exclu de Git. |
| Architecture Kappa et rejeu | PARTIELLEMENT IMPLÉMENTÉ | `backend/ingestion/kafka_producer.py`, `backend/ingestion/kafka_consumer.py`, `backend/processing/spark_etl.py`, `airflow/dags/metropt_spark_etl.py` | Kafka et le rejeu historique sont déployés; le DAG archive Kafka avant l'ETL et conserve le fallback CSV. Le traitement complet de 1,65 Go et une exécution ETL réelle restent à valider. |
| Technologie d'ingestion Kafka Connect, Debezium ou NiFi | PARTIELLEMENT IMPLÉMENTÉ | `docker-compose.yml`, `backend/ingestion/register_file_source.py`, `backend/ingestion/stage_csv.py` | Kafka Connect et son connecteur FileStream intégré sont déployés. Un connecteur temporaire a publié un échantillon de 3 lignes MetroPT; il a été supprimé après le test et aucun connecteur n'est enregistré par défaut. FileStream reste un connecteur de démonstration; le rejeu complet n'a pas été exécuté. |
| Topics, consommation, erreurs et offsets Kafka | PARTIELLEMENT IMPLÉMENTÉ | `backend/ingestion/kafka_producer.py`, `backend/ingestion/kafka_consumer.py`, `backend/ingestion/kafka_config.py`, `backend/ingestion/archive.py`, `docker-compose.yml` | Le broker KRaft, la normalisation CSV/JSON, les dead-letters, l'écriture durable et les offsets manuels sont intégrés. Un test réel a consommé 4 messages (en-tête inclus), archivé 3 événements avec 0 invalide. Le topic de smoke test a été supprimé; reprises et rejeu complet restent à valider. |
| Lakehouse Delta Bronze | PARTIELLEMENT IMPLÉMENTÉ | `backend/processing/spark_etl.py` | Une couche Delta conserve les colonnes brutes avec source et horodatage d'ingestion. Elle est réécrite en mode `overwrite`, ce qui ne conserve pas l'historique des exécutions. Le traitement réel n'a pas été exécuté pendant cet audit. |
| Nettoyage, schéma et déduplication Silver | PARTIELLEMENT IMPLÉMENTÉ | `backend/processing/spark_etl.py` | Les timestamps sont convertis, les capteurs sont castés, les timestamps invalides sont écartés et les doublons `event_id` sont traités pour les archives Kafka. Les doublons de timestamps sont seulement mesurés; le schéma n'est pas contractuel. |
| Great Expectations | PARTIELLEMENT IMPLÉMENTÉ | `backend/processing/spark_etl.py`, `backend/tests/test_model_config.py`, `requirements.txt` | Les attentes GX sont définies pour Silver et Gold. Un garde de publication conserve Bronze mais n'écrit plus Silver/Gold si la validation échoue; deux tests unitaires vérifient l'ordre d'écriture. L'exécution réelle de GX sur Spark n'a pas été validée ici. |
| Gold et analytics Spark SQL | PARTIELLEMENT IMPLÉMENTÉ | `backend/processing/spark_etl.py` | Gold contient des agrégats journaliers calculés avec Spark DataFrame API. Il manque un modèle analytique métier exploitable (équipement/période/événements) et des requêtes Spark SQL démontrées. |
| Machine Learning et prédictions d'anomalies | PARTIELLEMENT IMPLÉMENTÉ | `backend/ml/pipeline.py`, `backend/ml/train.py`, `backend/api/main.py` | Un Isolation Forest scikit-learn peut être entraîné et utilisé par l'API. Il n'y a pas de labels fiables ni de preuve de prédiction de panne future; aucune métrique d'évaluation issue de données annotées n'est disponible. |
| Exigence Spark MLlib | NON IMPLÉMENTÉ | `backend/ml/`, `requirements.txt` | Aucun entraînement, test, sauvegarde ou chargement de modèle Spark MLlib n'a été trouvé. Ajouter un modèle non supervisé justifié par l'absence de labels, une évaluation honnête et une intégration dans le pipeline. |
| Airflow | PARTIELLEMENT IMPLÉMENTÉ | `airflow/dags/metropt_spark_etl.py`, `airflow/Dockerfile`, `docker-compose.yml` | Le DAG `metropt_spark_batch_etl` contient maintenant une tâche d'archivage Kafka suivie d'une tâche Spark batch, avec deux reprises configurées pour l'ETL. Il est chargé sans erreur et ses deux tâches sont listées. L'exécution du DAG n'a pas été lancée (le fallback lit le CSV complet); analytics/MLflow restent absents et le DAG est en pause. |
| MLflow | NON IMPLÉMENTÉ | `docker-compose.yml`, `requirements.txt`, `backend/ml/` | Aucun serveur, tracking d'expériences ou enregistrement de paramètres, métriques et modèles n'existe dans le workflow. |
| API backend | COMPLET ET TESTÉ | `backend/api/main.py`, `backend/api/schemas.py`, `backend/tests/` | API FastAPI avec santé, dashboard, alertes, statuts persistés et rapports. Les tests backend passent et les endpoints principaux ont répondu en local. L'authentification n'est pas implémentée. |
| Dashboard métier | PARTIELLEMENT IMPLÉMENTÉ | `frontend/src/App.jsx`, `frontend/src/styles.css`, `frontend/nginx.conf` | L'application React affiche des données de l'API, tendances, anomalies, statuts et rapports. Build et réponse HTTP validés; aucune validation navigateur automatisée n'a été faite dans cet audit. Pas de Superset configuré. |
| Monitoring technique Grafana | NON IMPLÉMENTÉ | `docker-compose.yml`, `dashboards/` | Le dossier `dashboards/` est vide; aucun Grafana, datasource, métrique applicative ou alerte technique n'est configuré. |
| Docker Compose et communications locales | PARTIELLEMENT IMPLÉMENTÉ | `docker-compose.yml`, `backend/Dockerfile`, `airflow/Dockerfile`, `Dockerfile.frontend` | Backend, frontend, PostgreSQL, Airflow, Kafka KRaft et Kafka Connect démarrent; l'API est saine et les flux Connect → Kafka → consommateur backend ont été testés sur un échantillon. MLflow et monitoring manquent; les secrets PostgreSQL sont des valeurs de développement dans le Compose. |
| Catalogue, schéma et provenance | PARTIELLEMENT IMPLÉMENTÉ | `docs/DATA_CATALOG.md`, `backend/telemetry.py`, `backend/processing/spark_etl.py` | Un dictionnaire de colonnes, les couches Delta et les limites de provenance sont documentés. Le schéma n'est pas encore un contrat versionné et il n'existe pas de catalogue de métadonnées exécutable. Bronze porte `_source_file`/`_ingested_at`, mais reste en `overwrite`. |
| Sécurité, accès, secrets et RGPD | PARTIELLEMENT IMPLÉMENTÉ | `docs/GOVERNANCE_AND_PRIVACY.md`, `.env.example`, `.gitignore`, `docker-compose.yml`, `backend/api/main.py` | Les contrôles et limites locales, l'absence d'authentification, les risques liés aux coordonnées GPS et les mesures recommandées sont documentés. L'API et Kafka Connect n'ont pas d'authentification; l'analyse juridique, la minimisation effective des coordonnées, la rétention et les protections de production restent à mettre en œuvre. |
| Documentation et livrables académiques | PARTIELLEMENT IMPLÉMENTÉ | `README.md`, `backend/README.md`, `docs/` | README, audit, plan, diagramme d'architecture, catalogue de données et note de gouvernance existent. Le rapport technique final, le support de soutenance, la fiche de contribution et une procédure de démonstration bout en bout restent à produire. |

## Vérifications réellement effectuées

- `python -m pytest backend/tests -q` dans le conteneur backend : 30 tests
  réussis. `pytest` et `httpx`, absents de l'image backend initiale, ont été
  installés uniquement dans le conteneur de développement pour cette
  vérification.
- Tests dédiés de publication Delta : un échec GX n'écrit que Bronze; une
  validation réussie écrit ensuite Silver et Gold.
- Tests d'ingestion ciblés : staging borné/hard link non destructif, parsing
  déterministe des lignes CSV, saut de l'en-tête et validation du paramètre de
  version API Kafka.
- `npm run build` depuis `frontend/` : build Vite réussi.
- `docker compose --env-file .env up --build -d` : lancement terminé avec
  succès; `airflow-init` a migré la base et s'est terminé avec le code 0.
- `docker compose --env-file .env ps` : backend sain, frontend, PostgreSQL,
  scheduler et webserver Airflow actifs.
- `GET /api/health` : `status=ok`, dataset local disponible.
- `GET /api/dashboard?limit=5000&source=csv`,
  `GET /api/alerts?limit=20&sample_limit=5000&source=csv` et
  `GET /api/reports/summary?limit=5000&source=csv` : réponses HTTP réussies.
- `HEAD http://127.0.0.1:5173` : HTTP 200.
- `HEAD http://127.0.0.1:8080` : HTTP 302 vers `/home`, interface Airflow
  accessible.
- `airflow dags list` : DAG `metropt_spark_batch_etl` chargé;
  `airflow dags list-import-errors` : aucune erreur d'import.
- `airflow tasks list metropt_spark_batch_etl` : tâches
  `archive_kafka_telemetry` puis `process_telemetry_csv`.
- `docker compose --env-file .env ps` : tous les services attendus sont actifs;
  backend, Kafka, Kafka Connect et PostgreSQL indiquent un état sain.
- `docker compose --env-file .env up -d kafka kafka-connect` : broker sain,
  Connect sain, API `/connector-plugins` listant
  `org.apache.kafka.connect.file.FileStreamSourceConnector`.
- Rejeu local borné de 3 lignes réelles : le connecteur
  `metropt-csv-smoke` a été vu `RUNNING`; le consommateur backend a lu 4
  messages (en-tête compris), écrit 3 événements JSONL avec identifiants
  uniques et 20 champs capteurs, sans message invalide.
- Aucun connecteur temporaire n'est resté enregistré et le topic Kafka de
  smoke test a été supprimé avant toute exécution du DAG.
- Le CSV source brut n'a pas été modifié. Le rejeu complet de ses quelque
  1,65 Go n'a pas été lancé.
- L'ETL Spark n'a pas été déclenché. Les écritures Delta et les validations GX
  réelles, le broker Kafka, l'entraînement Spark MLlib et MLflow ne sont donc
  pas déclarés comme testés.
- `python -m pip check` signale des incompatibilités préexistantes dans
  l'environnement Python partagé (`torchvision`/`torch` et OpenTelemetry).
  Elles ne bloquent pas les tests du dépôt, mais n'ont pas été modifiées.

## Mise à jour d'implémentation (2026-12-21)

- **Gold Spark SQL enrichi :** `backend/processing/analytics_sql.py` ajoute
  `gold_hourly`, `gold_sensor_summary` (avec percentiles P50/P95/P99 et taux de
  valeurs nulles) et `gold_duty_cycle` (indicateurs binaires compresseur),
  validés réellement sous PySpark sur 200 lignes MetroPT (`daily: 1`,
  `hourly: 1`, `summary: 17`, `duty: 1`). Correction du calcul de
  `duplicate_rows_removed` pour le mode CSV dans `spark_etl.py`.
- **Lecteur Delta Lake sans JVM & API :** `backend/processing/delta_reader.py`
  rejoue `_delta_log/*.json` et lit Parquet via PyArrow (avec protection contre
  les traversées de chemin). Les endpoints `GET /api/analytics/gold`,
  `GET /api/analytics/quality` et `GET /api/model/spark-mllib/predictions` sont
  branchés et exposés dans le nouvel onglet **Lakehouse** de
  `frontend/src/App.jsx`.
- **Provenance dataset :** `backend/ingestion/dataset_provenance.py` a inspecté
  le CSV local (`1 646 201 046` octets, 21 colonnes, premier horodatage
  `2022-01-01 06:00:00`, SHA-256 préfixe 16 Mio
  `5b7bc6ef51fafba955ce290024bfa158bfc0152692067a9ed64df5d85a1d380b`).
- **Observabilité & BI :** jauges Prometheus `pm_kafka_archived_events`,
  `pm_kafka_dead_letter_events`, `pm_gold_available`, `pm_quality_passed` et
  `pm_spark_mllib_available`, nouveaux panneaux Grafana, profils Compose
  optionnels `kafka-exporter` (`--profile monitoring-full`) et **Apache
  Superset** (`--profile bi`).
- **Vérifications exécutées :** 41/41 tests unitaires réussis,
  `npm --prefix frontend run build` réussi, JSON Grafana et YAML Compose valides.
- **Écarts résiduels :** exécution complète du DAG Airflow/Delta/GX/MLlib/MLflow
  dans Docker sur le CSV complet de 1,65 Go (non déclenchée automatiquement),
  absence de labels de panne fiables (modèles non supervisés uniquement), et
  durcissement sécurité/rétention avant toute mise en production.

## Périmètre observé et précautions

Le CSV MetroPT-3 est présent localement sous `data/raw/` et exclu de Git par
`.gitignore`; il n'a pas été copié, modifié ou téléversé. Les dossiers
`src/analytics`, `src/ingestion`, `src/ml`, `src/monitoring`,
`src/processing`, `src/quality`, `dashboards/` et `notebooks/` ne contiennent
pas de fichiers suivis de fonctionnalité. Le code actif se trouve surtout
sous `backend/`, `airflow/` et `frontend/`.

Le worktree contenait déjà des modifications non validées avant cet audit.
Elles sont conservées; aucun fichier secret ou jeu de données brut n'a été
modifié.
