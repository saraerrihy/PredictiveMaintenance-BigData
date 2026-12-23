# Backend

Le backend regroupe l’API FastAPI, la détection Isolation Forest, l’entraînement et le traitement batch Spark.

## Lancer l’API en développement

Depuis la racine du dépôt :

```powershell
pip install -r backend/requirements.txt
uvicorn backend.api.main:app --reload --port 8000
```

La documentation interactive est disponible sur `http://localhost:8000/docs`; l’état de santé est exposé sur `/api/health`.

## Tests backend

Installer les dépendances de test séparément de l'image d'exécution :

```powershell
pip install -r backend/requirements-dev.txt
python -m pytest backend/tests -q
```

## Modules

- `api/` : routes FastAPI, schémas de réponse et stockage SQLite des statuts.
- `ml/` : préparation des mesures, entraînement et scoring Isolation Forest.
- `processing/` : ETL Spark vers les couches Delta Bronze, Silver et Gold.
- `Dockerfile` et `requirements.txt` : image et dépendances du service API.

Pour exécuter l’ETL Spark hors d’Airflow, installer les dépendances Spark depuis la racine :

```powershell
pip install -r requirements.txt
python -m backend.processing.spark_etl --input data/raw/dataset_train.csv --output data/processed
```

Le dossier de sortie contient les tables Delta `bronze`, `silver` et `gold`, ainsi que `quality.json`. Silver est partitionnée par `event_date`. Great Expectations valide les timestamps et dates Silver, l’unicité des dates Gold et les comptes journaliers positifs; un échec écrit le rapport de qualité puis fait échouer la tâche. Le chemin historique `telemetry_path` dans le rapport pointe désormais vers Silver et `daily_metrics_path` vers Gold. La lecture JSONL des archives Kafka reste disponible avec `--input-format jsonl`.

Les chemins des données, modèles et statuts SQLite sont configurables via `DATASET_PATH`, `ALERT_DB_PATH` et les constantes de `ml/pipeline.py`. Les paramètres du modèle sont configurables avec `CONTAMINATION` (0.01 par défaut, entre 0 exclu et 0.5 inclus), `N_ESTIMATORS` (200 arbres), `MAX_TRAINING_SAMPLES` (100000 lignes) et `TRAINING_CHUNK_SIZE` (100000 lignes par lot). Les niveaux d'alerte utilisent `WARNING_DEVIATION_THRESHOLD` (3) et `CRITICAL_DEVIATION_THRESHOLD` (5) ; le seuil critique doit être supérieur au seuil warning. Docker Compose transmet ces variables depuis l'environnement. La commande d'entraînement accepte `--max-samples` et `--chunk-size` pour remplacer les limites au lancement. `GET /api/model/config` expose les paramètres actifs et les métadonnées du modèle. Le résumé `GET /api/reports/summary` inclut `severity_thresholds` afin que les exports conservent les règles de classement appliquées.

## Ingestion Kafka

Le producteur lit le CSV par lots et publie chaque mesure comme événement JSON. Le consommateur valide les événements et les archive en `data/ingested/YYYY-MM-DD/events.jsonl`; les messages invalides vont dans `data/ingested/dead-letter/events.jsonl`. Les offsets sont validés après écriture et synchronisation des fichiers. Kafka fonctionne en livraison au moins une fois : `event_id` permet de repérer les doublons après une reprise.

Configurer un broker Kafka accessible, puis lancer le consommateur dans un terminal :

```powershell
$env:KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
python -m backend.ingestion.kafka_consumer --topic metropt.telemetry.raw
```

Dans un second terminal, lancer le producteur :

```powershell
$env:KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
python -m backend.ingestion.kafka_producer --input data/raw/dataset_train.csv --topic metropt.telemetry.raw
```

Les commandes acceptent `--max-rows` ou `--max-messages` pour exécuter un lot borné. La valeur par défaut traite tout le CSV côté producteur et consomme en continu côté consommateur.

Les événements Kafka archivés peuvent être traités directement par Spark :

```powershell
python -m backend.processing.spark_etl --input data/ingested --input-format jsonl --output data/processed-kafka
```

L’ETL lit les fichiers `YYYY-MM-DD/events.jsonl`, ignore le dossier dead-letter et retire les doublons portant le même `event_id` avant de calculer les agrégats.

## API des alertes

`GET /api/alerts` fournit une liste paginée des anomalies détectées. Paramètres disponibles : `limit` (1–500), `offset`, `status` (`all`, `new`, `acknowledged`, `resolved`), `severity` (`all`, `info`, `warning`, `critical`), `sort_by` (`score`, `newest`, `severity`) et `q` (recherche dans l’horodatage, le capteur clé et les valeurs). Le tri est appliqué avant la pagination.

Exemple :

```text
GET http://localhost:8000/api/alerts?status=new&limit=25&offset=0&q=pressure
```

La réponse contient `items`, `total`, `offset`, `limit` et `source`. Le statut reste partagé avec le tableau de bord et est modifié via `PATCH /api/alerts/{alert_id}`.

## Indice d etat observe

`GET /api/reports/summary?limit=30000` returns the analyzed period, row counts, anomaly rate, status breakdown, and most frequently flagged sensors. The Reports page loads this endpoint before the JSON download.

L indice technique affiche sur le tableau de bord vaut completude moyenne des capteurs x (1 - taux d anomalies), en pourcentage. C est un resume descriptif de l echantillon et non une probabilite de panne.


`PATCH /api/alerts/status` accepte une liste de 1 a 100 `alert_ids` avec un `status`. La page Alertes l utilise pour acquitter ou resoudre les alertes de la page courante dans une transaction SQLite.


`GET /api/ingestion/status` donne le nombre d evenements archives par jour, le volume disque, la derniere ecriture et le nombre de dead-letters. Le chemin peut etre defini avec `KAFKA_OUTPUT_DIR`.

Le filtre temporel `window_hours` accepte une duree de 0 a 720 heures sur `/api/dashboard`, `/api/alerts` et `/api/reports/summary`. Pour `/api/alerts`, `sample_limit` definit le nombre de lignes source avant le scoring, tandis que `limit` et `offset` paginent les alertes retournees.

`GET /api/alerts/{alert_id}/history` returns the latest status transitions. Individual and bulk status changes are written to the SQLite audit table in the same transaction as the current status.

La priorite des anomalies est un repere descriptif base sur l ecart robuste du capteur principal : warning a partir de 3x et critical a partir de 5x la dispersion de reference. Ce classement ne mesure pas une probabilite de panne.

The alert endpoint supports `severity=info|warning|critical` alongside the status, score, time-window, and search filters.

The alert API accepts `severity=info`, `severity=warning`, or `severity=critical` to filter before pagination.
