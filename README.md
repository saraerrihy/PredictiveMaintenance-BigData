# Predictive Maintenance � Big Data Platform

A Big Data platform for industrial predictive maintenance, designed to process sensor data, monitor equipment conditions, detect anomalies, and anticipate potential failures.

## Project Objectives

- Ingest industrial sensor data using Apache Kafka.
- Build a Lakehouse architecture with Delta Lake.
- Process large-scale data using Apache Spark.
- Ensure data quality with Great Expectations.
- Develop predictive maintenance models using Spark MLlib.
- Track experiments with MLflow.
- Orchestrate pipelines using Apache Airflow.
- Visualize insights with Apache Superset and Grafana.

## Architecture

The platform follows a Kappa architecture with a Medallion data model:

- Bronze: Raw sensor data.
- Silver: Cleaned and validated data.
- Gold: Aggregated data and analytical indicators.

## Technologies

Python | Apache Kafka | Apache Spark | Delta Lake | MLlib | Airflow | MLflow | Docker | Superset | Grafana

## Dataset

MetroPT industrial sensor dataset.

## Project Status

In development.

## Architecture, data and governance

- [Project audit and compliance matrix](docs/PROJECT_AUDIT.md)
- [Implementation plan and priorities](docs/IMPLEMENTATION_PLAN.md)
- [Kappa/Medallion architecture and current boundaries](docs/ARCHITECTURE.md)
- [MetroPT and Delta data catalog](docs/DATA_CATALOG.md)
- [Security, privacy and governance status](docs/GOVERNANCE_AND_PRIVACY.md)

## Run the Spark ETL with Airflow

The local Airflow stack uses PostgreSQL for metadata and runs Spark in local mode.
It mounts `data/` from the repository, so the input CSV must exist at
`data/raw/dataset_train.csv`; processed Delta tables and the quality report are
written under `data/processed/`.

1. Copy `.env.example` to `.env`.
2. Set `AIRFLOW_ADMIN_PASSWORD` in `.env` and replace `AIRFLOW_FERNET_KEY` with
   a generated Fernet key. Keep the same key when restarting the stack; changing
   it makes previously encrypted Airflow connections and variables unreadable.
   Generate one with Python's standard library:

   ```powershell
   python -c "import base64,secrets; print(base64.urlsafe_b64encode(secrets.token_bytes(32)).decode())"
   ```

3. Start the stack:

   ```powershell
   docker compose up --build airflow-init
   docker compose up -d airflow-webserver airflow-scheduler
   ```

Open `http://127.0.0.1:8080` and sign in with the credentials from `.env`.
The `metropt_spark_batch_etl` DAG first archives Kafka messages until the topic
has been idle for the configured interval, then runs Spark on the JSONL
archives when available. It next validates Silver/Gold, trains the unsupervised
Spark MLlib model and logs the run to MLflow. If no archived events exist, the
ETL uses the configured CSV source; the DAG is paused by default so a manual
trigger does not unexpectedly process the full 1.65 GB file. For a Kafka
replay, start `kafka-connect`, stage/register the file source as described
below, then trigger the DAG from the Airflow UI.

The local monitoring stack is provisioned automatically: Grafana is at
`http://127.0.0.1:3000`, Prometheus at `http://127.0.0.1:9090`, and MLflow at
`http://127.0.0.1:5000`. Grafana scrapes real API request, latency, process and
availability metrics; it does not yet collect Kafka or Airflow internals.
Set `GRAFANA_ADMIN_PASSWORD` in `.env` before relying on Grafana beyond this
local demonstration. The API metrics endpoint is `/metrics`.

Stop the services with `docker compose down`; named volumes retain Kafka,
Airflow, MLflow, Prometheus and Grafana state, while the repository data
directory retains archives and Delta tables. This Compose setup is for local
development, not production deployment.

## Rejouer MetroPT via Kafka Connect

Compose démarre un broker Kafka KRaft et un worker Kafka Connect. Le connecteur
FileStream intégré lit des lignes CSV et les publie dans
`metropt.telemetry.raw`; le consommateur les normalise ensuite en événements
JSONL. Il s'agit d'un rejeu du fichier historique MetroPT, pas d'une acquisition
en direct. Le connecteur FileStream est adapté à une démonstration locale, pas à
un déploiement de production.

Le connecteur source n'est volontairement pas enregistré automatiquement :
le CSV local fait environ 1,65 Go et son rejeu complet remplit le topic Kafka.
Pour tester avec les 1 000 premières lignes réelles du jeu de données :

```powershell
docker compose --env-file .env up -d kafka kafka-connect
$staged = python -m backend.ingestion.stage_csv --max-rows 1000 | ConvertFrom-Json
$filename = Split-Path $staged.file -Leaf
python -m backend.ingestion.register_file_source --file "/opt/metropt/data/ingestion/inbox/$filename"
docker compose --env-file .env exec -T backend python -m backend.ingestion.kafka_consumer --input-format csv --csv-header-file /app/data/raw/dataset_train.csv --group-id metropt-connect-demo --max-messages 1001
```

Le script de préparation crée une copie bornée ou un hard link dans
`data/ingestion/inbox/`; il ne déplace ni ne modifie le CSV source. Pour rejouer
tout le CSV, omettre `--max-rows`; un hard link évite de dupliquer le fichier.
Le connecteur lit le chemin sous `/opt/metropt/data/ingestion/inbox/` dans le
conteneur. L'API Kafka Connect est accessible sur `http://127.0.0.1:8083` et le
broker sur `127.0.0.1:9092`. Pour lancer le producteur ou consommateur Python
depuis l'hôte, définir également `$env:KAFKA_API_VERSION = "3.3.2"`; dans le
conteneur backend, cette compatibilité est déjà configurée. Les événements
JSONL archivés se trouvent dans `data/ingested/`.

To start the dashboard and API as part of the same stack:

```powershell
docker compose --env-file .env up -d --build frontend
```

The dashboard is available at `http://127.0.0.1:5173`; its frontend container
proxies API calls to the backend. The API documentation remains available at
`http://127.0.0.1:8000/docs`. Both services share the host `data/` and `models/`
directories; alert status is stored in `data/alerts.db`.

### Optional BI & extended monitoring profiles

Start Apache Superset (`http://127.0.0.1:8088`) or Kafka Exporter (`:9308`) on
demand using Docker Compose profiles:

```powershell
docker compose --env-file .env --profile bi up -d superset
docker compose --env-file .env --profile monitoring-full up -d kafka-exporter
```

Because Apache Superset cannot read Delta Lake natively, the Gold analytical
tables are materialised into a SQLite database that Superset can query. The
`export_gold_to_superset` task of the Airflow DAG runs this export automatically
after the MLlib training; you can also trigger it manually:

```powershell
docker exec predictive-maintenance-backend-1 python -m backend.processing.export_bi
```

This writes `data/analytics/gold_bi.db` with the `gold`, `gold_hourly`,
`gold_sensor_summary` and `gold_duty_cycle` tables. Superset connects to it via
`sqlite:////opt/metropt/data/analytics/gold_bi.db` (database `MetroPT Gold BI`).

### Dataset provenance & Lakehouse API endpoints

Inspect the local MetroPT CSV checksum and schema without modifying the file:

```powershell
python -m backend.ingestion.dataset_provenance --input data/raw/dataset_train.csv
```

Additional API endpoints wired to Delta Lake (via PyArrow without starting a
JVM), Great Expectations, and Spark MLlib:

- `GET /api/analytics/gold` — daily, hourly, per-sensor percentile summary, and binary duty-cycle tables
- `GET /api/analytics/quality` — latest Great Expectations validation report (`data/processed/quality.json`)
- `GET /api/model/spark-mllib` — trained Spark MLlib KMeans metadata
- `GET /api/model/spark-mllib/predictions` — paginated Spark MLlib centroid-distance scores (`?only_anomalies=true`)
- `GET /metrics` — HTTP, process (Linux), and platform gauges (`pm_kafka_archived_events`, `pm_kafka_dead_letter_events`, `pm_gold_available`, `pm_quality_passed`, `pm_spark_mllib_available`)
