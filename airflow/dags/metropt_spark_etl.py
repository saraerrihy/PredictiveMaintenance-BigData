"""Daily Spark batch ETL for MetroPT telemetry."""

from datetime import datetime, timedelta
import os
from pathlib import Path
import sys

from airflow import DAG
from airflow.operators.python import PythonOperator

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from backend.ingestion.kafka_consumer import _read_csv_header, consume_topic
from backend.processing.spark_etl import process_telemetry as run_spark_etl


def _configured_dataset_path() -> str:
    for candidate in (
        os.getenv("DATASET_PATH"),
        str(PROJECT_ROOT / "data" / "raw" / "dataset_train.csv"),
        str(PROJECT_ROOT / "data" / "raw" / "MetroPT3(AirCompressor).csv"),
    ):
        if candidate and Path(candidate).is_file():
            return candidate
    return os.getenv("DATASET_PATH", str(PROJECT_ROOT / "data" / "raw" / "dataset_train.csv"))


def archive_kafka_telemetry() -> dict:
    source_csv = _configured_dataset_path()
    input_format = os.getenv("KAFKA_INPUT_FORMAT", "csv")
    csv_header = _read_csv_header(source_csv) if input_format == "csv" else None
    return consume_topic(
        topic=os.getenv("KAFKA_TOPIC", "metropt.telemetry.raw"),
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
        output_dir=os.getenv("KAFKA_OUTPUT_DIR", str(PROJECT_ROOT / "data" / "ingested")),
        group_id=os.getenv("KAFKA_GROUP_ID", "metropt-airflow-archive"),
        max_messages=int(os.getenv("KAFKA_MAX_MESSAGES", "0")),
        input_format=input_format,
        csv_header=csv_header,
        idle_timeout_seconds=float(os.getenv("KAFKA_IDLE_TIMEOUT_SECONDS", "5")),
    )


def run_batch_etl() -> dict:
    source_csv = _configured_dataset_path()
    output_dir = os.getenv("PROCESSED_DATA_PATH", str(PROJECT_ROOT / "data" / "processed"))
    input_format = os.getenv("SPARK_INPUT_FORMAT", "auto")
    archive_dir = Path(os.getenv("KAFKA_OUTPUT_DIR", str(PROJECT_ROOT / "data" / "ingested")))
    if any(archive_dir.glob("????-??-??/events.jsonl")):
        source_csv = str(archive_dir)
        input_format = "jsonl"
    return run_spark_etl(source_csv, output_dir, input_format)


def run_export_bi() -> dict:
    """Export the latest Gold Delta snapshots into SQLite for Superset."""
    from backend.processing.export_bi import export_gold_to_sqlite

    return export_gold_to_sqlite(
        processed_dir=os.getenv("PROCESSED_DATA_PATH", "/opt/metropt/data/processed"),
        output_path=os.getenv(
            "BI_SQLITE_PATH",
            "/opt/metropt/data/analytics/gold_bi.db",
        ),
    )


def run_spark_mllib_training() -> dict:
    from backend.ml.spark_mllib import train_spark_mllib

    return train_spark_mllib(
        silver_path=os.getenv("PROCESSED_DATA_PATH", "/opt/metropt/data/processed") + "/silver",
        model_path=os.getenv(
            "SPARK_MLLIB_MODEL_PATH",
            "/opt/metropt/models/spark_mllib/pipeline",
        ),
        predictions_path=os.getenv(
            "SPARK_MLLIB_PREDICTIONS_PATH",
            "/opt/metropt/data/predictions/spark_mllib",
        ),
        k=int(os.getenv("SPARK_MLLIB_K", "3")),
        validation_fraction=float(os.getenv("SPARK_MLLIB_VALIDATION_FRACTION", "0.2")),
        anomaly_quantile=float(os.getenv("SPARK_MLLIB_ANOMALY_QUANTILE", "0.99")),
    )


with DAG(
    dag_id="metropt_spark_batch_etl",
    description="Validate, partition, and aggregate compressor telemetry with Spark",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["maintenance", "spark", "metropt"],
) as dag:
    ingestion_task = PythonOperator(
        task_id="archive_kafka_telemetry",
        python_callable=archive_kafka_telemetry,
    )
    etl_task = PythonOperator(
        task_id="process_telemetry_csv",
        python_callable=run_batch_etl,
    )
    mllib_task = PythonOperator(
        task_id="train_spark_mllib_model",
        python_callable=run_spark_mllib_training,
    )
    bi_export_task = PythonOperator(
        task_id="export_gold_to_superset",
        python_callable=run_export_bi,
    )
    ingestion_task >> etl_task >> mllib_task >> bi_export_task


