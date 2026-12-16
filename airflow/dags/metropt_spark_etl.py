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

from backend.processing.spark_etl import process_telemetry as run_spark_etl

SOURCE_CSV = os.getenv("DATASET_PATH", str(PROJECT_ROOT / "data" / "raw" / "dataset_train.csv"))
OUTPUT_DIR = os.getenv("PROCESSED_DATA_PATH", str(PROJECT_ROOT / "data" / "processed"))
INPUT_FORMAT = os.getenv("SPARK_INPUT_FORMAT", "auto")


def run_batch_etl() -> dict:
    return run_spark_etl(SOURCE_CSV, OUTPUT_DIR, INPUT_FORMAT)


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
    etl_task = PythonOperator(
        task_id="process_telemetry_csv",
        python_callable=run_batch_etl,
    )


