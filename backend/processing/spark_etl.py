"""Clean CSV or archived Kafka telemetry with Spark and publish partitioned Parquet."""

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import subprocess
import sys


def _parse_java_major_version(version_output: str) -> tuple[int, str]:
    match = re.search(r'version "([^"]+)"', version_output)
    if not match:
        raise RuntimeError("Impossible de déterminer la version de Java utilisée par Spark.")
    version = match.group(1)
    parts = version.split(".")
    major = int(parts[1]) if parts[0] == "1" and len(parts) > 1 else int(parts[0].split("-", 1)[0])
    return major, version


def _java_executable() -> str:
    java_home = os.getenv("JAVA_HOME")
    if not java_home:
        return "java"
    executable = Path(java_home) / "bin" / ("java.exe" if sys.platform == "win32" else "java")
    if not executable.is_file():
        raise RuntimeError(f"JAVA_HOME ne contient pas de binaire Java valide : {executable}")
    return str(executable)


def _check_java_runtime() -> None:
    """Fail early with a useful error when the local JVM is unsupported by Spark 3.5."""
    try:
        result = subprocess.run([_java_executable(), "-version"], capture_output=True, text=True, timeout=10)
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise RuntimeError("Java 8, 11 ou 17 doit être installé et accessible via PATH ou JAVA_HOME pour lancer PySpark 3.5.") from exc
    output = result.stdout + result.stderr
    major, version = _parse_java_major_version(output)
    if major not in {8, 11, 17}:
        raise RuntimeError(
            f"PySpark 3.5 est compatible avec Java 8, 11 ou 17 ; Java {version} a été détecté. "
            "Configurez JAVA_HOME vers une installation Java 17."
        )

from backend.telemetry import NON_SENSOR_COLUMNS


def process_telemetry(input_path: str, output_dir: str, input_format: str = "auto") -> dict:
    """Process CSV or JSONL telemetry into daily Parquet and a quality report.

    Spark is imported lazily so the module can be imported by Airflow's DAG parser
    without starting a JVM.
    """
    source = Path(input_path)
    if input_format not in {"auto", "csv", "jsonl"}:
        raise ValueError("input_format must be auto, csv, or jsonl")
    if input_format == "auto":
        input_format = "jsonl" if source.is_dir() or source.suffix.lower() in {".jsonl", ".json"} else "csv"
    json_files = []
    if input_format == "jsonl":
        if source.is_dir():
            json_files = [str(path) for path in sorted(source.glob("????-??-??/events.jsonl"))]
        elif source.is_file():
            json_files = [str(source)]
        if not json_files:
            raise FileNotFoundError(f"No daily events.jsonl files found under: {source}")
    elif not source.is_file():
        raise FileNotFoundError(f"Input CSV not found: {source}")

    _check_java_runtime()
    from pyspark.sql import SparkSession
    from pyspark.sql.functions import avg, col, count, max as spark_max, min as spark_min, stddev, sum as spark_sum, to_date, to_timestamp, when

    destination = Path(output_dir)
    destination.mkdir(parents=True, exist_ok=True)
    cleaned_path = destination / "telemetry"
    metrics_path = destination / "daily_metrics"
    quality_path = destination / "quality.json"

    spark = (
        SparkSession.builder.appName("predictive-maintenance-etl")
        .master(os.getenv("SPARK_MASTER", "local[*]"))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        duplicate_rows_removed = 0
        missing_event_id_rows = 0
        if input_format == "jsonl":
            events = spark.read.json(json_files).cache()
            if "timestamp" not in events.columns or "sensors" not in events.columns:
                raise ValueError("JSONL events must contain timestamp and sensors fields.")
            sensor_columns = events.select("sensors.*").columns
            if not sensor_columns:
                raise ValueError("JSONL events contain no sensor fields.")
            input_rows = events.count()
            selected = events.select(
                col("timestamp"),
                *([col("event_id")] if "event_id" in events.columns else []),
                *[col("sensors").getField(name).alias(name) for name in sensor_columns],
            )
            if "event_id" in events.columns:
                missing_event_id_rows = selected.filter(col("event_id").isNull()).count()
                identified = selected.filter(col("event_id").isNotNull()).dropDuplicates(["event_id"])
                unidentified = selected.filter(col("event_id").isNull())
                selected = identified.unionByName(unidentified)
            total_rows = selected.count()
            duplicate_rows_removed = input_rows - total_rows
            raw = selected.drop("event_id") if "event_id" in selected.columns else selected
            raw = raw.cache()
        else:
            raw = spark.read.option("header", True).option("inferSchema", True).csv(str(source)).cache()
            if "timestamp" not in raw.columns:
                raise ValueError("Input CSV must contain a timestamp column.")
            total_rows = raw.count()
            input_rows = total_rows
        if total_rows == 0:
            raise ValueError("Input source is empty.")

        typed = raw.withColumn("timestamp", to_timestamp(col("timestamp")))
        valid = typed.filter(col("timestamp").isNotNull())
        valid_rows = valid.count()
        if valid_rows == 0:
            raise ValueError("No valid timestamps were found in the input source.")
        duplicate_timestamp_rows = (
            valid.groupBy("timestamp")
            .count()
            .filter(col("count") > 1)
            .agg(spark_sum(col("count") - 1).alias("duplicate_rows"))
            .first()["duplicate_rows"]
            or 0
        )

        # MetroPT telemetry stores all non-timestamp columns as numeric signals.
        # Cast explicitly so malformed values become nulls and appear in quality metrics.
        sensor_columns = [
            name for name in valid.columns
            if name != "timestamp" and name not in NON_SENSOR_COLUMNS
        ]
        if not sensor_columns:
            raise ValueError("Input CSV has no numeric sensor columns.")

        normalized = valid
        for sensor in sensor_columns:
            normalized = normalized.withColumn(sensor, col(sensor).cast("double"))
        normalized = normalized.withColumn("event_date", to_date(col("timestamp")))

        daily_aggregates = [count("*").alias("record_count")]
        for sensor in sensor_columns:
            daily_aggregates.extend([
                avg(col(sensor)).alias(f"{sensor}_mean"),
                spark_min(col(sensor)).alias(f"{sensor}_min"),
                spark_max(col(sensor)).alias(f"{sensor}_max"),
                stddev(col(sensor)).alias(f"{sensor}_stddev"),
            ])
        daily = normalized.groupBy("event_date").agg(*daily_aggregates)
        missing_counts = normalized.agg(*[
            count(when(col(sensor).isNull(), 1)).alias(sensor) for sensor in sensor_columns
        ]).first().asDict()
        period = normalized.agg(spark_min("timestamp").alias("start"), spark_max("timestamp").alias("end")).first().asDict()

        normalized.write.mode("overwrite").partitionBy("event_date").parquet(str(cleaned_path))
        daily.write.mode("overwrite").parquet(str(metrics_path))

        report = {
            "source": source.name,
            "processed_at": datetime.now(timezone.utc).isoformat(),
            "input_rows": input_rows,
            "total_rows": total_rows,
            "duplicate_rows_removed": duplicate_rows_removed,
            "duplicate_timestamp_rows": int(duplicate_timestamp_rows),
            "missing_event_id_rows": missing_event_id_rows,
            "input_format": input_format,
            "valid_rows": valid_rows,
            "invalid_timestamp_rows": total_rows - valid_rows,
            "invalid_timestamp_rate": (total_rows - valid_rows) / total_rows,
            "sensor_columns": sensor_columns,
            "sensor_quality": {
                sensor: {
                    "missing_values": int(missing_counts[sensor]),
                    "missing_rate": missing_counts[sensor] / valid_rows,
                }
                for sensor in sensor_columns
            },
            "period_start": str(period["start"]),
            "period_end": str(period["end"]),
            "daily_metrics_path": str(metrics_path),
            "telemetry_path": str(cleaned_path),
        }
        quality_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
        return report
    finally:
        spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description="Clean and aggregate telemetry with Apache Spark.")
    parser.add_argument("--input", default=os.getenv("DATASET_PATH", "data/raw/dataset_train.csv"))
    parser.add_argument("--output", default=os.getenv("PROCESSED_DATA_PATH", "data/processed"))
    parser.add_argument("--input-format", choices=["auto", "csv", "jsonl"], default="auto")
    args = parser.parse_args()
    print(json.dumps(process_telemetry(args.input, args.output, args.input_format), indent=2))


if __name__ == "__main__":
    main()



