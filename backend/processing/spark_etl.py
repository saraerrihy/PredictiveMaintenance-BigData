"""Process CSV or archived Kafka telemetry into Delta Lake medallion layers."""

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


def _create_spark_session():
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.appName("predictive-maintenance-etl")
        .master(os.getenv("SPARK_MASTER", "local[*]"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.jars.repositories", "https://repo.maven.apache.org/maven2")
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SQL_SHUFFLE_PARTITIONS", "8"))
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


from backend.processing.analytics_sql import (
    gold_daily_metrics_query,
    gold_duty_cycle_query,
    gold_hourly_metrics_query,
    gold_sensor_summary_query,
    quote_sql_identifier,
)
from backend.telemetry import NON_SENSOR_COLUMNS


def _validate_with_great_expectations(
    silver,
    gold,
    gold_hourly=None,
    gold_sensor_summary=None,
    gold_duty_cycle=None,
) -> dict:
    os.environ.setdefault("GX_ANALYTICS_ENABLED", "false")
    import great_expectations as gx

    context = gx.get_context(mode="ephemeral")
    data_source = context.data_sources.add_spark(name="spark_etl")

    def get_batch(dataframe, asset_name: str):
        asset = data_source.add_dataframe_asset(name=asset_name)
        batch_definition = asset.add_batch_definition_whole_dataframe(name="all_rows")
        return batch_definition.get_batch(batch_parameters={"dataframe": dataframe})

    silver_batch = get_batch(silver, "silver_telemetry")
    gold_batch = get_batch(gold, "gold_daily_metrics")
    checks = [
        (
            "silver_timestamp_not_null",
            silver_batch,
            gx.expectations.ExpectColumnValuesToNotBeNull(column="timestamp"),
        ),
        (
            "silver_event_date_not_null",
            silver_batch,
            gx.expectations.ExpectColumnValuesToNotBeNull(column="event_date"),
        ),
        (
            "gold_event_date_unique",
            gold_batch,
            gx.expectations.ExpectColumnValuesToBeUnique(column="event_date"),
        ),
        (
            "gold_record_count_positive",
            gold_batch,
            gx.expectations.ExpectColumnValuesToBeBetween(column="record_count", min_value=1),
        ),
    ]
    if gold_hourly is not None:
        hourly_batch = get_batch(gold_hourly, "gold_hourly_metrics")
        checks.extend([
            (
                "gold_hourly_record_count_positive",
                hourly_batch,
                gx.expectations.ExpectColumnValuesToBeBetween(column="record_count", min_value=1),
            ),
            (
                "gold_hourly_hour_in_range",
                hourly_batch,
                gx.expectations.ExpectColumnValuesToBeBetween(column="event_hour", min_value=0, max_value=23),
            ),
        ])
    if gold_sensor_summary is not None:
        summary_batch = get_batch(gold_sensor_summary, "gold_sensor_summary")
        checks.extend([
            (
                "gold_sensor_name_unique",
                summary_batch,
                gx.expectations.ExpectColumnValuesToBeUnique(column="sensor_name"),
            ),
            (
                "gold_sensor_null_rate_bounds",
                summary_batch,
                gx.expectations.ExpectColumnValuesToBeBetween(column="null_rate", min_value=0.0, max_value=1.0),
            ),
        ])
    if gold_duty_cycle is not None:
        duty_batch = get_batch(gold_duty_cycle, "gold_duty_cycle")
        checks.extend([
            (
                "gold_duty_cycle_event_date_unique",
                duty_batch,
                gx.expectations.ExpectColumnValuesToBeUnique(column="event_date"),
            ),
            (
                "gold_duty_cycle_record_count_positive",
                duty_batch,
                gx.expectations.ExpectColumnValuesToBeBetween(column="record_count", min_value=1),
            ),
        ])
        for duty_column in _duty_cycle_signal_columns(gold_duty_cycle):
            checks.append((
                f"gold_duty_cycle_{duty_column}_bounds",
                duty_batch,
                gx.expectations.ExpectColumnValuesToBeBetween(
                    column=duty_column,
                    min_value=0.0,
                    max_value=1.0,
                ),
            ))
    return _summarize_quality_checks(
        [(name, batch.validate(expectation)) for name, batch, expectation in checks]
    )


def _duty_cycle_signal_columns(gold_duty_cycle) -> list[str]:
    """Return the *_duty_cycle columns present on the Gold duty-cycle frame."""
    columns = list(getattr(gold_duty_cycle, "columns", []) or [])
    return [name for name in columns if str(name).endswith("_duty_cycle")]


def _summarize_quality_checks(validation_results) -> dict:
    checks = []
    for name, validation in validation_results:
        metrics = validation.result or {}
        check = {"name": name, "success": bool(validation.success)}
        for metric in ("element_count", "unexpected_count"):
            if metrics.get(metric) is not None:
                check[metric] = int(metrics[metric])
        checks.append(check)
    return {
        "success": all(check["success"] for check in checks),
        "expectations": checks,
    }


def _write_delta_layers(
    bronze,
    silver,
    gold,
    bronze_path,
    silver_path,
    gold_path,
    extra_gold_layers: dict[str, tuple[object, Path]] | None = None,
) -> dict:
    _write_bronze_idempotently(bronze, bronze_path)
    extra = extra_gold_layers or {}
    hourly_df = extra["gold_hourly"][0] if "gold_hourly" in extra else None
    summary_df = extra["gold_sensor_summary"][0] if "gold_sensor_summary" in extra else None
    duty_cycle_df = extra["gold_duty_cycle"][0] if "gold_duty_cycle" in extra else None
    if hourly_df is None and summary_df is None:
        quality_report = _validate_with_great_expectations(silver, gold)
    else:
        quality_report = _validate_with_great_expectations(
            silver, gold, hourly_df, summary_df, duty_cycle_df
        )
    if quality_report["success"]:
        silver.write.format("delta").mode("overwrite").partitionBy("event_date").save(str(silver_path))
        gold.write.format("delta").mode("overwrite").save(str(gold_path))
        for dataframe, path in extra.values():
            dataframe.write.format("delta").mode("overwrite").save(str(path))
    return quality_report


def _write_bronze_idempotently(bronze, bronze_path) -> None:
    from delta.tables import DeltaTable

    bronze = bronze.dropDuplicates(["event_id"])
    spark = bronze.sparkSession
    if DeltaTable.isDeltaTable(spark, str(bronze_path)):
        existing = spark.read.format("delta").load(str(bronze_path))
        if "event_id" not in existing.columns:
            raise ValueError(
                f"Existing Bronze table at {bronze_path} has no event_id; "
                "migrate it before enabling idempotent ingestion."
            )
        (
            DeltaTable.forPath(spark, str(bronze_path))
            .alias("target")
            .merge(bronze.alias("source"), "target.event_id = source.event_id")
            .whenNotMatchedInsertAll()
            .execute()
        )
        return

    bronze.write.format("delta").mode("errorifexists").save(str(bronze_path))


def _with_deterministic_event_ids(dataframe):
    from pyspark.sql.functions import col, sha2, struct, to_json, trim, when

    hash_columns = sorted(name for name in dataframe.columns if name != "event_id")
    if not hash_columns:
        raise ValueError("Cannot create event_id without source fields.")
    fingerprint = sha2(to_json(struct(*[col(name) for name in hash_columns])), 256)
    if "event_id" not in dataframe.columns:
        return dataframe.withColumn("event_id", fingerprint)

    existing_id = col("event_id").cast("string")
    missing_id = existing_id.isNull() | (trim(existing_id) == "")
    return dataframe.withColumn(
        "event_id",
        when(missing_id, fingerprint).otherwise(existing_id),
    )


def _quote_sql_identifier(identifier: str) -> str:
    return quote_sql_identifier(identifier)


def _gold_daily_metrics_query(sensor_columns: list[str]) -> str:
    return gold_daily_metrics_query(sensor_columns)


def process_telemetry(input_path: str, output_dir: str, input_format: str = "auto") -> dict:
    """Process CSV or JSONL telemetry into Bronze, Silver, and Gold Delta tables.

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
    if input_format == "csv":
        import csv as _csv

        with source.open("r", encoding="utf-8-sig", newline="") as _handle:
            _header = next(_csv.reader(_handle), [])
        if _header and "timestamp" in _header and _header[0] != "timestamp":
            payload = source
            source = Path(output_dir) / f"_normalized_{payload.name}"
            Path(output_dir).mkdir(parents=True, exist_ok=True)
            with payload.open("r", encoding="utf-8-sig", newline="") as _src, source.open(
                "w", encoding="utf-8", newline=""
            ) as _dst:
                _reader = _csv.reader(_src)
                _writer = _csv.writer(_dst)
                _first = next(_reader)
                _writer.writerow(_first[1:])
                for _row in _reader:
                    _writer.writerow(_row[1:])

    _check_java_runtime()
    from pyspark.sql.functions import (
        col,
        count,
        current_timestamp,
        input_file_name,
        max as spark_max,
        min as spark_min,
        sum as spark_sum,
        to_date,
        to_timestamp,
        when,
    )

    destination = Path(output_dir)
    destination.mkdir(parents=True, exist_ok=True)
    bronze_path = destination / "bronze"
    silver_path = destination / "silver"
    gold_path = destination / "gold"
    gold_hourly_path = destination / "gold_hourly"
    gold_sensor_summary_path = destination / "gold_sensor_summary"
    gold_duty_cycle_path = destination / "gold_duty_cycle"
    quality_path = destination / "quality.json"

    spark = _create_spark_session()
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
            if "event_id" in events.columns:
                missing_event_id_rows = events.filter(
                    col("event_id").isNull() | (col("event_id") == "")
                ).count()
            else:
                missing_event_id_rows = input_rows
            bronze_source = _with_deterministic_event_ids(events)
            selected = bronze_source.select(
                col("timestamp"),
                col("event_id"),
                *[col("sensors").getField(name).alias(name) for name in sensor_columns],
            ).dropDuplicates(["event_id"])
            total_rows = selected.count()
            duplicate_rows_removed = input_rows - total_rows
            raw = selected.cache()
            bronze_source = bronze_source.dropDuplicates(["event_id"])
        else:
            raw = spark.read.option("header", True).option("inferSchema", True).csv(str(source)).cache()
            if "timestamp" not in raw.columns:
                raise ValueError("Input CSV must contain a timestamp column.")
            input_rows = raw.count()
            if "event_id" in raw.columns:
                missing_event_id_rows = raw.filter(
                    col("event_id").isNull() | (col("event_id") == "")
                ).count()
            else:
                missing_event_id_rows = input_rows
            raw = _with_deterministic_event_ids(raw).dropDuplicates(["event_id"]).cache()
            bronze_source = raw
            total_rows = raw.count()
            duplicate_rows_removed = input_rows - total_rows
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

        normalized.createOrReplaceTempView("silver_telemetry")
        daily = spark.sql(_gold_daily_metrics_query(sensor_columns))
        hourly = spark.sql(gold_hourly_metrics_query(sensor_columns))
        sensor_summary = spark.sql(gold_sensor_summary_query(sensor_columns))
        duty_cycle_sql = gold_duty_cycle_query(sensor_columns)
        extra_gold_layers = {
            "gold_hourly": (hourly, gold_hourly_path),
            "gold_sensor_summary": (sensor_summary, gold_sensor_summary_path),
        }
        if duty_cycle_sql is not None:
            duty_cycle = spark.sql(duty_cycle_sql)
            extra_gold_layers["gold_duty_cycle"] = (duty_cycle, gold_duty_cycle_path)
        missing_counts = normalized.agg(*[
            count(when(col(sensor).isNull(), 1)).alias(sensor) for sensor in sensor_columns
        ]).first().asDict()
        period = normalized.agg(spark_min("timestamp").alias("start"), spark_max("timestamp").alias("end")).first().asDict()

        bronze = bronze_source.withColumn("_source_file", input_file_name()).withColumn(
            "_ingested_at", current_timestamp()
        )
        great_expectations_report = _write_delta_layers(
            bronze,
            normalized,
            daily,
            bronze_path,
            silver_path,
            gold_path,
            extra_gold_layers=extra_gold_layers,
        )

        layers = {
            "bronze": str(bronze_path),
            "silver": str(silver_path),
            "gold": str(gold_path),
            "gold_hourly": str(gold_hourly_path),
            "gold_sensor_summary": str(gold_sensor_summary_path),
        }
        if duty_cycle_sql is not None:
            layers["gold_duty_cycle"] = str(gold_duty_cycle_path)

        report = {
            "source": source.name,
            "processed_at": datetime.now(timezone.utc).isoformat(),
            "storage_format": "delta",
            "great_expectations": great_expectations_report,
            "layers": layers,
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
            "daily_metrics_path": str(gold_path),
            "telemetry_path": str(silver_path),
        }
        quality_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
        if not great_expectations_report["success"]:
            failed_checks = [
                check["name"]
                for check in great_expectations_report["expectations"]
                if not check["success"]
            ]
            raise ValueError(
                "Great Expectations quality checks failed: " + ", ".join(failed_checks)
            )
        return report
    finally:
        spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description="Clean and aggregate telemetry with Apache Spark.")
    parser.add_argument("--input", default=os.getenv("DATASET_PATH") or next((str(p) for p in (Path("data/raw/dataset_train.csv"), Path("data/raw/MetroPT3(AirCompressor).csv")) if p.is_file()), "data/raw/dataset_train.csv"))
    parser.add_argument("--output", default=os.getenv("PROCESSED_DATA_PATH", "data/processed"))
    parser.add_argument("--input-format", choices=["auto", "csv", "jsonl"], default="auto")
    args = parser.parse_args()
    print(json.dumps(process_telemetry(args.input, args.output, args.input_format), indent=2))


if __name__ == "__main__":
    main()



