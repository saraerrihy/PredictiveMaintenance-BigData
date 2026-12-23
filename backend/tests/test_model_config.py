import os
import tempfile
import json
import os
import subprocess
import sys
import types
import unittest
from unittest.mock import patch, Mock
from pathlib import Path
import pandas as pd

from fastapi.testclient import TestClient

from backend.api.main import _connect_alert_db, _read_alert_statuses, _severity_for_deviation, _sort_alerts, _timestamp_quality, app, report_summary
from backend.ingestion.archive import _iter_lines_reverse, load_recent_events
from backend.ml.pipeline import feature_frame, load_recent_data, train_from_csv
from backend.ml.spark_mllib import train_spark_mllib
from backend.processing.spark_etl import (
    _check_java_runtime,
    _create_spark_session,
    _gold_daily_metrics_query,
    _java_executable,
    _parse_java_major_version,
    _summarize_quality_checks,
    _write_bronze_idempotently,
    _write_delta_layers,
    process_telemetry,
)


class ModelConfigTests(unittest.TestCase):
    def test_reverse_jsonl_reader_handles_lines_split_across_blocks(self):
        with tempfile.TemporaryDirectory() as directory:
            archive_file = Path(directory) / "events.jsonl"
            archive_file.write_bytes(b"first-event\nsecond-event\nthird-event\n")

            lines = list(_iter_lines_reverse(archive_file, block_size=5))

        self.assertEqual(lines, [b"third-event", b"second-event", b"first-event"])

    def test_kafka_archive_loader_deduplicates_ids_and_keeps_missing_ids(self):
        with tempfile.TemporaryDirectory() as directory:
            events_path = Path(directory) / "2024-01-01" / "events.jsonl"
            events_path.parent.mkdir()
            events_path.write_text("\n".join([
                '{"event_id":"same","timestamp":"2024-01-01T00:00:00","sensors":{"TP2":1}}',
                '{"event_id":"same","timestamp":"2024-01-01T00:00:00","sensors":{"TP2":1}}',
                '{"timestamp":"2024-01-01T00:00:01","sensors":{"TP2":2}}',
                '{"timestamp":"2024-01-01T00:00:02","sensors":{"TP2":3}}',
                '{"timestamp":"2024-01-01T00:00:03","sensors":{"TP2":{"bad":1},"timestamp":"invalid"}}',
            ]), encoding="utf-8")

            frame = load_recent_events(Path(directory), max_rows=10)

        self.assertEqual(len(frame), 4)
        self.assertEqual(frame["TP2"].iloc[:3].tolist(), [1, 2, 3])
        self.assertTrue(pd.isna(frame["TP2"].iloc[3]))
        self.assertEqual(frame["timestamp"].iloc[0], "2024-01-01T00:00:00")

    @patch("backend.api.main.INGESTION_DIR")
    def test_dashboard_can_score_kafka_archive_source(self, ingestion_dir):
        with tempfile.TemporaryDirectory() as directory:
            archive_root = Path(directory)
            events_path = archive_root / "2024-01-01" / "events.jsonl"
            events_path.parent.mkdir()
            events_path.write_text("\n".join([
                '{"event_id":"one","timestamp":"2024-01-01T00:00:00","sensors":{"TP2":1}}',
                '{"event_id":"two","timestamp":"2024-01-01T00:00:02","sensors":{"TP2":2}}',
                '{"event_id":"three","timestamp":"2024-01-01T00:00:01","sensors":{"TP2":3}}',
            ]), encoding="utf-8")
            ingestion_dir.__str__.return_value = str(archive_root)
            ingestion_dir.is_dir.return_value = True
            ingestion_dir.glob.return_value = [events_path]
            client = TestClient(app)
            response = client.get("/api/dashboard?limit=5000&source=kafka")
            alerts_response = client.get("/api/alerts?sample_limit=5000&limit=20&source=kafka")
            report_response = client.get("/api/reports/summary?limit=5000&source=kafka")

        self.assertEqual(response.status_code, 200, response.text)
        payload = response.json()
        self.assertEqual(payload["source"], "Archives Kafka")
        self.assertEqual(payload["rows_analyzed"], 3)
        timestamps = [row["timestamp"] for row in payload["chart"]]
        self.assertEqual(timestamps, sorted(timestamps))
        self.assertEqual(alerts_response.status_code, 200, alerts_response.text)
        self.assertEqual(alerts_response.json()["source"], "Archives Kafka")
        self.assertEqual(report_response.status_code, 200, report_response.text)
        self.assertEqual(report_response.json()["source"], "Archives Kafka")
    def test_alert_status_reads_are_batched_for_large_dashboards(self):
        with tempfile.TemporaryDirectory() as directory:
            with patch("backend.api.main.ALERT_DB_PATH", Path(directory) / "alerts.sqlite3"):
                alert_ids = [f"{index:024x}" for index in range(1200)]
                connection = _connect_alert_db()
                try:
                    connection.executemany(
                        "INSERT INTO alert_status (alert_id, status, updated_at) VALUES (?, 'new', 'now')",
                        [(alert_id,) for alert_id in alert_ids],
                    )
                    connection.commit()
                finally:
                    connection.close()
                statuses = _read_alert_statuses(alert_ids)

        self.assertEqual(len(statuses), 1200)

    def test_alert_api_rejects_invalid_minimum_scores_before_dataset_read(self):
        client = TestClient(app)
        for value in ("NaN", "Infinity", "-0.1"):
            with self.subTest(value=value):
                response = client.get(f"/api/alerts?min_score={value}")
                self.assertEqual(response.status_code, 422)

    def test_timestamp_quality_detects_duplicates_and_gaps(self):
        result = _timestamp_quality(pd.Series([
            "2024-01-01T00:00:00Z",
            "2024-01-01T00:00:01Z",
            "2024-01-01T00:00:01Z",
            "2024-01-01T00:00:02Z",
            "2024-01-01T00:00:05Z",
        ]))

        self.assertEqual(result["valid_timestamps"], 5)
        self.assertEqual(result["duplicate_timestamps"], 1)
        self.assertEqual(result["median_interval_seconds"], 1.0)
        self.assertEqual(result["gap_count"], 1)
        self.assertEqual(result["estimated_missing_intervals"], 2)

    def test_recent_csv_loader_returns_only_the_tail_rows(self):
        with tempfile.TemporaryDirectory() as directory:
            csv_path = Path(directory) / "telemetry.csv"
            csv_path.write_text(
                "timestamp,value\n2024-01-01,1\n2024-01-02,2\n2024-01-03,3\n2024-01-04,4\n",
                encoding="utf-8",
            )

            result = load_recent_data(csv_path, max_rows=2)

        self.assertEqual(result["value"].tolist(), [3, 4])
        self.assertEqual(result["timestamp"].tolist(), ["2024-01-03", "2024-01-04"])

    def test_java_version_parser_supports_legacy_and_current_formats(self):
        self.assertEqual(_parse_java_major_version('openjdk version "17.0.10" 2024-01-16'), (17, "17.0.10"))
        self.assertEqual(_parse_java_major_version('java version "1.8.0_402"'), (8, "1.8.0_402"))
        self.assertEqual(_parse_java_major_version('java version "25.0.1"'), (25, "25.0.1"))

    @patch("backend.processing.spark_etl.subprocess.run")
    def test_spark_preflight_explains_unsupported_java(self, run_process):
        run_process.return_value = Mock(stdout="", stderr='openjdk version "25.0.1"')
        with self.assertRaisesRegex(RuntimeError, "Java 8, 11 ou 17"):
            _check_java_runtime()

    @patch.dict(os.environ, {"JAVA_HOME": "C:/Java17"})
    @patch("backend.processing.spark_etl.sys.platform", "win32")
    @patch("backend.processing.spark_etl.Path.is_file", return_value=True)
    def test_java_home_selects_the_explicit_windows_runtime(self, _is_file):
        self.assertEqual(Path(_java_executable()), Path("C:/Java17/bin/java.exe"))

    def test_etl_validates_source_before_java_runtime(self):
        with self.assertRaisesRegex(ValueError, "input_format"):
            process_telemetry("missing.csv", "unused", "invalid")
        with self.assertRaises(FileNotFoundError):
            process_telemetry("missing.csv", "unused", "csv")

    def test_spark_session_enables_delta_extensions_and_catalog(self):
        builder = Mock()
        builder.appName.return_value = builder
        builder.master.return_value = builder
        builder.config.return_value = builder
        expected_session = object()
        configured_builder = Mock()
        configured_builder.getOrCreate.return_value = expected_session
        configure_delta = Mock(return_value=configured_builder)
        delta_module = types.ModuleType("delta")
        delta_module.configure_spark_with_delta_pip = configure_delta
        pyspark_sql_module = types.ModuleType("pyspark.sql")
        pyspark_sql_module.SparkSession = types.SimpleNamespace(builder=builder)

        with patch.dict(sys.modules, {"delta": delta_module, "pyspark.sql": pyspark_sql_module}):
            session = _create_spark_session()

        self.assertIs(session, expected_session)
        builder.config.assert_any_call(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension",
        )
        builder.config.assert_any_call(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        builder.config.assert_any_call(
            "spark.jars.repositories",
            "https://repo.maven.apache.org/maven2",
        )
        configure_delta.assert_called_once_with(builder)

    def test_quality_summary_marks_failed_expectations(self):
        validation = Mock(success=False, result={"element_count": 10, "unexpected_count": 1})

        result = _summarize_quality_checks([("silver_timestamp_not_null", validation)])

        self.assertFalse(result["success"])
        self.assertEqual(
            result["expectations"],
            [{
                "name": "silver_timestamp_not_null",
                "success": False,
                "element_count": 10,
                "unexpected_count": 1,
            }],
        )

    def test_gold_metrics_are_aggregated_with_quoted_spark_sql(self):
        query = _gold_daily_metrics_query(["TP2", "sensor value"])

        self.assertIn("COUNT(1) AS `record_count`", query)
        self.assertIn("AVG(`TP2`) AS `TP2_mean`", query)
        self.assertIn("STDDEV(`sensor value`) AS `sensor value_stddev`", query)
        self.assertIn("GROUP BY `event_date`", query)

    def test_delta_layers_publish_silver_and_gold_only_after_quality_passes(self):
        class FakeWriter:
            def __init__(self, path_name, writes):
                self.path_name = path_name
                self.writes = writes

            def format(self, _format):
                return self

            def mode(self, _mode):
                return self

            def partitionBy(self, _column):
                return self

            def save(self, _path):
                self.writes.append(self.path_name)

        class FakeFrame:
            def __init__(self, path_name, writes):
                self.write = FakeWriter(path_name, writes)

        writes = []
        bronze = FakeFrame("bronze", writes)
        silver = FakeFrame("silver", writes)
        gold = FakeFrame("gold", writes)

        def validate(_silver, _gold):
            self.assertEqual(writes, ["bronze"])
            return {"success": False, "expectations": [{"name": "check", "success": False}]}

        with (
            patch(
                "backend.processing.spark_etl._write_bronze_idempotently",
                side_effect=lambda _frame, _path: writes.append("bronze"),
            ),
            patch(
                "backend.processing.spark_etl._validate_with_great_expectations",
                side_effect=validate,
            ),
        ):
            result = _write_delta_layers(bronze, silver, gold, "bronze", "silver", "gold")

        self.assertFalse(result["success"])
        self.assertEqual(writes, ["bronze"])

    def test_delta_layers_publish_silver_and_gold_after_quality_passes(self):
        writes = []
        bronze = self._fake_delta_frame("bronze", writes)
        silver = self._fake_delta_frame("silver", writes)
        gold = self._fake_delta_frame("gold", writes)

        def validate(_silver, _gold):
            self.assertEqual(writes, ["bronze"])
            return {"success": True, "expectations": []}

        with (
            patch(
                "backend.processing.spark_etl._write_bronze_idempotently",
                side_effect=lambda _frame, _path: writes.append("bronze"),
            ),
            patch(
                "backend.processing.spark_etl._validate_with_great_expectations",
                side_effect=validate,
            ),
        ):
            result = _write_delta_layers(bronze, silver, gold, "bronze", "silver", "gold")

        self.assertTrue(result["success"])
        self.assertEqual(writes, ["bronze", "silver", "gold"])

    @staticmethod
    def _fake_delta_frame(path_name, writes):
        class FakeWriter:
            def format(self, _format):
                return self

            def mode(self, _mode):
                return self

            def partitionBy(self, _column):
                return self

            def save(self, _path):
                writes.append(path_name)

        class FakeFrame:
            write = FakeWriter()

        return FakeFrame()

    def test_delta_layers_forward_gold_duty_cycle_to_validation(self):
        writes = []
        bronze = self._fake_delta_frame("bronze", writes)
        silver = self._fake_delta_frame("silver", writes)
        gold = self._fake_delta_frame("gold", writes)
        hourly = self._fake_delta_frame("hourly", writes)
        summary = self._fake_delta_frame("summary", writes)
        duty = self._fake_delta_frame("duty", writes)
        captured = {}

        def validate(_silver, _gold, _hourly=None, _summary=None, _duty=None):
            captured["duty"] = _duty
            return {"success": True, "expectations": []}

        with (
            patch(
                "backend.processing.spark_etl._write_bronze_idempotently",
                side_effect=lambda _frame, _path: writes.append("bronze"),
            ),
            patch(
                "backend.processing.spark_etl._validate_with_great_expectations",
                side_effect=validate,
            ),
        ):
            result = _write_delta_layers(
                bronze,
                silver,
                gold,
                "bronze",
                "silver",
                "gold",
                extra_gold_layers={
                    "gold_hourly": (hourly, "gold_hourly"),
                    "gold_sensor_summary": (summary, "gold_sensor_summary"),
                    "gold_duty_cycle": (duty, "gold_duty_cycle"),
                },
            )

        self.assertTrue(result["success"])
        self.assertIs(captured["duty"], duty)
        self.assertIn("duty", writes)

    def test_duty_cycle_signal_columns_selects_only_duty_cycle_columns(self):
        from backend.processing.spark_etl import _duty_cycle_signal_columns

        class FakeFrame:
            columns = ["event_date", "record_count", "COMP_duty_cycle", "LPS_duty_cycle"]

        self.assertEqual(
            _duty_cycle_signal_columns(FakeFrame()),
            ["COMP_duty_cycle", "LPS_duty_cycle"],
        )
        self.assertEqual(_duty_cycle_signal_columns(object()), [])

    def test_existing_bronze_uses_insert_only_merge_by_event_id(self):
        calls = []

        class FakeMerge:
            def alias(self, name):
                calls.append(("alias", name))
                return self

            def merge(self, _source, condition):
                calls.append(("merge", condition))
                return self

            def whenNotMatchedInsertAll(self):
                calls.append(("insert_only",))
                return self

            def execute(self):
                calls.append(("execute",))

        class FakeDeltaTable:
            @staticmethod
            def isDeltaTable(_spark, _path):
                return True

            @staticmethod
            def forPath(_spark, _path):
                return FakeMerge()

        class FakeReader:
            def format(self, _format):
                return self

            def load(self, _path):
                return Mock(columns=["event_id"])

        class FakeFrame:
            sparkSession = Mock(read=FakeReader())
            write = Mock()

            def dropDuplicates(self, columns):
                self.deduplicated_by = columns
                return self

            def alias(self, _name):
                return self

        delta_module = types.ModuleType("delta")
        delta_module.__path__ = []
        delta_tables_module = types.ModuleType("delta.tables")
        delta_tables_module.DeltaTable = FakeDeltaTable

        with patch.dict(sys.modules, {"delta": delta_module, "delta.tables": delta_tables_module}):
            bronze = FakeFrame()
            _write_bronze_idempotently(bronze, "bronze")

        self.assertEqual(bronze.deduplicated_by, ["event_id"])
        self.assertIn(("merge", "target.event_id = source.event_id"), calls)
        self.assertIn(("insert_only",), calls)
        self.assertIn(("execute",), calls)
        bronze.write.format.assert_not_called()

    def test_existing_bronze_without_event_id_fails_without_overwrite(self):
        class FakeDeltaTable:
            @staticmethod
            def isDeltaTable(_spark, _path):
                return True

        class FakeReader:
            def format(self, _format):
                return self

            def load(self, _path):
                return Mock(columns=["timestamp", "TP2"])

        class FakeFrame:
            sparkSession = Mock(read=FakeReader())
            write = Mock()

            def dropDuplicates(self, _columns):
                return self

        delta_module = types.ModuleType("delta")
        delta_module.__path__ = []
        delta_tables_module = types.ModuleType("delta.tables")
        delta_tables_module.DeltaTable = FakeDeltaTable

        with patch.dict(sys.modules, {"delta": delta_module, "delta.tables": delta_tables_module}):
            with self.assertRaisesRegex(ValueError, "has no event_id"):
                _write_bronze_idempotently(FakeFrame(), "bronze")


    def test_gps_metadata_is_excluded_from_model_features(self):
        frame = pd.DataFrame({
            "timestamp": ["2022-01-01 00:00:00"],
            "event_id": ["sample-event"],
            "TP2": [1.0],
            "gpsLong": [-8.6],
            "gpsLat": [41.2],
            "gpsQuality": [1],
            "gpsSpeed": [0.0],
        })

        features = feature_frame(frame)

        self.assertIn("TP2", features.columns)
        self.assertIn("gpsSpeed", features.columns)
        self.assertNotIn("event_id", features.columns)
        self.assertNotIn("gpsLong", features.columns)
        self.assertNotIn("gpsLat", features.columns)
        self.assertNotIn("gpsQuality", features.columns)

    def test_training_rejects_invalid_limits_and_missing_source(self):
        missing_file = Path("missing-training-data.csv")
        with self.assertRaisesRegex(ValueError, "max_samples"):
            train_from_csv(missing_file, max_samples=1)
        with self.assertRaisesRegex(ValueError, "chunk_size"):
            train_from_csv(missing_file, chunk_size=0)
        with self.assertRaises(FileNotFoundError):
            train_from_csv(missing_file)

    def test_spark_mllib_training_rejects_invalid_model_settings(self):
        with self.assertRaisesRegex(ValueError, "k must be at least 2"):
            train_spark_mllib("missing-silver", k=1)
        with self.assertRaisesRegex(ValueError, "validation_fraction"):
            train_spark_mllib("missing-silver", validation_fraction=0.5)
        with self.assertRaisesRegex(ValueError, "anomaly_quantile"):
            train_spark_mllib("missing-silver", anomaly_quantile=1.0)

    def test_severity_threshold_boundaries(self):
        self.assertEqual(_severity_for_deviation(2.99), "info")
        self.assertEqual(_severity_for_deviation(3.0), "warning")
        self.assertEqual(_severity_for_deviation(4.99), "warning")
        self.assertEqual(_severity_for_deviation(5.0), "critical")

    def test_alert_sort_modes(self):
        rows = [
            {"timestamp": "2024-01-01T00:00:00", "severity": "info", "anomaly_score": 0.9},
            {"timestamp": "2024-01-03T00:00:00", "severity": "warning", "anomaly_score": 0.4},
            {"timestamp": "2024-01-02T00:00:00", "severity": "critical", "anomaly_score": 0.3},
        ]

        self.assertEqual(_sort_alerts(rows, "score")[0]["anomaly_score"], 0.9)
        self.assertEqual(_sort_alerts(rows, "newest")[0]["timestamp"], "2024-01-03T00:00:00")
        self.assertEqual(_sort_alerts(rows, "severity")[0]["severity"], "critical")

    @patch("backend.api.main.dashboard")
    def test_report_summary_includes_severity_thresholds(self, dashboard):
        dashboard.return_value = {
            "source": "sample.csv",
            "period": {"start": None, "end": None},
            "timestamp_quality": {
                "valid_timestamps": 0,
                "duplicate_timestamps": 0,
                "median_interval_seconds": None,
                "gap_count": 0,
                "estimated_missing_intervals": 0,
            },
            "rows_analyzed": 0,
            "anomaly_count": 0,
            "anomaly_rate": 0.0,
            "health_score": 100.0,
            "anomalies": [],
            "sensor_summary": {},
        }

        result = report_summary(source="csv")

        self.assertEqual(result["severity_thresholds"]["warning"], 3.0)
        self.assertEqual(result["severity_thresholds"]["critical"], 5.0)
        self.assertEqual(result["severity_thresholds"]["unit"], "robust_deviation")

    def test_endpoint_exposes_active_parameters(self):
        response = TestClient(app).get("/api/model/config")

        self.assertEqual(response.status_code, 200)
        payload = response.json()
        self.assertEqual(payload["contamination"], 0.01)
        self.assertEqual(payload["n_estimators"], 200)
        self.assertEqual(payload["max_training_samples"], 100_000)
        self.assertEqual(payload["training_chunk_size"], 100_000)
        self.assertLess(payload["warning_deviation_threshold"], payload["critical_deviation_threshold"])

    def test_prometheus_endpoint_exposes_http_and_process_metrics(self):
        client = TestClient(app)
        self.assertEqual(client.get("/api/health").status_code, 200)

        response = client.get("/metrics")

        self.assertEqual(response.status_code, 200)
        self.assertIn("http_requests_total", response.text)
        self.assertIn("http_request_duration_seconds_bucket", response.text)
        self.assertIn("pm_kafka_archived_events", response.text)
        self.assertIn("pm_gold_available", response.text)
        self.assertIn("pm_quality_passed", response.text)
        self.assertIn("pm_spark_mllib_available", response.text)
        if sys.platform != "win32":
            self.assertIn("process_resident_memory_bytes", response.text)

    @patch("backend.api.main.SPARK_MLLIB_METADATA_PATH")
    def test_spark_mllib_status_reports_missing_model_explicitly(self, metadata_path):
        metadata_path.is_file.return_value = False

        response = TestClient(app).get("/api/model/spark-mllib")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json(), {"available": False, "metadata": None})

    def test_non_finite_severity_threshold_is_rejected(self):
        environment = os.environ.copy()
        environment["WARNING_DEVIATION_THRESHOLD"] = "NaN"
        result = subprocess.run(
            [sys.executable, "-c", "import backend.ml.pipeline"],
            env=environment,
            capture_output=True,
            text=True,
        )

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("WARNING_DEVIATION_THRESHOLD", result.stderr)

    def test_invalid_threshold_order_is_rejected(self):
        environment = os.environ.copy()
        environment["WARNING_DEVIATION_THRESHOLD"] = "6"
        environment["CRITICAL_DEVIATION_THRESHOLD"] = "5"
        result = subprocess.run(
            [sys.executable, "-c", "import backend.ml.pipeline"],
            env=environment,
            capture_output=True,
            text=True,
        )

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("seuils de deviation", result.stderr)

    def test_invalid_numeric_environment_values_are_rejected(self):
        invalid_settings = (
            ("CONTAMINATION", "NaN"),
            ("CONTAMINATION", "0.8"),
            ("N_ESTIMATORS", "0"),
            ("MAX_TRAINING_SAMPLES", "1"),
            ("TRAINING_CHUNK_SIZE", "0"),
        )
        for name, value in invalid_settings:
            with self.subTest(name=name, value=value):
                environment = os.environ.copy()
                environment[name] = value
                result = subprocess.run(
                    [sys.executable, "-c", "import backend.ml.pipeline"],
                    env=environment,
                    capture_output=True,
                    text=True,
                )
                self.assertNotEqual(result.returncode, 0)

    def test_environment_overrides_are_used_by_api(self):
        environment = os.environ.copy()
        environment.update({
            "CONTAMINATION": "0.03",
            "N_ESTIMATORS": "120",
            "MAX_TRAINING_SAMPLES": "24000",
            "TRAINING_CHUNK_SIZE": "5000",
            "WARNING_DEVIATION_THRESHOLD": "2.5",
            "CRITICAL_DEVIATION_THRESHOLD": "4.5",
        })
        script = (
            "import json; from backend.api.main import model_config; "
            "print(json.dumps(model_config()))"
        )
        result = subprocess.run(
            [sys.executable, "-c", script],
            env=environment,
            capture_output=True,
            text=True,
        )

        self.assertEqual(result.returncode, 0, result.stderr)
        payload = json.loads(result.stdout)
        self.assertEqual(payload["contamination"], 0.03)
        self.assertEqual(payload["n_estimators"], 120)
        self.assertEqual(payload["max_training_samples"], 24_000)
        self.assertEqual(payload["training_chunk_size"], 5_000)
        self.assertEqual(payload["warning_deviation_threshold"], 2.5)
        self.assertEqual(payload["critical_deviation_threshold"], 4.5)


if __name__ == "__main__":
    unittest.main()
