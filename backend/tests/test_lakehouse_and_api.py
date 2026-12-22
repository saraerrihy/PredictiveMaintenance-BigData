"""Unit tests for Gold Spark SQL analytics, Delta reader, provenance, and new API endpoints."""

from __future__ import annotations

import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from fastapi.testclient import TestClient
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from backend.api.main import app
from backend.ingestion.dataset_provenance import inspect_dataset_provenance
from backend.processing.analytics_sql import (
    gold_daily_metrics_query,
    gold_duty_cycle_query,
    gold_hourly_metrics_query,
    gold_sensor_summary_query,
)
from backend.processing.delta_reader import active_delta_files, delta_table_metadata, read_delta_table


def _write_fake_delta_table(table_dir: Path, commits: list[tuple[list[dict], list[str]]]) -> None:
    """Create a real Parquet-backed Delta table snapshot with commit logs.

    Each commit tuple is (rows_to_add, relative_paths_to_remove).
    """
    table_dir.mkdir(parents=True, exist_ok=True)
    log_dir = table_dir / "_delta_log"
    log_dir.mkdir(exist_ok=True)
    for version, (rows, removes) in enumerate(commits):
        actions: list[dict] = []
        for rel in removes:
            actions.append({"remove": {"path": rel}})
        if rows:
            rel_path = f"part-{version:05d}.parquet"
            pq.write_table(pa.Table.from_pylist(rows), table_dir / rel_path)
            actions.append({"add": {"path": rel_path, "partitionValues": {}}})
        commit_file = log_dir / f"{version:020d}.json"
        commit_file.write_text("\n".join(json.dumps(item) for item in actions), encoding="utf-8")


class LakehouseAndApiTests(unittest.TestCase):
    def test_analytics_sql_builders_quote_identifiers_and_handle_duty_cycle(self):
        daily_sql = gold_daily_metrics_query(["TP2", "odd`col"])
        self.assertIn("`odd``col`", daily_sql)
        self.assertIn("GROUP BY `event_date`", daily_sql)

        hourly_sql = gold_hourly_metrics_query(["TP2", "Oil_temperature"])
        self.assertIn("HOUR(`timestamp`) AS `event_hour`", hourly_sql)
        self.assertIn("GROUP BY `event_date`, HOUR(`timestamp`)", hourly_sql)

        summary_sql = gold_sensor_summary_query(["TP2", "TP3"])
        self.assertIn("UNION ALL", summary_sql)
        self.assertIn("PERCENTILE_APPROX(`TP2`, 0.99)", summary_sql)

        duty_sql = gold_duty_cycle_query(["TP2", "COMP", "LPS"])
        self.assertIsNotNone(duty_sql)
        self.assertIn("`COMP_duty_cycle`", duty_sql)
        self.assertIn("`LPS_duty_cycle`", duty_sql)
        self.assertIsNone(gold_duty_cycle_query(["TP2", "TP3"]))

        with self.assertRaises(ValueError):
            gold_daily_metrics_query([])
        with self.assertRaises(ValueError):
            gold_hourly_metrics_query([])
        with self.assertRaises(ValueError):
            gold_sensor_summary_query([])

    def test_delta_reader_replays_add_remove_commits_and_blocks_traversal(self):
        with tempfile.TemporaryDirectory() as directory:
            table_dir = Path(directory) / "gold"
            _write_fake_delta_table(
                table_dir,
                [
                    ([{"event_date": "2024-01-01", "record_count": 10}], []),
                    ([{"event_date": "2024-01-02", "record_count": 20}], ["part-00000.parquet"]),
                ],
            )
            meta = delta_table_metadata(table_dir)
            frame = read_delta_table(table_dir)
            self.assertEqual(meta["version"], 1)
            self.assertEqual(meta["active_files"], 1)
            self.assertEqual(frame.to_dict(orient="records"), [{"event_date": "2024-01-02", "record_count": 20}])

            # Commit with path traversal must fail explicitly.
            traversal_log = table_dir / "_delta_log" / f"{2:020d}.json"
            traversal_log.write_text(json.dumps({"add": {"path": "../secret.parquet"}}), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "escapes table directory"):
                active_delta_files(table_dir)

    def test_dataset_provenance_classifies_columns_and_hashes_non_destructively(self):
        with tempfile.TemporaryDirectory() as directory:
            csv_path = Path(directory) / "sample.csv"
            raw_content = (
                "timestamp,TP2,gpsLong,gpsLat,gpsQuality\n"
                "2022-01-01 06:00:00,1.25,-8.65,41.21,1\n"
                "2022-01-01 06:00:01,1.30,-8.65,41.21,1\n"
            )
            csv_path.write_text(raw_content, encoding="utf-8")
            meta = inspect_dataset_provenance(csv_path, full_hash=True)
            self.assertEqual(meta["checksum"]["mode"], "full")
            self.assertEqual(meta["sensor_columns"], ["TP2"])
            self.assertEqual(meta["metadata_columns"], ["gpsLong", "gpsLat", "gpsQuality"])
            self.assertEqual(meta["first_timestamp"], "2022-01-01 06:00:00")
            self.assertEqual(csv_path.read_text(encoding="utf-8"), raw_content)

    def test_api_gold_quality_and_mllib_predictions_endpoints(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            processed = root / "processed"
            preds = root / "predictions" / "spark_mllib"
            meta_file = root / "models" / "spark_mllib" / "metadata.json"
            meta_file.parent.mkdir(parents=True)
            meta_file.write_text(json.dumps({"k": 3, "anomaly_score_threshold": 2.5}), encoding="utf-8")

            _write_fake_delta_table(
                processed / "gold",
                [([{"event_date": "2022-01-01", "record_count": 50, "TP2_mean": 1.2}], [])],
            )
            _write_fake_delta_table(
                processed / "gold_hourly",
                [([{"event_date": "2022-01-01", "event_hour": 6, "record_count": 50}], [])],
            )
            _write_fake_delta_table(
                processed / "gold_sensor_summary",
                [([{"sensor_name": "TP2", "valid_count": 50, "null_count": 0, "null_rate": 0.0, "mean_value": 1.2}], [])],
            )
            _write_fake_delta_table(
                preds,
                [(
                    [
                        {"event_id": "a", "timestamp": "2022-01-01T06:00:00", "cluster": 0, "anomaly_score": 1.1, "anomaly": 0},
                        {"event_id": "b", "timestamp": "2022-01-01T06:00:05", "cluster": 2, "anomaly_score": 4.2, "anomaly": 1},
                    ],
                    [],
                )],
            )
            (processed / "quality.json").write_text(
                json.dumps({"source": "fixture.csv", "valid_rows": 50, "great_expectations": {"success": True, "expectations": []}}),
                encoding="utf-8",
            )

            with (
                patch("backend.api.main.PROCESSED_DATA_DIR", processed),
                patch("backend.api.main.SPARK_MLLIB_PREDICTIONS_PATH", preds),
                patch("backend.api.main.SPARK_MLLIB_METADATA_PATH", meta_file),
            ):
                client = TestClient(app)
                gold_resp = client.get("/api/analytics/gold")
                quality_resp = client.get("/api/analytics/quality")
                pred_all = client.get("/api/model/spark-mllib/predictions")
                pred_anom = client.get("/api/model/spark-mllib/predictions?only_anomalies=true")
                metrics_resp = client.get("/metrics")

            self.assertEqual(gold_resp.status_code, 200, gold_resp.text)
            gold_payload = gold_resp.json()
            self.assertTrue(gold_payload["available"])
            self.assertEqual(len(gold_payload["daily_metrics"]), 1)
            self.assertEqual(len(gold_payload["hourly_metrics"]), 1)
            self.assertEqual(len(gold_payload["sensor_summary"]), 1)

            self.assertEqual(quality_resp.status_code, 200, quality_resp.text)
            self.assertTrue(quality_resp.json()["available"])
            self.assertTrue(quality_resp.json()["report"]["great_expectations"]["success"])

            self.assertEqual(pred_all.status_code, 200, pred_all.text)
            self.assertEqual(pred_all.json()["total"], 2)
            self.assertEqual(pred_all.json()["anomaly_count"], 1)
            self.assertEqual(pred_all.json()["items"][0]["event_id"], "b")

            self.assertEqual(pred_anom.status_code, 200, pred_anom.text)
            self.assertEqual(pred_anom.json()["total"], 1)
            self.assertEqual(pred_anom.json()["items"][0]["event_id"], "b")

            self.assertIn("pm_gold_available 1.0", metrics_resp.text)
            self.assertIn("pm_quality_passed 1.0", metrics_resp.text)
            self.assertIn("pm_spark_mllib_available 1.0", metrics_resp.text)


if __name__ == "__main__":
    unittest.main()
