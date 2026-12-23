"""Manual end-to-end Kappa replay proof (run inside the Airflow container).

Not collected by the default unittest run because it needs PySpark + Java 17 and
a real Delta directory. Execute with:

    docker exec predictive-maintenance-airflow-scheduler-1 \
        python -m unittest backend.tests.test_kappa_replay_manual -v
"""

from __future__ import annotations

import json
import os
from pathlib import Path
import tempfile
import unittest

RUN_SPARK_TESTS = os.getenv("RUN_SPARK_TESTS", "").strip().lower() in {"1", "true", "yes"}


@unittest.skipUnless(RUN_SPARK_TESTS, "Set RUN_SPARK_TESTS=1 in a Linux/Java 17 environment (Airflow container).")
class KappaReplayProofTests(unittest.TestCase):
    def test_replay_from_kafka_archive_is_idempotent_and_deduplicates_timestamps(self):
        from backend.processing.spark_etl import process_telemetry

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            archive = root / "ingested"
            day = archive / "2020-02-01"
            day.mkdir(parents=True)
            events = [
                # two rows with the same timestamp but different sensors
                {"event_id": "e1", "timestamp": "2020-02-01 00:00:00", "source": "metropt_kafka_connect", "sensors": {"TP2": 1.0, "TP3": 2.0}},
                {"event_id": "e2", "timestamp": "2020-02-01 00:00:00", "source": "metropt_kafka_connect", "sensors": {"TP2": 1.5, "TP3": 2.5}},
                {"event_id": "e3", "timestamp": "2020-02-01 00:00:10", "source": "metropt_kafka_connect", "sensors": {"TP2": 2.0, "TP3": 3.0}},
            ]
            (day / "events.jsonl").write_text("\n".join(json.dumps(e) for e in events), encoding="utf-8")

            output = root / "processed"
            first = process_telemetry(str(archive), str(output), "jsonl")
            second = process_telemetry(str(archive), str(output), "jsonl")

            self.assertEqual(first["input_rows"], 3)
            self.assertEqual(first["valid_rows"], 3)
            self.assertEqual(first["duplicate_timestamp_rows"], 1)
            self.assertEqual(first["duplicate_rows_removed"], 0)
            self.assertTrue(first["great_expectations"]["success"])
            self.assertEqual(second["input_rows"], 3)
            self.assertEqual(second["valid_rows"], 3)
            self.assertTrue(second["great_expectations"]["success"])

            from backend.processing.delta_reader import read_delta_table

            silver = read_delta_table(output / "silver")
            self.assertEqual(len(silver), 3)
            self.assertEqual(sorted(silver["event_id"].tolist()), ["e1", "e2", "e3"])
            bronze = read_delta_table(output / "bronze")
            self.assertEqual(len(bronze), 3)
            self.assertIn("_ingested_at", bronze.columns)
            self.assertIn("_source_file", bronze.columns)
            gold = read_delta_table(output / "gold")
            self.assertEqual(int(gold["record_count"].iloc[0]), 3)


if __name__ == "__main__":
    unittest.main()
