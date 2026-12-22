import os
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from backend.ingestion.kafka_consumer import _decode_event, consume_topic
from backend.ingestion.kafka_config import read_kafka_api_version
from backend.ingestion.kafka_producer import publish_csv
from backend.ingestion.stage_csv import stage_csv
from backend.ml.pipeline import DEFAULT_DATA


class KafkaConfigValidationTests(unittest.TestCase):
    def test_kafka_api_version_is_optional_and_validated(self):
        with patch.dict(os.environ, {"KAFKA_API_VERSION": ""}):
            self.assertIsNone(read_kafka_api_version())

        with patch.dict(os.environ, {"KAFKA_API_VERSION": "3.3.2"}):
            self.assertEqual(read_kafka_api_version(), (3, 3, 2))

        with patch.dict(os.environ, {"KAFKA_API_VERSION": "latest"}):
            with self.assertRaisesRegex(ValueError, "major.minor.patch"):
                read_kafka_api_version()

    def test_file_source_csv_rows_become_deterministic_events_and_skip_header(self):
        header = ["timestamp", "TP2", "gpsLong"]
        row = SimpleNamespace(value=b"2022-01-01 00:00:00,1.25,-8.6")
        repeated_row = SimpleNamespace(value=b"2022-01-01 00:00:00,1.25,-8.6")
        header_row = SimpleNamespace(value=b"timestamp,TP2,gpsLong")

        event = _decode_event(row, input_format="csv", csv_header=header)
        repeated_event = _decode_event(repeated_row, input_format="csv", csv_header=header)

        self.assertEqual(event["source"], "metropt_kafka_connect")
        self.assertEqual(event["sensors"], {"TP2": 1.25, "gpsLong": -8.6})
        self.assertEqual(event["event_id"], repeated_event["event_id"])
        self.assertIsNone(_decode_event(header_row, input_format="csv", csv_header=header))

    def test_csv_file_staging_preserves_source_and_supports_hard_link_and_sample(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "dataset.csv"
            source.write_text("timestamp,TP2\n2022-01-01,1.0\n2022-01-02,2.0\n", encoding="utf-8")
            source_before = source.read_bytes()

            try:
                full = stage_csv(source, root / "inbox")
            except RuntimeError as exc:
                self.assertIn("Use --copy", str(exc))
                full = stage_csv(source, root / "inbox", copy_file=True)
                self.assertEqual(full["method"], "copy")
            else:
                self.assertEqual(full["method"], "hard-link")
                self.assertTrue(os.path.samefile(source, full["file"]))
            sample = stage_csv(source, root / "inbox", max_rows=1)

            self.assertEqual(sample["rows_staged"], 1)
            self.assertEqual(Path(sample["file"]).read_text(encoding="utf-8").splitlines(), [
                "timestamp,TP2",
                "2022-01-01,1.0",
            ])
            self.assertEqual(source.read_bytes(), source_before)

    def test_producer_rejects_missing_topic_or_bootstrap_servers(self):
        with self.assertRaisesRegex(ValueError, "topic cannot be empty"):
            publish_csv(str(DEFAULT_DATA), " ", "localhost:9092")
        with self.assertRaisesRegex(ValueError, "bootstrap server"):
            publish_csv(str(DEFAULT_DATA), "telemetry", " , ")

    def test_consumer_rejects_invalid_connection_settings_before_connecting(self):
        with self.assertRaisesRegex(ValueError, "topic cannot be empty"):
            consume_topic("", "localhost:9092", "unused")
        with self.assertRaisesRegex(ValueError, "poll_timeout_ms"):
            consume_topic("telemetry", "localhost:9092", "unused", poll_timeout_ms=0)
        with self.assertRaisesRegex(ValueError, "bootstrap server"):
            consume_topic("telemetry", " ", "unused")

    @patch("backend.ingestion.kafka_consumer.time.monotonic", side_effect=[0, 1])
    @patch("backend.ingestion.kafka_consumer.KafkaConsumer")
    def test_consumer_stops_after_configured_idle_period(self, kafka_consumer, _monotonic):
        consumer = kafka_consumer.return_value
        consumer.poll.return_value = {}

        result = consume_topic(
            "telemetry",
            "localhost:9092",
            "unused",
            idle_timeout_seconds=1,
        )

        self.assertEqual(result["received"], 0)
        self.assertEqual(result["written"], 0)
        consumer.close.assert_called_once_with()


if __name__ == "__main__":
    unittest.main()
