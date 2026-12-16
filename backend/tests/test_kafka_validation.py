import unittest

from backend.ingestion.kafka_consumer import consume_topic
from backend.ingestion.kafka_producer import publish_csv
from backend.ml.pipeline import DEFAULT_DATA


class KafkaConfigValidationTests(unittest.TestCase):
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


if __name__ == "__main__":
    unittest.main()
