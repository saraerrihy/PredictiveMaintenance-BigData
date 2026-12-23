"""Regression tests for the bundled MetroPT3(AirCompressor).csv layout."""

from __future__ import annotations

import os
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest import mock

from backend.ingestion.kafka_consumer import _decode_event, _read_csv_header, default_dataset_path


class MetroPT3AirCompressorLayoutTests(unittest.TestCase):
    def test_default_dataset_resolves_bundled_metropt3_file(self):
        with mock.patch.dict(os.environ, {"DATASET_PATH": ""}):
            resolved = default_dataset_path()
        self.assertTrue(resolved.endswith("MetroPT3(AirCompressor).csv"), resolved)

    def test_pipeline_default_data_supports_both_raw_file_names(self):
        source = Path(__file__).resolve().parents[1].joinpath("ml", "pipeline.py").read_text(encoding="utf-8")
        self.assertIn("MetroPT3(AirCompressor).csv", source)
        self.assertIn("dataset_train.csv", source)

    def test_unnamed_index_column_is_stripped_before_csv_decoding(self):
        header = _read_csv_header("data/raw/MetroPT3(AirCompressor).csv")
        self.assertEqual(header[0], "timestamp")
        self.assertNotIn("", header)
        row = "0,2020-02-01 00:00:00,-0.012,9.358,9.34,-0.024,9.358,53.6,0.04,1,0,1,1,0,1,1,1"
        event = _decode_event(SimpleNamespace(value=row.encode()), input_format="csv", csv_header=header)
        self.assertEqual(event["timestamp"], "2020-02-01 00:00:00")
        self.assertEqual(event["sensors"]["TP2"], -0.012)
        self.assertEqual(len(event["sensors"]), 15)

    def test_legacy_header_without_index_still_works(self):
        event = _decode_event(
            SimpleNamespace(value=b"2022-01-01 00:00:00,1.25,-8.6"),
            input_format="csv",
            csv_header=["timestamp", "TP2", "gpsLong"],
        )
        self.assertEqual(event["sensors"], {"TP2": 1.25, "gpsLong": -8.6})


if __name__ == "__main__":
    unittest.main()
