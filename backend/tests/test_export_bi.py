"""Unit tests for the Gold Delta -> SQLite BI export."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path
import tempfile
import unittest

import pyarrow as pa
import pyarrow.parquet as pq

from backend.processing.export_bi import export_gold_to_sqlite


def _write_delta_table(table_dir: Path, rows: list[dict]) -> None:
    table_dir.mkdir(parents=True, exist_ok=True)
    log_dir = table_dir / "_delta_log"
    log_dir.mkdir(exist_ok=True)
    parquet = table_dir / "part-00000.parquet"
    pq.write_table(pa.Table.from_pylist(rows), parquet)
    commit = log_dir / f"{0:020d}.json"
    commit.write_text(
        json.dumps({"add": {"path": parquet.name, "partitionValues": {}}}),
        encoding="utf-8",
    )


class ExportBiTests(unittest.TestCase):
    def test_export_writes_sqlite_tables_from_delta_snapshots(self):
        with tempfile.TemporaryDirectory() as directory:
            processed = Path(directory) / "processed"
            output = Path(directory) / "analytics" / "gold_bi.db"
            _write_delta_table(
                processed / "gold",
                [{"event_date": "2022-01-01", "record_count": 42}],
            )
            _write_delta_table(
                processed / "gold_duty_cycle",
                [{"event_date": "2022-01-01", "record_count": 42, "COMP_duty_cycle": 0.5}],
            )

            result = export_gold_to_sqlite(processed, output)

            self.assertTrue(output.is_file())
            self.assertEqual(result["tables"], {"gold": 1, "gold_duty_cycle": 1})
            self.assertIn("gold_hourly", result["skipped"])
            self.assertIn("gold_sensor_summary", result["skipped"])

            connection = sqlite3.connect(str(output))
            try:
                tables = {
                    row[0]
                    for row in connection.execute(
                        "SELECT name FROM sqlite_master WHERE type='table'"
                    )
                }
                self.assertIn("gold", tables)
                self.assertIn("gold_duty_cycle", tables)
                count = connection.execute("SELECT record_count FROM gold").fetchone()[0]
                self.assertEqual(count, 42)
            finally:
                connection.close()

    def test_export_skips_missing_tables_without_creating_database_tables(self):
        with tempfile.TemporaryDirectory() as directory:
            processed = Path(directory) / "processed"
            processed.mkdir()
            output = Path(directory) / "gold_bi.db"

            result = export_gold_to_sqlite(processed, output)

            self.assertEqual(result["tables"], {})
            self.assertEqual(
                set(result["skipped"]),
                {"gold", "gold_hourly", "gold_sensor_summary", "gold_duty_cycle"},
            )


if __name__ == "__main__":
    unittest.main()
