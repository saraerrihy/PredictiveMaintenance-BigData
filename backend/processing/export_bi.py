"""Export active Gold Delta Lake snapshots into a SQLite database for BI (Superset).

Superset cannot read Delta Lake natively. This module materialises the latest
snapshot of every Gold table (read through ``delta_reader`` without a JVM) into a
single SQLite file so Superset can register it as an ordinary SQLAlchemy
connection and build dashboards on top of the analytical indicators.

The export is idempotent: every run replaces the tables in the target SQLite
database from the current Delta snapshots. It never modifies the Delta tables.
"""

from __future__ import annotations

import argparse
from decimal import Decimal
import json as json_module
import os
from pathlib import Path
import sqlite3

import numpy as np
import pandas as pd

from backend.processing.delta_reader import read_delta_table


ROOT = Path(__file__).resolve().parents[2]

# Each Gold table exported to SQLite. The SQLite table keeps the Delta name.
DEFAULT_TABLES: tuple[str, ...] = (
    "gold",
    "gold_hourly",
    "gold_sensor_summary",
    "gold_duty_cycle",
)


def _default_processed_dir() -> Path:
    return Path(os.getenv("PROCESSED_DATA_PATH", str(ROOT / "data" / "processed")))


def _default_output_path() -> Path:
    return Path(os.getenv("BI_SQLITE_PATH", str(ROOT / "data" / "analytics" / "gold_bi.db")))


def _sqlite_safe_value(value):
    """Convert Arrow/Decimal objects into types sqlite3 can bind."""
    if value is None:
        return None
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, np.generic):
        return value.item()
    if isinstance(value, (list, dict, tuple)):
        return json_module.dumps(value, default=str)
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass
    return value


def export_gold_to_sqlite(
    processed_dir: str | Path | None = None,
    output_path: str | Path | None = None,
    tables: tuple[str, ...] = DEFAULT_TABLES,
) -> dict:
    """Write the active snapshot of each Gold Delta table into a SQLite database.

    Returns a summary describing which tables were exported and their row counts.
    Tables whose Delta directory does not exist are skipped and reported.
    """
    processed = Path(processed_dir) if processed_dir is not None else _default_processed_dir()
    target = Path(output_path) if output_path is not None else _default_output_path()
    target.parent.mkdir(parents=True, exist_ok=True)

    connection = sqlite3.connect(str(target))
    exported: dict[str, int] = {}
    skipped: list[str] = []
    try:
        for name in tables:
            table_dir = processed / name
            if not (table_dir / "_delta_log").is_dir():
                skipped.append(name)
                continue
            frame = read_delta_table(table_dir)
            # Pandas/Arrow may return timezone-aware, Decimal or numpy scalar
            # columns that the sqlite driver cannot store directly. Coerce them
            # to JSON-friendly primitives before writing.
            for column in frame.columns:
                series = frame[column]
                if pd.api.types.is_datetime64_any_dtype(series):
                    frame[column] = series.astype(str)
                elif series.dtype == object:
                    frame[column] = series.map(_sqlite_safe_value)
            frame.to_sql(name, connection, if_exists="replace", index=False)
            exported[name] = int(len(frame))
        connection.commit()
    finally:
        connection.close()

    return {
        "database": str(target),
        "processed_dir": str(processed),
        "tables": exported,
        "skipped": skipped,
    }


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Export Gold Delta snapshots into SQLite for BI tools such as Superset."
    )
    parser.add_argument("--processed-dir", type=Path, default=None)
    parser.add_argument("--output", type=Path, default=None)
    args = parser.parse_args()
    result = export_gold_to_sqlite(args.processed_dir, args.output)
    print(json_module.dumps(result, indent=2))


if __name__ == "__main__":
    main()
