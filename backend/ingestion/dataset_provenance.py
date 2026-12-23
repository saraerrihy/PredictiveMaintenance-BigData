"""Generate reproducible provenance metadata for the local MetroPT CSV dataset."""

from __future__ import annotations

import argparse
import csv
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path

from backend.telemetry import NON_SENSOR_COLUMNS


def _sha256_file(path: Path, max_bytes: int | None = None, chunk_size: int = 1024 * 1024) -> tuple[str, int]:
    digest = hashlib.sha256()
    read_total = 0
    with path.open("rb") as handle:
        while True:
            remaining = None if max_bytes is None else max_bytes - read_total
            if remaining is not None and remaining <= 0:
                break
            to_read = chunk_size if remaining is None else min(chunk_size, remaining)
            chunk = handle.read(to_read)
            if not chunk:
                break
            digest.update(chunk)
            read_total += len(chunk)
    return digest.hexdigest(), read_total


def inspect_dataset_provenance(
    dataset_path: str | Path,
    *,
    full_hash: bool = False,
    sample_bytes: int = 16 * 1024 * 1024,
    sample_rows: int = 5,
) -> dict:
    """Inspect a local CSV dataset without modifying it."""
    path = Path(dataset_path)
    if not path.is_file():
        raise FileNotFoundError(f"Dataset file not found: {path}")

    stat = path.stat()
    digest, hashed_bytes = _sha256_file(path, max_bytes=None if full_hash else sample_bytes)
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.reader(handle)
        header = next(reader, [])
        first_timestamp = None
        sample_count = 0
        timestamp_index = header.index("timestamp") if "timestamp" in header else None
        for row in reader:
            if timestamp_index is not None and first_timestamp is None and timestamp_index < len(row):
                first_timestamp = row[timestamp_index]
            sample_count += 1
            if sample_count >= sample_rows:
                break

    sensor_columns = [col for col in header if col != "timestamp" and col not in NON_SENSOR_COLUMNS]
    metadata_columns = [col for col in header if col != "timestamp" and col in NON_SENSOR_COLUMNS]
    return {
        "file_name": path.name,
        "file_size_bytes": stat.st_size,
        "modified_at": datetime.fromtimestamp(stat.st_mtime, timezone.utc).isoformat(),
        "inspected_at": datetime.now(timezone.utc).isoformat(),
        "checksum": {
            "algorithm": "sha256",
            "mode": "full" if full_hash else "prefix",
            "bytes_hashed": hashed_bytes,
            "hex": digest,
        },
        "column_count": len(header),
        "columns": header,
        "sensor_columns": sensor_columns,
        "metadata_columns": metadata_columns,
        "has_timestamp": "timestamp" in header,
        "first_timestamp": first_timestamp,
        "sample_rows_checked": sample_count,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Inspect local MetroPT CSV provenance metadata.")
    parser.add_argument("--input", default=os.getenv("DATASET_PATH") or next((str(p) for p in (Path("data/raw/dataset_train.csv"), Path("data/raw/MetroPT3(AirCompressor).csv")) if p.is_file()), "data/raw/dataset_train.csv"))
    parser.add_argument("--full-hash", action="store_true", help="Hash the entire file instead of the first 16 MiB")
    parser.add_argument("--output", type=Path, help="Optional JSON output path")
    args = parser.parse_args()
    metadata = inspect_dataset_provenance(args.input, full_hash=args.full_hash)
    encoded = json.dumps(metadata, indent=2)
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(encoded + "\n", encoding="utf-8")
    print(encoded)


if __name__ == "__main__":
    main()
