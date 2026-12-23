"""Stage MetroPT CSV data for Kafka Connect without moving the source dataset."""

import argparse
import csv
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import shutil
import uuid


def stage_csv(
    input_path: str | Path,
    inbox_path: str | Path,
    max_rows: int | None = None,
    copy_file: bool = False,
) -> dict:
    source = Path(input_path)
    if not source.is_file():
        raise FileNotFoundError(f"Input CSV not found: {source}")
    if max_rows is not None and max_rows < 1:
        raise ValueError("max_rows must be greater than or equal to 1")
    inbox = Path(inbox_path)
    inbox.mkdir(parents=True, exist_ok=True)
    staged = inbox / f"metropt-replay-{uuid.uuid4().hex}.csv"

    if max_rows is None and not copy_file:
        try:
            os.link(source, staged)
        except OSError as exc:
            raise RuntimeError(
                "Could not hard-link the source CSV into the inbox. "
                "Use --copy to explicitly copy the full dataset, or --max-rows for a bounded sample."
            ) from exc
        return {
            "file": str(staged),
            "rows_staged": None,
            "method": "hard-link",
            "source_unchanged": True,
        }

    if max_rows is None:
        shutil.copyfile(source, staged)
        return {
            "file": str(staged),
            "rows_staged": None,
            "method": "copy",
            "source_unchanged": True,
        }

    rows_written = 0
    try:
        with source.open("r", encoding="utf-8-sig", newline="") as input_file:
            reader = csv.reader(input_file)
            header = next(reader, None)
            if not header or "timestamp" not in header:
                raise ValueError("Input CSV must have a header containing timestamp")
            with staged.open("w", encoding="utf-8", newline="") as output_file:
                writer = csv.writer(output_file)
                writer.writerow(header)
                for row in reader:
                    if rows_written >= max_rows:
                        break
                    writer.writerow(row)
                    rows_written += 1
        if rows_written == 0:
            raise ValueError("Input CSV contains no telemetry rows")
    except Exception:
        staged.unlink(missing_ok=True)
        raise

    return {
        "file": str(staged),
        "rows_staged": rows_written,
        "method": "bounded-copy",
        "source_unchanged": True,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Stage MetroPT data for a Kafka Connect file-source replay.")
    parser.add_argument("--input", default=os.getenv("DATASET_PATH") or next((str(p) for p in (Path("data/raw/dataset_train.csv"), Path("data/raw/MetroPT3(AirCompressor).csv")) if p.is_file()), "data/raw/dataset_train.csv"))
    parser.add_argument("--inbox", default="data/ingestion/inbox")
    parser.add_argument("--max-rows", type=int, help="Copy only this many data rows for a bounded replay")
    parser.add_argument("--copy", action="store_true", help="Copy the full dataset instead of creating a hard link")
    args = parser.parse_args()
    result = stage_csv(args.input, args.inbox, args.max_rows, args.copy)
    result["staged_at"] = datetime.now(timezone.utc).isoformat()
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
