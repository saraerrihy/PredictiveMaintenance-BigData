"""Read a bounded recent sample from the daily Kafka JSONL archive."""

import json
from pathlib import Path

import pandas as pd


def _iter_lines_reverse(path: Path, block_size: int = 1024 * 1024):
    with path.open("rb") as stream:
        position = stream.seek(0, 2)
        remainder = b""
        while position > 0:
            size = min(block_size, position)
            position -= size
            stream.seek(position)
            block = stream.read(size) + remainder
            lines = block.split(b"\n")
            remainder = lines[0] if position > 0 else b""
            complete = lines[1:] if position > 0 else lines
            for line in reversed(complete):
                line = line.rstrip(b"\r")
                if line:
                    yield line
        if remainder.strip():
            yield remainder.rstrip(b"\r")


def _numeric_value(value):
    if value is not None and not isinstance(value, (str, int, float, bool)):
        return float("nan")
    try:
        return pd.to_numeric(value, errors="coerce")
    except (TypeError, ValueError):
        return float("nan")


def load_recent_events(archive_dir: Path, max_rows: int = 30_000) -> pd.DataFrame:
    """Load the newest unique events, flattening their sensor values into columns."""
    if max_rows < 1:
        raise ValueError("max_rows doit être supérieur ou égal à 1.")
    files = sorted(archive_dir.glob("????-??-??/events.jsonl"), reverse=True)
    if not files:
        raise FileNotFoundError(f"Aucune archive Kafka JSONL trouvée dans : {archive_dir}")

    rows = []
    seen_event_ids = set()
    for path in files:
        for raw_line in _iter_lines_reverse(path):
            try:
                event = json.loads(raw_line)
            except (UnicodeDecodeError, json.JSONDecodeError):
                continue
            if not isinstance(event, dict) or not isinstance(event.get("sensors"), dict):
                continue
            timestamp = event.get("timestamp")
            if not isinstance(timestamp, str) or not timestamp:
                continue
            event_id = event.get("event_id")
            if isinstance(event_id, str) and event_id:
                if event_id in seen_event_ids:
                    continue
                seen_event_ids.add(event_id)
            row = {"timestamp": timestamp}
            for name, value in event["sensors"].items():
                if name != "timestamp":
                    row[name] = _numeric_value(value)
            rows.append(row)
            if len(rows) >= max_rows:
                return pd.DataFrame(reversed(rows)).reset_index(drop=True)
    return pd.DataFrame(reversed(rows)).reset_index(drop=True)
