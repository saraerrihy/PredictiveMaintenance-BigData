"""Consume Kafka telemetry events into durable daily JSONL files."""

import argparse
from collections import defaultdict
import csv
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import time

from kafka import KafkaConsumer

from backend.ingestion.kafka_config import read_kafka_api_version


def _normalize_csv_header(csv_header: list[str]) -> list[str]:
    """Use the named column when MetroPT3(AirCompressor).csv prefixes an index."""
    normalized = list(csv_header)
    if normalized and "timestamp" in normalized and normalized[0] != "timestamp":
        normalized = normalized[1:]
    return normalized


def _decode_event(message, input_format: str = "json", csv_header: list[str] | None = None) -> dict | None:
    if message.value is None:
        raise ValueError("event value cannot be empty")
    value = message.value.decode("utf-8")
    if input_format == "csv":
        if not csv_header:
            raise ValueError("CSV input requires a header from the source dataset")
        if len(csv_header) and "timestamp" in csv_header and csv_header[0] != "timestamp":
            csv_header = list(csv_header[1:])
        elif csv_header and csv_header[0] == "timestamp":
            csv_header = list(csv_header)
        values = next(csv.reader([value], strict=True))
        if len(values) == len(csv_header) + 1 and csv_header and csv_header[0] == "timestamp":
            # The upstream MetroPT CSV starts with an unnamed row index column;
            # drop it so timestamp and sensor values stay aligned.
            values = values[1:]
        if values == csv_header:
            return None
        if len(values) != len(csv_header):
            raise ValueError("CSV record does not match the source header")
        record = dict(zip(csv_header, values))
        timestamp = record.pop("timestamp", "")
        datetime.fromisoformat(str(timestamp).replace("Z", "+00:00"))
        sensors = {}
        for name, raw_value in record.items():
            if raw_value == "":
                sensors[name] = None
                continue
            try:
                number = float(raw_value)
            except ValueError as exc:
                raise ValueError(f"CSV sensor value is not numeric: {name}") from exc
            if not math.isfinite(number):
                raise ValueError(f"CSV sensor value is not finite: {name}")
            sensors[name] = number
        canonical = json.dumps(
            {"timestamp": timestamp, "sensors": sensors},
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        )
        return {
            "event_id": hashlib.sha256(canonical.encode("utf-8")).hexdigest(),
            "timestamp": timestamp,
            "source": "metropt_kafka_connect",
            "sensors": sensors,
        }
    if input_format != "json":
        raise ValueError("input_format must be json or csv")

    payload = json.loads(value)
    if not isinstance(payload, dict):
        raise ValueError("event must be a JSON object")
    if not isinstance(payload.get("event_id"), str) or not payload["event_id"]:
        raise ValueError("event_id is required")
    if not isinstance(payload.get("sensors"), dict):
        raise ValueError("sensors must be a JSON object")
    datetime.fromisoformat(str(payload.get("timestamp", "")).replace("Z", "+00:00"))
    return payload


def default_dataset_path() -> str:
    """Resolve the configured dataset, falling back to the bundled MetroPT CSV.

    Supports both legacy ``dataset_train.csv`` and ``MetroPT3(AirCompressor).csv``
    without renaming or duplicating the raw file.
    """
    configured = os.getenv("DATASET_PATH")
    if configured:
        return configured
    candidates = [
        Path("data/raw/dataset_train.csv"),
        Path("data/raw/MetroPT3(AirCompressor).csv"),
        Path(__file__).resolve().parents[2] / "data" / "raw" / "dataset_train.csv",
        Path(__file__).resolve().parents[2] / "data" / "raw" / "MetroPT3(AirCompressor).csv",
    ]
    for candidate in candidates:
        if candidate.is_file():
            return str(candidate)
    return str(candidates[0])


def _read_csv_header(path: str | Path) -> list[str]:
    with Path(path).open("r", encoding="utf-8-sig", newline="") as source:
        header = next(csv.reader(source), [])
    header = _normalize_csv_header(header)
    if not header or "timestamp" not in header or len(header) != len(set(header)):
        raise ValueError("CSV header must contain unique columns including timestamp")
    return header


def _append_jsonl(path: Path, records: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8", newline="\n") as output:
        for record in records:
            output.write(json.dumps(record, allow_nan=False, separators=(",", ":")) + "\n")
        output.flush()
        os.fsync(output.fileno())


def consume_topic(
    topic: str,
    bootstrap_servers: str,
    output_dir: str,
    group_id: str = "metropt-jsonl-archive",
    max_messages: int = 0,
    poll_timeout_ms: int = 1_000,
    input_format: str = "json",
    csv_header: list[str] | None = None,
    idle_timeout_seconds: float | None = None,
) -> dict:
    if max_messages < 0 or poll_timeout_ms < 1:
        raise ValueError("max_messages cannot be negative and poll_timeout_ms must be positive")
    if idle_timeout_seconds is not None and (
        not math.isfinite(idle_timeout_seconds) or idle_timeout_seconds <= 0
    ):
        raise ValueError("idle_timeout_seconds must be finite and positive")
    if input_format not in {"json", "csv"}:
        raise ValueError("input_format must be json or csv")
    if input_format == "csv" and not csv_header:
        raise ValueError("CSV input requires a header from the source dataset")
    topic = topic.strip()
    group_id = group_id.strip()
    servers = [server.strip() for server in bootstrap_servers.split(",") if server.strip()]
    if not topic:
        raise ValueError("topic cannot be empty")
    if not group_id:
        raise ValueError("group_id cannot be empty")
    if not servers:
        raise ValueError("at least one Kafka bootstrap server is required")
    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=servers,
        group_id=group_id,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        client_id="metropt-jsonl-consumer",
        api_version=read_kafka_api_version(),
    )
    root = Path(output_dir)
    received = written = invalid = 0
    last_message_at = time.monotonic()
    try:
        while not max_messages or received < max_messages:
            records = consumer.poll(timeout_ms=poll_timeout_ms, max_records=min(1_000, max_messages - received) if max_messages else 1_000)
            if not records:
                if (
                    idle_timeout_seconds is not None
                    and time.monotonic() - last_message_at >= idle_timeout_seconds
                ):
                    break
                continue
            last_message_at = time.monotonic()
            daily_events: dict[str, list[dict]] = defaultdict(list)
            dead_letters = []
            for messages in records.values():
                for message in messages:
                    received += 1
                    try:
                        event = _decode_event(message, input_format, csv_header)
                        if event is None:
                            continue
                        event_date = str(event["timestamp"])[:10]
                        daily_events[event_date].append(event)
                    except (csv.Error, UnicodeDecodeError, json.JSONDecodeError, TypeError, ValueError, AttributeError) as exc:
                        invalid += 1
                        dead_letters.append({
                            "topic": message.topic,
                            "partition": message.partition,
                            "offset": message.offset,
                            "error": str(exc),
                            "raw": message.value.decode("utf-8", errors="replace") if message.value is not None else None,
                        })
            for event_date, events in daily_events.items():
                _append_jsonl(root / event_date / "events.jsonl", events)
                written += len(events)
            if dead_letters:
                _append_jsonl(root / "dead-letter" / "events.jsonl", dead_letters)
            consumer.commit()
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()

    return {"topic": topic, "received": received, "written": written, "invalid": invalid, "output": str(root)}


def main() -> None:
    parser = argparse.ArgumentParser(description="Archive Kafka telemetry events to daily JSONL files.")
    parser.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", "metropt.telemetry.raw"))
    parser.add_argument("--bootstrap-servers", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"))
    parser.add_argument("--output", default=os.getenv("KAFKA_OUTPUT_DIR", "data/ingested"))
    parser.add_argument("--group-id", default=os.getenv("KAFKA_GROUP_ID", "metropt-jsonl-archive"))
    parser.add_argument("--max-messages", type=int, default=0, help="Maximum messages for a bounded run; 0 consumes continuously")
    parser.add_argument("--input-format", choices=["json", "csv"], default="json")
    parser.add_argument(
        "--idle-timeout-seconds",
        type=float,
        default=float(os.environ["KAFKA_IDLE_TIMEOUT_SECONDS"])
        if os.getenv("KAFKA_IDLE_TIMEOUT_SECONDS")
        else None,
        help="Stop after this many seconds without messages; unset means consume continuously",
    )
    parser.add_argument(
        "--csv-header-file",
        default=default_dataset_path(),
        help="CSV file used to read the header when consuming Kafka Connect records",
    )
    args = parser.parse_args()
    csv_header = _read_csv_header(args.csv_header_file) if args.input_format == "csv" else None
    result = consume_topic(
        args.topic,
        args.bootstrap_servers,
        args.output,
        args.group_id,
        args.max_messages,
        input_format=args.input_format,
        csv_header=csv_header,
        idle_timeout_seconds=args.idle_timeout_seconds,
    )
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()


