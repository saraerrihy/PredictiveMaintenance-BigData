"""Stream MetroPT CSV rows to a Kafka topic as validated JSON events."""

import argparse
import hashlib
import json
import os
from pathlib import Path

import numpy as np
import pandas as pd
from kafka import KafkaProducer

from backend.ingestion.kafka_config import read_kafka_api_version
from backend.ingestion.kafka_consumer import default_dataset_path


def _json_number(value):
    if pd.isna(value):
        return None
    if isinstance(value, np.generic):
        value = value.item()
    if isinstance(value, (int, float)) and not np.isfinite(value):
        return None
    return value


def _event(timestamp, sensors: dict) -> dict:
    normalized_timestamp = timestamp.isoformat()
    payload = {"timestamp": normalized_timestamp, "sensors": sensors}
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return {
        "event_id": hashlib.sha256(canonical.encode("utf-8")).hexdigest(),
        "timestamp": normalized_timestamp,
        "source": "metropt_csv",
        "sensors": sensors,
    }


def publish_csv(
    input_path: str,
    topic: str,
    bootstrap_servers: str,
    chunk_size: int = 5_000,
    max_rows: int = 0,
) -> dict:
    source = Path(input_path)
    if not source.is_file():
        raise FileNotFoundError(f"Input CSV not found: {source}")
    if chunk_size < 1 or max_rows < 0:
        raise ValueError("chunk_size must be positive and max_rows cannot be negative")
    topic = topic.strip()
    servers = [server.strip() for server in bootstrap_servers.split(",") if server.strip()]
    if not topic:
        raise ValueError("topic cannot be empty")
    if not servers:
        raise ValueError("at least one Kafka bootstrap server is required")
    columns = pd.read_csv(source, nrows=0).columns.tolist()
    if "timestamp" not in columns:
        raise ValueError("Input CSV must contain a timestamp column")
    sensor_columns = [name for name in columns if name != "timestamp"]
    if not sensor_columns:
        raise ValueError("Input CSV has no sensor columns")

    producer = KafkaProducer(
        bootstrap_servers=servers,
        key_serializer=lambda key: key.encode("utf-8"),
        value_serializer=lambda value: json.dumps(value, allow_nan=False, separators=(",", ":")).encode("utf-8"),
        acks="all",
        retries=5,
        max_in_flight_requests_per_connection=1,
        compression_type="gzip",
        client_id="metropt-csv-producer",
        api_version=read_kafka_api_version(),
    )
    rows_read = published = invalid_timestamps = 0
    try:
        for chunk in pd.read_csv(source, chunksize=chunk_size):
            if max_rows:
                remaining = max_rows - rows_read
                if remaining <= 0:
                    break
                chunk = chunk.head(remaining)
            rows_read += len(chunk)
            timestamps = pd.to_datetime(chunk["timestamp"], errors="coerce")
            futures = []
            for values, timestamp in zip(chunk.to_dict(orient="records"), timestamps):
                if pd.isna(timestamp):
                    invalid_timestamps += 1
                    continue
                sensor_values = {
                    name: _json_number(pd.to_numeric(values.get(name), errors="coerce"))
                    for name in sensor_columns
                }
                event = _event(timestamp, sensor_values)
                futures.append(producer.send(topic, key=event["event_id"], value=event))
            producer.flush(timeout=60)
            for future in futures:
                future.get(timeout=60)
            published += len(futures)
            if max_rows and rows_read >= max_rows:
                break
    finally:
        producer.close(timeout=60)

    return {
        "source": source.name,
        "topic": topic,
        "rows_read": rows_read,
        "events_published": published,
        "invalid_timestamps": invalid_timestamps,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Publish MetroPT telemetry events to Kafka.")
    parser.add_argument("--input", default=default_dataset_path())
    parser.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", "metropt.telemetry.raw"))
    parser.add_argument("--bootstrap-servers", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"))
    parser.add_argument("--chunk-size", type=int, default=5_000)
    parser.add_argument("--max-rows", type=int, default=0, help="Maximum rows for a bounded run; 0 streams the full CSV")
    args = parser.parse_args()
    print(json.dumps(publish_csv(args.input, args.topic, args.bootstrap_servers, args.chunk_size, args.max_rows), indent=2))


if __name__ == "__main__":
    main()
