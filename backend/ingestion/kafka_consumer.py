"""Consume Kafka telemetry events into durable daily JSONL files."""

import argparse
from collections import defaultdict
from datetime import datetime, timezone
import json
import os
from pathlib import Path

from kafka import KafkaConsumer


def _decode_event(message) -> dict:
    if message.value is None:
        raise ValueError("event value cannot be empty")
    payload = json.loads(message.value.decode("utf-8"))
    if not isinstance(payload, dict):
        raise ValueError("event must be a JSON object")
    if not isinstance(payload.get("event_id"), str) or not payload["event_id"]:
        raise ValueError("event_id is required")
    if not isinstance(payload.get("sensors"), dict):
        raise ValueError("sensors must be a JSON object")
    datetime.fromisoformat(str(payload.get("timestamp", "")).replace("Z", "+00:00"))
    return payload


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
) -> dict:
    if max_messages < 0 or poll_timeout_ms < 1:
        raise ValueError("max_messages cannot be negative and poll_timeout_ms must be positive")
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
    )
    root = Path(output_dir)
    received = written = invalid = 0
    try:
        while not max_messages or received < max_messages:
            records = consumer.poll(timeout_ms=poll_timeout_ms, max_records=min(1_000, max_messages - received) if max_messages else 1_000)
            if not records:
                continue
            daily_events: dict[str, list[dict]] = defaultdict(list)
            dead_letters = []
            for messages in records.values():
                for message in messages:
                    received += 1
                    try:
                        event = _decode_event(message)
                        event_date = str(event["timestamp"])[:10]
                        daily_events[event_date].append(event)
                    except (UnicodeDecodeError, json.JSONDecodeError, TypeError, ValueError, AttributeError) as exc:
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
    parser.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", "compressor-telemetry"))
    parser.add_argument("--bootstrap-servers", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    parser.add_argument("--output", default=os.getenv("KAFKA_OUTPUT_DIR", "data/ingested"))
    parser.add_argument("--group-id", default=os.getenv("KAFKA_GROUP_ID", "metropt-jsonl-archive"))
    parser.add_argument("--max-messages", type=int, default=0, help="Maximum messages for a bounded run; 0 consumes continuously")
    args = parser.parse_args()
    print(json.dumps(consume_topic(args.topic, args.bootstrap_servers, args.output, args.group_id, args.max_messages), indent=2))


if __name__ == "__main__":
    main()


