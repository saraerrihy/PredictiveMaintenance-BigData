"""Shared Kafka client settings."""

import os


def read_kafka_api_version() -> tuple[int, int, int] | None:
    raw_version = os.getenv("KAFKA_API_VERSION")
    if raw_version is None or not raw_version.strip():
        return None
    parts = raw_version.split(".")
    if len(parts) != 3 or any(not part.isdigit() for part in parts):
        raise ValueError("KAFKA_API_VERSION must have the form major.minor.patch")
    return tuple(int(part) for part in parts)
