"""Register an Apache Kafka Connect FileStream source for one staged CSV."""

import argparse
import base64
import json
import os
import re
from urllib.error import HTTPError, URLError
from urllib.parse import quote
from urllib.request import Request, urlopen


def connect_auth_headers(username: str | None = None, password: str | None = None) -> dict[str, str]:
    """Build Kafka Connect REST Basic auth headers when credentials are configured."""
    username = os.getenv("KAFKA_CONNECT_USER", "") if username is None else username
    password = os.getenv("KAFKA_CONNECT_PASSWORD", "") if password is None else password
    if not username and not password:
        return {}
    if not username or not password:
        raise ValueError("KAFKA_CONNECT_USER and KAFKA_CONNECT_PASSWORD must both be set")
    encoded = base64.b64encode(f"{username}:{password}".encode("utf-8")).decode("ascii")
    return {"Authorization": f"Basic {encoded}"}


def register_file_source(
    file_path: str,
    topic: str = "metropt.telemetry.raw",
    endpoint: str = "http://127.0.0.1:8083",
    connector_name: str = "metropt-csv-source",
    username: str | None = None,
    password: str | None = None,
) -> dict:
    if not file_path.strip():
        raise ValueError("file_path cannot be empty")
    if not topic.strip():
        raise ValueError("topic cannot be empty")
    if not re.fullmatch(r"[A-Za-z0-9._-]+", connector_name):
        raise ValueError("connector_name contains unsupported characters")

    config = {
        "connector.class": "FileStreamSource",
        "tasks.max": "1",
        "file": file_path,
        "topic": topic,
    }
    url = f"{endpoint.rstrip('/')}/connectors/{quote(connector_name, safe='')}/config"
    headers = {"Content-Type": "application/json", **connect_auth_headers(username, password)}
    request = Request(
        url,
        data=json.dumps(config).encode("utf-8"),
        headers=headers,
        method="PUT",
    )
    try:
        with urlopen(request, timeout=30) as response:
            return json.loads(response.read().decode("utf-8"))
    except HTTPError as exc:
        if exc.code == 401:
            raise RuntimeError(
                "Kafka Connect rejected the request (HTTP 401); configure KAFKA_CONNECT_USER/KAFKA_CONNECT_PASSWORD"
            ) from exc
        detail = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"Kafka Connect returned HTTP {exc.code}: {detail}") from exc
    except URLError as exc:
        raise RuntimeError(f"Could not reach Kafka Connect at {endpoint}: {exc.reason}") from exc


def main() -> None:
    parser = argparse.ArgumentParser(description="Register or update a Kafka Connect FileStream CSV source.")
    parser.add_argument("--file", required=True, help="Absolute file path as mounted inside the Kafka Connect container")
    parser.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", "metropt.telemetry.raw"))
    parser.add_argument("--endpoint", default=os.getenv("CONNECT_REST_URL", "http://127.0.0.1:8083"))
    parser.add_argument("--connector-name", default="metropt-csv-source")
    parser.add_argument("--username", default=None, help="Kafka Connect Basic auth user (default: KAFKA_CONNECT_USER)")
    parser.add_argument("--password", default=None, help="Kafka Connect Basic auth password (default: KAFKA_CONNECT_PASSWORD)")
    args = parser.parse_args()
    print(json.dumps(
        register_file_source(args.file, args.topic, args.endpoint, args.connector_name, args.username, args.password),
        indent=2,
    ))


if __name__ == "__main__":
    main()
