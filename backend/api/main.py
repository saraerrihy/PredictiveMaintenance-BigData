from datetime import datetime, timezone
from decimal import Decimal
import json
from functools import lru_cache
import hashlib
import math
import os
from pathlib import Path
import re
import sqlite3
import time

import numpy as np
import pandas as pd
from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest

from backend.api.schemas import (
    AlertBulkStatusResponse,
    AlertBulkStatusUpdate,
    AlertHistoryResponse,
    AlertStatusResponse,
    AlertStatusUpdate,
    DashboardResponse,
    GoldAnalyticsResponse,
    HealthResponse,
    IngestionStatusResponse,
    MetadataCatalogResponse,
    ModelConfigResponse,
    QualityReportResponse,
    RetentionPlanResponse,
    RetentionPolicyResponse,
    SparkMllibPredictionsResponse,
)
from backend.governance.metadata_catalog import build_catalog
from backend.governance.retention import effective_days, load_policy, plan_purge
from backend.ingestion.archive import load_recent_events
from backend.ml.pipeline import CONTAMINATION, CRITICAL_DEVIATION_THRESHOLD, MAX_TRAINING_SAMPLES, N_ESTIMATORS, TRAINING_CHUNK_SIZE, WARNING_DEVIATION_THRESHOLD, DEFAULT_DATA, METADATA_PATH, MODEL_PATH, TIMESTAMP, load_recent_data, score_data
from backend.processing.delta_reader import delta_table_metadata, read_delta_table
from backend.telemetry import NON_SENSOR_COLUMNS


RETENTION_POLICY_PATH = Path(
    os.getenv(
        "RETENTION_POLICY_PATH",
        str(Path(__file__).resolve().parents[2] / "docs" / "retention-policy.json"),
    )
)


app = FastAPI(title="Predictive Maintenance API", version="1.0.0")
HTTP_REQUESTS = Counter(
    "http_requests_total",
    "Total HTTP requests handled by the API.",
    ("method", "status"),
)
HTTP_REQUEST_DURATION = Histogram(
    "http_request_duration_seconds",
    "HTTP request duration in seconds.",
    ("method",),
)
PM_KAFKA_ARCHIVED_EVENTS = Gauge(
    "pm_kafka_archived_events",
    "Number of normalized Kafka events archived on disk.",
)
PM_KAFKA_DEAD_LETTER_EVENTS = Gauge(
    "pm_kafka_dead_letter_events",
    "Number of invalid Kafka events routed to dead-letter storage.",
)
PM_GOLD_AVAILABLE = Gauge(
    "pm_gold_available",
    "Whether the Gold Delta Lake daily metrics table is available (1 or 0).",
)
PM_QUALITY_PASSED = Gauge(
    "pm_quality_passed",
    "Whether the latest Great Expectations quality report passed (1 or 0).",
)
PM_SPARK_MLLIB_AVAILABLE = Gauge(
    "pm_spark_mllib_available",
    "Whether trained Spark MLlib model metadata is available (1 or 0).",
)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:5173", "http://localhost:3000"],
    allow_methods=["GET", "PATCH"],
    allow_headers=["*"],
)


# Optional API authentication. Disabled unless API_AUTH_TOKEN is set, so the
# local demo and existing tests keep working unchanged. When configured, every
# request except the health probe and Prometheus metrics must present the token
# either as ``Authorization: Bearer <token>`` or ``X-API-Key: <token>``.
API_AUTH_PUBLIC_PATHS = frozenset({"/api/health", "/metrics", "/docs", "/openapi.json", "/redoc"})


def _api_auth_enabled() -> bool:
    return bool(os.getenv("API_AUTH_TOKEN", "").strip())


@app.middleware("http")
async def enforce_optional_api_auth(request, call_next):
    expected = os.getenv("API_AUTH_TOKEN", "").strip()
    if expected and request.url.path not in API_AUTH_PUBLIC_PATHS:
        bearer = request.headers.get("authorization", "")
        token = request.headers.get("x-api-key", "")
        if bearer.lower().startswith("bearer "):
            token = bearer[7:].strip()
        if not token or token != expected:
            from fastapi.responses import JSONResponse

            response = JSONResponse(status_code=401, content={"detail": "Missing or invalid API token."})
            HTTP_REQUESTS.labels(request.method, "401").inc()
            return response
    return await call_next(request)


@app.middleware("http")
async def collect_http_metrics(request, call_next):
    if request.url.path == "/metrics":
        return await call_next(request)

    started = time.perf_counter()
    try:
        response = await call_next(request)
    except Exception:
        HTTP_REQUESTS.labels(request.method, "500").inc()
        HTTP_REQUEST_DURATION.labels(request.method).observe(time.perf_counter() - started)
        raise

    HTTP_REQUESTS.labels(request.method, str(response.status_code)).inc()
    HTTP_REQUEST_DURATION.labels(request.method).observe(time.perf_counter() - started)
    return response


def _refresh_platform_gauges() -> None:
    try:
        status = ingestion_status()
        PM_KAFKA_ARCHIVED_EVENTS.set(status["archived_events"])
        PM_KAFKA_DEAD_LETTER_EVENTS.set(status["dead_letter_events"])
    except OSError:
        pass
    gold_path = PROCESSED_DATA_DIR / "gold" / "_delta_log"
    PM_GOLD_AVAILABLE.set(1.0 if gold_path.is_dir() else 0.0)
    PM_SPARK_MLLIB_AVAILABLE.set(1.0 if SPARK_MLLIB_METADATA_PATH.is_file() else 0.0)
    quality_path = PROCESSED_DATA_DIR / "quality.json"
    if quality_path.is_file():
        try:
            report = json.loads(quality_path.read_text(encoding="utf-8"))
            passed = bool((report.get("great_expectations") or {}).get("success", False))
            PM_QUALITY_PASSED.set(1.0 if passed else 0.0)
        except (OSError, json.JSONDecodeError):
            PM_QUALITY_PASSED.set(0.0)
    else:
        PM_QUALITY_PASSED.set(0.0)


@app.get("/metrics", include_in_schema=False)
def metrics() -> Response:
    _refresh_platform_gauges()
    return Response(
        content=generate_latest(),
        media_type=CONTENT_TYPE_LATEST.split(";", 1)[0],
    )


ALERT_DB_PATH = Path(os.getenv("ALERT_DB_PATH", str(Path(__file__).resolve().parents[2] / "state" / "alerts.sqlite3")))
INGESTION_DIR = Path(os.getenv("KAFKA_OUTPUT_DIR", str(DEFAULT_DATA.parents[1] / "ingested")))
PROCESSED_DATA_DIR = Path(os.getenv("PROCESSED_DATA_PATH", str(DEFAULT_DATA.parents[1] / "processed")))
SPARK_MLLIB_METADATA_PATH = Path(
    os.getenv(
        "SPARK_MLLIB_METADATA_PATH",
        str(Path(__file__).resolve().parents[2] / "models" / "spark_mllib" / "metadata.json"),
    )
)
SPARK_MLLIB_PREDICTIONS_PATH = Path(
    os.getenv(
        "SPARK_MLLIB_PREDICTIONS_PATH",
        str(DEFAULT_DATA.parents[1] / "predictions" / "spark_mllib"),
    )
)

def dataset_path() -> Path:
    return Path(os.getenv("DATASET_PATH", str(DEFAULT_DATA)))


def _source_dataset(source: str) -> tuple[Path, str, tuple[int, ...]]:
    if source == "csv":
        path = dataset_path()
        stat = path.stat() if path.is_file() else None
        stamp = (stat.st_mtime_ns, stat.st_size) if stat else (0, 0)
        return path, "csv", stamp
    path = INGESTION_DIR
    files = sorted(path.glob("????-??-??/events.jsonl")) if path.is_dir() else []
    if not files:
        raise FileNotFoundError(f"Aucune archive Kafka disponible dans : {path}")
    stats = [archive.stat() for archive in files]
    stamp = (
        max(stat.st_mtime_ns for stat in stats),
        sum(stat.st_size for stat in stats),
        sum(stat.st_mtime_ns for stat in stats),
    )
    return path, "kafka", stamp


def _connect_alert_db() -> sqlite3.Connection:
    ALERT_DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(str(ALERT_DB_PATH), timeout=10)
    connection.execute(
        "CREATE TABLE IF NOT EXISTS alert_status ("
        "alert_id TEXT PRIMARY KEY, status TEXT NOT NULL "
        "CHECK(status IN ('new', 'acknowledged', 'resolved')), "
        "updated_at TEXT NOT NULL)"
    )
    connection.execute(
        "CREATE TABLE IF NOT EXISTS alert_status_history ("
        "history_id INTEGER PRIMARY KEY AUTOINCREMENT, "
        "alert_id TEXT NOT NULL, previous_status TEXT NOT NULL "
        "CHECK(previous_status IN ('new', 'acknowledged', 'resolved')), "
        "status TEXT NOT NULL CHECK(status IN ('new', 'acknowledged', 'resolved')), "
        "updated_at TEXT NOT NULL)"
    )
    connection.execute(
        "CREATE INDEX IF NOT EXISTS idx_alert_status_history_alert "
        "ON alert_status_history(alert_id, history_id DESC)"
    )
    connection.commit()
    return connection


def _read_alert_statuses(alert_ids: list[str]) -> dict[str, str]:
    if not alert_ids:
        return {}
    connection = _connect_alert_db()
    try:
        statuses = {}
        for start in range(0, len(alert_ids), 500):
            batch = alert_ids[start : start + 500]
            placeholders = ",".join("?" for _ in batch)
            rows = connection.execute(
                f"SELECT alert_id, status FROM alert_status WHERE alert_id IN ({placeholders})",
                batch,
            ).fetchall()
            statuses.update(rows)
        return statuses
    finally:
        connection.close()


def _model_info() -> dict:
    info = {"trained": MODEL_PATH.is_file()}
    if METADATA_PATH.is_file():
        try:
            metadata = json.loads(METADATA_PATH.read_text(encoding="utf-8"))
            if isinstance(metadata, dict):
                info.update(metadata)
            else:
                info["metadata_error"] = "Le fichier de métadonnées n’est pas un objet JSON."
        except (OSError, json.JSONDecodeError):
            info["metadata_error"] = "Métadonnées absentes ou illisibles."
    return info

def _json_number(value):
    if pd.isna(value):
        return None
    numeric = float(value)
    return numeric if np.isfinite(numeric) else None


def _json_timestamp(value):
    if value is None or pd.isna(value):
        return None
    return str(value)


def _timestamp_quality(values: pd.Series) -> dict:
    timestamps = pd.to_datetime(values, errors="coerce", utc=True).dropna().sort_values()
    intervals = timestamps.diff().dt.total_seconds().dropna()
    positive_intervals = intervals[intervals > 0]
    typical_interval = float(positive_intervals.median()) if not positive_intervals.empty else None
    gaps = intervals[intervals > typical_interval * 1.5] if typical_interval else pd.Series(dtype=float)
    estimated_missing = (
        int(sum(max(round(float(interval) / typical_interval) - 1, 0) for interval in gaps))
        if typical_interval else 0
    )
    return {
        "valid_timestamps": int(timestamps.size),
        "duplicate_timestamps": int(timestamps.duplicated().sum()),
        "median_interval_seconds": typical_interval,
        "gap_count": int(gaps.size),
        "estimated_missing_intervals": estimated_missing,
    }


def _severity_for_deviation(deviation: float) -> str:
    if deviation >= CRITICAL_DEVIATION_THRESHOLD:
        return "critical"
    if deviation >= WARNING_DEVIATION_THRESHOLD:
        return "warning"
    return "info"


def _sort_alerts(items: list[dict], sort_by: str) -> list[dict]:
    if sort_by == "newest":
        return sorted(items, key=lambda item: item.get("timestamp") or "", reverse=True)
    if sort_by == "severity":
        severity_rank = {"critical": 2, "warning": 1, "info": 0}
        return sorted(
            items,
            key=lambda item: (severity_rank.get(item.get("severity"), 0), item.get("anomaly_score") or 0),
            reverse=True,
        )
    return sorted(items, key=lambda item: item.get("anomaly_score") or 0, reverse=True)


@lru_cache(maxsize=4)
def build_dashboard(path_string: str, limit: int, model_stamp: tuple[int, int], dataset_stamp: tuple[int, ...], window_hours: int = 0, input_format: str = "csv") -> dict:
    path = Path(path_string)
    if not path.exists():
        raise FileNotFoundError(f"Dataset introuvable : {path}")

    if input_format == "kafka":
        frame = load_recent_events(path, max_rows=limit)
        if TIMESTAMP in frame.columns:
            parsed_order = pd.to_datetime(frame[TIMESTAMP], errors="coerce", utc=True)
            valid_order = parsed_order.notna()
            frame = frame.loc[valid_order].copy()
            frame["_timestamp_order"] = parsed_order.loc[valid_order]
            frame = frame.sort_values("_timestamp_order", kind="stable").drop(columns="_timestamp_order").reset_index(drop=True)
    else:
        frame = load_recent_data(path, max_rows=limit)
    if window_hours > 0 and TIMESTAMP in frame.columns:
        parsed_timestamps = pd.to_datetime(frame[TIMESTAMP], errors="coerce", utc=True)
        if parsed_timestamps.notna().any():
            cutoff = parsed_timestamps.max() - pd.Timedelta(hours=window_hours)
            frame = frame.loc[parsed_timestamps >= cutoff].reset_index(drop=True)
    if frame.empty:
        raise ValueError("Le dataset ne contient aucune ligne.")
    scored, model_status = score_data(frame)
    sensors = [
        name for name in frame.select_dtypes(include=["number", "bool"]).columns
        if name not in NON_SENSOR_COLUMNS and not str(name).startswith("Unnamed:")
    ]
    if not sensors:
        raise ValueError("Le dataset ne contient aucune colonne de capteur numÃ©rique.")

    anomaly_count = int(scored["anomaly"].sum())
    sample_size = min(1200, len(scored))
    positions = np.linspace(0, len(scored) - 1, num=sample_size, dtype=int)
    chart = []
    for position in positions:
        row = scored.iloc[position]
        point = {sensor: _json_number(row[sensor]) for sensor in sensors}
        point["timestamp"] = _json_timestamp(row.get("timestamp"))
        point["anomaly"] = int(row["anomaly"])
        point["anomaly_score"] = _json_number(row["anomaly_score"])
        chart.append(point)

    sensor_baselines = {}
    for sensor in sensors:
        values = pd.to_numeric(frame[sensor], errors="coerce").replace([np.inf, -np.inf], np.nan).dropna()
        if values.empty:
            continue
        center = float(values.median())
        scale = float((values - center).abs().median() * 1.4826)
        if not np.isfinite(scale) or scale <= 1e-12:
            scale = float(values.std(ddof=0))
        if np.isfinite(scale) and scale > 1e-12:
            sensor_baselines[sensor] = (center, scale)

    anomaly_rows = scored.loc[scored["anomaly"] == 1].sort_values("anomaly_score", ascending=False)
    anomalies = []
    for _, row in anomaly_rows.iterrows():
        item = {sensor: _json_number(row[sensor]) for sensor in sensors}
        item["timestamp"] = _json_timestamp(row.get("timestamp"))
        item["anomaly_score"] = _json_number(row["anomaly_score"])
        deviations = []
        for sensor, (center, scale) in sensor_baselines.items():
            value = row[sensor]
            if pd.isna(value) or not np.isfinite(float(value)):
                continue
            deviations.append({
                "sensor": sensor,
                "deviation_score": abs(float(value) - center) / scale,
                "baseline": _json_number(center),
                "value": _json_number(value),
            })
        deviations.sort(key=lambda part: part["deviation_score"], reverse=True)
        item["top_sensor"] = deviations[0]["sensor"] if deviations else None
        item["sensor_deviations"] = deviations[:3]
        top_deviation = deviations[0]["deviation_score"] if deviations else 0.0
        item["severity"] = _severity_for_deviation(top_deviation)
        score_key = f"{item['anomaly_score']:.8f}" if item["anomaly_score"] is not None else ""
        identity = "|".join([item["timestamp"] or "", item["top_sensor"] or "", score_key])
        item["alert_id"] = hashlib.sha256(identity.encode("utf-8")).hexdigest()[:24]
        anomalies.append(item)

    sensor_summary = {}
    for sensor in sensors:
        values = pd.to_numeric(frame[sensor], errors="coerce")
        valid = values.dropna()
        sensor_summary[sensor] = {
            "valid_rows": int(valid.size),
            "missing_rate": float(values.isna().mean()),
            "min": _json_number(valid.min()) if not valid.empty else None,
            "median": _json_number(valid.median()) if not valid.empty else None,
            "max": _json_number(valid.max()) if not valid.empty else None,
            "latest": _json_number(valid.iloc[-1]) if not valid.empty else None,
        }
    anomaly_rate = anomaly_count / len(scored)
    data_completeness = (
        sum(1 - item["missing_rate"] for item in sensor_summary.values()) / len(sensor_summary)
        if sensor_summary else 0.0
    )
    health_score = round(100 * data_completeness * (1 - anomaly_rate), 2)
    period = {"start": None, "end": None}
    if "timestamp" in scored.columns:
        timestamps = pd.to_datetime(scored["timestamp"], errors="coerce").dropna()
        if not timestamps.empty:
            period = {"start": str(timestamps.min()), "end": str(timestamps.max())}
        timestamp_quality = _timestamp_quality(scored["timestamp"])
    else:
        timestamp_quality = _timestamp_quality(pd.Series(dtype="object"))
    return {
        "source": "Archives Kafka" if input_format == "kafka" else path.name,
        "period": period,
        "timestamp_quality": timestamp_quality,
        "rows_analyzed": len(scored),
        "anomaly_count": anomaly_count,
        "anomaly_rate": anomaly_rate,
        "health_score": health_score,
        "model_status": model_status,
        "model_info": _model_info(),
        "sensors": sensors,
        "sensor_summary": sensor_summary,
        "chart": chart,
        "anomalies": anomalies,
    }


@app.get("/api/ingestion/status", response_model=IngestionStatusResponse)
def ingestion_status() -> dict:
    """Summarize archived Kafka events and invalid messages on disk."""
    archive_files = sorted(INGESTION_DIR.glob("????-??-??/events.jsonl")) if INGESTION_DIR.is_dir() else []
    archived_events = 0
    archive_bytes = 0
    latest_modified = None
    latest_mtime = 0.0
    archive_days = []
    for path in archive_files:
        stat = path.stat()
        archive_bytes += stat.st_size
        archive_days.append(path.parent.name)
        if stat.st_mtime > latest_mtime:
            latest_mtime = stat.st_mtime
            latest_modified = datetime.fromtimestamp(stat.st_mtime, timezone.utc).isoformat()
        with path.open("rb") as stream:
            for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                archived_events += chunk.count(b"\n")
    dead_letter = INGESTION_DIR / "dead-letter" / "events.jsonl"
    dead_letter_events = 0
    dead_letter_bytes = 0
    if dead_letter.is_file():
        dead_letter_bytes = dead_letter.stat().st_size
        with dead_letter.open("rb") as stream:
            for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                dead_letter_events += chunk.count(b"\n")
    return {
        "archive_available": bool(archive_files),
        "archive_days": archive_days,
        "archive_files": len(archive_files),
        "archived_events": archived_events,
        "archive_bytes": archive_bytes,
        "latest_modified": latest_modified,
        "dead_letter_available": dead_letter.is_file(),
        "dead_letter_events": dead_letter_events,
        "dead_letter_bytes": dead_letter_bytes,
    }


@app.get("/api/health", response_model=HealthResponse)
def health() -> dict:
    path = dataset_path()
    csv_available = path.is_file()
    kafka_available = any(INGESTION_DIR.glob("????-??-??/events.jsonl")) if INGESTION_DIR.is_dir() else False
    dataset_available = csv_available or kafka_available
    return {
        "status": "ok" if dataset_available else "degraded",
        "dataset_available": dataset_available,
        "dataset": path.name if csv_available else "Archives Kafka" if kafka_available else path.name,
        "model_available": MODEL_PATH.is_file(),
    }


@app.get("/api/model/config", response_model=ModelConfigResponse)
def model_config() -> dict:
    """Expose the active model settings and whether a trained model is available."""
    info = _model_info()
    return {
        "trained": MODEL_PATH.is_file(),
        "model_status": "trained" if MODEL_PATH.is_file() else "temporary",
        "contamination": CONTAMINATION,
        "n_estimators": N_ESTIMATORS,
        "max_training_samples": MAX_TRAINING_SAMPLES,
        "training_chunk_size": TRAINING_CHUNK_SIZE,
        "warning_deviation_threshold": WARNING_DEVIATION_THRESHOLD,
        "critical_deviation_threshold": CRITICAL_DEVIATION_THRESHOLD,
        "metadata": info,
    }


def _sanitize_records(frame: pd.DataFrame) -> list[dict]:
    records: list[dict] = []
    for raw_row in frame.to_dict(orient="records"):
        clean: dict = {}
        for key, value in raw_row.items():
            if value is None or (isinstance(value, float) and not math.isfinite(value)):
                clean[key] = None
            elif pd.isna(value):
                clean[key] = None
            elif isinstance(value, (pd.Timestamp, datetime)):
                clean[key] = value.isoformat()
            elif hasattr(value, "isoformat") and type(value).__name__ == "date":
                clean[key] = value.isoformat()
            elif isinstance(value, Decimal):
                num = float(value)
                clean[key] = num if math.isfinite(num) else None
            elif isinstance(value, np.generic):
                scalar = value.item()
                clean[key] = None if isinstance(scalar, float) and not math.isfinite(scalar) else scalar
            else:
                clean[key] = value
        records.append(clean)
    return records


@app.get("/api/model/spark-mllib")
def spark_mllib_model_status() -> dict:
    if not SPARK_MLLIB_METADATA_PATH.is_file():
        return {"available": False, "metadata": None}
    try:
        metadata = json.loads(SPARK_MLLIB_METADATA_PATH.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise HTTPException(status_code=503, detail="Spark MLlib model metadata is unreadable.") from exc
    return {"available": True, "metadata": metadata}


@app.get("/api/model/spark-mllib/predictions", response_model=SparkMllibPredictionsResponse)
def spark_mllib_predictions(
    only_anomalies: bool = Query(default=False),
    offset: int = Query(default=0, ge=0),
    limit: int = Query(default=50, ge=1, le=500),
) -> dict:
    """Serve scored anomaly records generated by the Spark MLlib KMeans Delta table."""
    metadata = None
    if SPARK_MLLIB_METADATA_PATH.is_file():
        try:
            metadata = json.loads(SPARK_MLLIB_METADATA_PATH.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            metadata = None
    if not (SPARK_MLLIB_PREDICTIONS_PATH / "_delta_log").is_dir():
        return {
            "available": False,
            "metadata": metadata,
            "total": 0,
            "anomaly_count": 0,
            "offset": offset,
            "limit": limit,
            "items": [],
        }
    try:
        frame = read_delta_table(SPARK_MLLIB_PREDICTIONS_PATH, sort_by="anomaly_score", ascending=False)
    except (FileNotFoundError, OSError, ValueError) as exc:
        raise HTTPException(status_code=503, detail=f"Impossible de lire les scores Spark MLlib : {exc}") from exc

    anomaly_count = int((frame["anomaly"] == 1).sum()) if "anomaly" in frame.columns else 0
    if only_anomalies and "anomaly" in frame.columns:
        frame = frame[frame["anomaly"] == 1]
    total = len(frame)
    page = frame.iloc[offset : offset + limit]
    return {
        "available": True,
        "metadata": metadata,
        "total": total,
        "anomaly_count": anomaly_count,
        "offset": offset,
        "limit": limit,
        "items": _sanitize_records(page),
    }


@app.get("/api/analytics/quality", response_model=QualityReportResponse)
def analytics_quality() -> dict:
    """Return the latest Great Expectations and Spark ETL quality report."""
    quality_path = PROCESSED_DATA_DIR / "quality.json"
    if not quality_path.is_file():
        return {"available": False, "report": None}
    try:
        report = json.loads(quality_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise HTTPException(status_code=503, detail="Le rapport qualité Great Expectations est illisible.") from exc
    return {"available": True, "report": report}


@app.get("/api/analytics/gold", response_model=GoldAnalyticsResponse)
def analytics_gold(
    daily_limit: int = Query(default=90, ge=1, le=1000),
    hourly_limit: int = Query(default=168, ge=1, le=1000),
) -> dict:
    """Serve Gold Delta Lake analytical tables computed via Spark SQL without starting a JVM."""
    layer_specs = [
        ("gold", PROCESSED_DATA_DIR / "gold", "event_date", False, daily_limit),
        ("gold_hourly", PROCESSED_DATA_DIR / "gold_hourly", ["event_date", "event_hour"], False, hourly_limit),
        ("gold_sensor_summary", PROCESSED_DATA_DIR / "gold_sensor_summary", "sensor_name", True, 200),
        ("gold_duty_cycle", PROCESSED_DATA_DIR / "gold_duty_cycle", "event_date", False, daily_limit),
    ]
    statuses: list[dict] = []
    data: dict[str, list[dict]] = {}
    for name, table_path, sort_by, ascending, max_rows in layer_specs:
        if not (table_path / "_delta_log").is_dir():
            statuses.append({"name": name, "available": False, "row_count": 0})
            data[name] = []
            continue
        try:
            meta = delta_table_metadata(table_path)
            frame = read_delta_table(table_path, sort_by=sort_by, ascending=ascending, max_rows=max_rows)
            records = _sanitize_records(frame)
            statuses.append({
                "name": name,
                "available": True,
                "version": meta["version"],
                "active_files": meta["active_files"],
                "total_bytes": meta["total_bytes"],
                "last_modified": meta["last_modified"],
                "row_count": len(records),
            })
            data[name] = records
        except (FileNotFoundError, OSError, ValueError):
            statuses.append({"name": name, "available": False, "row_count": 0})
            data[name] = []

    return {
        "available": any(item["available"] for item in statuses),
        "processed_dir": str(PROCESSED_DATA_DIR),
        "layers": statuses,
        "daily_metrics": data["gold"],
        "hourly_metrics": data["gold_hourly"],
        "sensor_summary": data["gold_sensor_summary"],
        "duty_cycle": data["gold_duty_cycle"],
    }


@app.patch("/api/alerts/status", response_model=AlertBulkStatusResponse)
def update_alerts_status(update: AlertBulkStatusUpdate) -> dict:
    alert_ids = list(dict.fromkeys(update.alert_ids))
    if any(not re.fullmatch(r"[0-9a-f]{24}", alert_id) for alert_id in alert_ids):
        raise HTTPException(status_code=400, detail="Un ou plusieurs identifiants d?alerte sont invalides.")
    updated_at = datetime.now(timezone.utc).isoformat()
    connection = _connect_alert_db()
    try:
        placeholders = ",".join("?" for _ in alert_ids)
        previous_rows = connection.execute(
            f"SELECT alert_id, status FROM alert_status WHERE alert_id IN ({placeholders})",
            alert_ids,
        ).fetchall()
        previous_statuses = dict(previous_rows)
        connection.executemany(
            "INSERT INTO alert_status (alert_id, status, updated_at) VALUES (?, ?, ?) "
            "ON CONFLICT(alert_id) DO UPDATE SET status=excluded.status, updated_at=excluded.updated_at",
            [(alert_id, update.status, updated_at) for alert_id in alert_ids],
        )
        history_rows = [
            (alert_id, previous_statuses.get(alert_id, "new"), update.status, updated_at)
            for alert_id in alert_ids
            if previous_statuses.get(alert_id, "new") != update.status
        ]
        connection.executemany(
            "INSERT INTO alert_status_history (alert_id, previous_status, status, updated_at) VALUES (?, ?, ?, ?)",
            history_rows,
        )
        connection.commit()
    except sqlite3.Error as exc:
        connection.rollback()
        raise HTTPException(status_code=500, detail="Impossible d?enregistrer les statuts des alertes.") from exc
    finally:
        connection.close()
    return {"updated_count": len(alert_ids), "status": update.status, "updated_at": updated_at}


@app.get("/api/alerts/{alert_id}/history", response_model=AlertHistoryResponse)
def alert_history(alert_id: str, limit: int = Query(default=50, ge=1, le=200)) -> dict:
    if not re.fullmatch(r"[0-9a-f]{24}", alert_id):
        raise HTTPException(status_code=400, detail="Invalid alert identifier.")
    connection = _connect_alert_db()
    try:
        rows = connection.execute(
            "SELECT history_id, previous_status, status, updated_at "
            "FROM alert_status_history WHERE alert_id = ? "
            "ORDER BY history_id DESC LIMIT ?",
            (alert_id, limit),
        ).fetchall()
    except sqlite3.Error as exc:
        raise HTTPException(status_code=500, detail="Could not load alert history.") from exc
    finally:
        connection.close()
    return {
        "alert_id": alert_id,
        "items": [
            {"history_id": row[0], "previous_status": row[1], "status": row[2], "updated_at": row[3]}
            for row in rows
        ],
    }


@app.patch("/api/alerts/{alert_id}", response_model=AlertStatusResponse)
def update_alert_status(alert_id: str, update: AlertStatusUpdate) -> dict:
    if not re.fullmatch(r"[0-9a-f]{24}", alert_id):
        raise HTTPException(status_code=400, detail="Identifiant d’alerte invalide.")
    updated_at = datetime.now(timezone.utc).isoformat()
    connection = _connect_alert_db()
    try:
        previous_row = connection.execute(
            "SELECT status FROM alert_status WHERE alert_id = ?", (alert_id,)
        ).fetchone()
        previous_status = previous_row[0] if previous_row else "new"
        connection.execute(
            "INSERT INTO alert_status (alert_id, status, updated_at) VALUES (?, ?, ?) "
            "ON CONFLICT(alert_id) DO UPDATE SET status=excluded.status, updated_at=excluded.updated_at",
            (alert_id, update.status, updated_at),
        )
        if previous_status != update.status:
            connection.execute(
                "INSERT INTO alert_status_history (alert_id, previous_status, status, updated_at) VALUES (?, ?, ?, ?)",
                (alert_id, previous_status, update.status, updated_at),
            )
        connection.commit()
    except sqlite3.Error as exc:
        connection.rollback()
        raise HTTPException(status_code=500, detail="Impossible d’enregistrer le statut de l’alerte.") from exc
    finally:
        connection.close()
    return {"alert_id": alert_id, "status": update.status, "updated_at": updated_at}


@app.get("/api/alerts")
def list_alerts(
    limit: int = Query(default=50, ge=1, le=500),
    sample_limit: int = Query(default=30_000, ge=5_000, le=100_000),
    offset: int = Query(default=0, ge=0),
    status: str = Query(default="all", pattern="^(all|new|acknowledged|resolved)$"),
    severity: str = Query(default="all", pattern="^(all|info|warning|critical)$"),
    q: str = Query(default="", max_length=200),
    min_score: float | None = Query(default=None),
    window_hours: int = Query(default=0, ge=0, le=720),
    sort_by: str = Query(default="score", pattern="^(score|newest|severity)$"),
    source: str = Query(default="csv", pattern="^(csv|kafka)$"),
) -> dict:
    """Return a searchable, status-filtered page of detected anomalies."""
    if min_score is not None and (not math.isfinite(min_score) or min_score < 0):
        raise HTTPException(status_code=422, detail="min_score doit être un nombre fini positif ou nul.")
    try:
        path, input_format, data_stamp = _source_dataset(source)
    except FileNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    model_stat = MODEL_PATH.stat().st_mtime_ns if MODEL_PATH.exists() else 0
    metadata_stat = METADATA_PATH.stat().st_mtime_ns if METADATA_PATH.exists() else 0
    try:
        result = build_dashboard(
            str(path), sample_limit, (model_stat, metadata_stat), data_stamp, window_hours, input_format
        )
    except (FileNotFoundError, ValueError) as exc:
        code = 404 if isinstance(exc, FileNotFoundError) else 422
        raise HTTPException(status_code=code, detail=str(exc)) from exc

    statuses = _read_alert_statuses([item["alert_id"] for item in result["anomalies"]])
    needle = q.strip().casefold()
    matches = []
    for item in result["anomalies"]:
        current_status = statuses.get(item["alert_id"], "new")
        if status != "all" and current_status != status:
            continue
        if severity != "all" and item.get("severity", "info") != severity:
            continue
        if min_score is not None and float(item["anomaly_score"]) < min_score:
            continue
        searchable = " ".join(
            str(item.get(key, ""))
            for key in ("timestamp", "top_sensor", "anomaly_score", *result["sensors"])
        ).casefold()
        if needle and needle not in searchable:
            continue
        matches.append({**item, "status": current_status})

    return {
        "items": _sort_alerts(matches, sort_by)[offset : offset + limit],
        "total": len(matches),
        "offset": offset,
        "limit": limit,
        "source": result["source"],
    }

@app.get("/api/dashboard", response_model=DashboardResponse)
def dashboard(
    limit: int = Query(default=30_000, ge=5_000, le=100_000),
    window_hours: int = Query(default=0, ge=0, le=720),
    source: str = Query(default="csv", pattern="^(csv|kafka)$"),
) -> dict:
    try:
        path, input_format, data_stamp = _source_dataset(source)
    except FileNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    model_stat = MODEL_PATH.stat().st_mtime_ns if MODEL_PATH.exists() else 0
    metadata_stat = METADATA_PATH.stat().st_mtime_ns if METADATA_PATH.exists() else 0
    stamp = (model_stat, metadata_stat)
    try:
        result = build_dashboard(str(path), limit, stamp, data_stamp, window_hours, input_format)
        statuses = _read_alert_statuses([item["alert_id"] for item in result["anomalies"]])
        for item in result["anomalies"]:
            item["status"] = statuses.get(item["alert_id"], "new")
        return result
    except (FileNotFoundError, ValueError) as exc:
        code = 404 if isinstance(exc, FileNotFoundError) else 422
        raise HTTPException(status_code=code, detail=str(exc)) from exc


















@app.get("/api/reports/summary")
def report_summary(
    limit: int = Query(default=30_000, ge=5_000, le=100_000),
    window_hours: int = Query(default=0, ge=0, le=720),
    source: str = Query(default="csv", pattern="^(csv|kafka)$"),
) -> dict:
    """Build an operational report summary from the current analyzed sample."""
    try:
        result = dashboard(limit, window_hours, source)
    except HTTPException:
        raise

    status_counts = {
        status: sum(item["status"] == status for item in result["anomalies"])
        for status in ("new", "acknowledged", "resolved")
    }
    severity_counts = {
        severity: sum(item.get("severity") == severity for item in result["anomalies"])
        for severity in ("critical", "warning", "info")
    }
    sensor_counts = {}
    for item in result["anomalies"]:
        sensor = item.get("top_sensor")
        if sensor:
            sensor_counts[sensor] = sensor_counts.get(sensor, 0) + 1

    return {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "source": result["source"],
        "period": result["period"],
        "window_hours": window_hours,
        "timestamp_quality": result["timestamp_quality"],
        "rows_analyzed": result["rows_analyzed"],
        "anomaly_count": result["anomaly_count"],
        "anomaly_rate": result["anomaly_rate"],
        "health_score": result["health_score"],
        "severity_thresholds": {
            "warning": WARNING_DEVIATION_THRESHOLD,
            "critical": CRITICAL_DEVIATION_THRESHOLD,
            "unit": "robust_deviation",
        },
        "status_counts": status_counts,
        "severity_counts": severity_counts,
        "top_sensors": [
            {"sensor": sensor, "anomaly_count": count}
            for sensor, count in sorted(sensor_counts.items(), key=lambda entry: entry[1], reverse=True)[:5]
        ],
        "sensor_quality": result["sensor_summary"],
    }


@app.get("/api/governance/retention", response_model=RetentionPolicyResponse)
def governance_retention_policy() -> dict:
    """Return the versioned retention policy and audit configuration."""
    try:
        policy = load_policy(RETENTION_POLICY_PATH)
    except (OSError, ValueError) as exc:
        raise HTTPException(status_code=503, detail=f"Politique de rétention indisponible : {exc}") from exc
    security = policy.get("security") if isinstance(policy.get("security"), dict) else {}
    return {
        "version": policy.get("version"),
        "effective_date": policy.get("effective_date"),
        "policies": policy.get("policies", {}),
        "purge_mode": security.get("purge_mode"),
        "audit_log": security.get("audit_log"),
    }


@app.get("/api/governance/retention/plan", response_model=RetentionPlanResponse)
def governance_retention_plan() -> dict:
    """Dry-run: list entries eligible for purge without deleting anything."""
    try:
        policy = load_policy(RETENTION_POLICY_PATH)
        days = effective_days(policy)
        plan = plan_purge(INGESTION_DIR.parent, days)
    except (OSError, ValueError) as exc:
        raise HTTPException(status_code=503, detail=f"Plan de rétention indisponible : {exc}") from exc
    return {
        "generated_at": plan["generated_at"],
        "data_dir": plan["data_dir"],
        "policy": plan["policy"],
        "delete_count": plan["delete_count"],
        "entries": [entry for entry in plan["entries"] if entry["action"] == "delete"],
    }


@app.get("/api/governance/catalog", response_model=MetadataCatalogResponse)
def governance_catalog() -> dict:
    """Expose the structured metadata/RGPD catalog built from code and docs."""
    try:
        return build_catalog(RETENTION_POLICY_PATH if RETENTION_POLICY_PATH.is_file() else None)
    except (OSError, ValueError) as exc:
        raise HTTPException(status_code=503, detail=f"Catalogue indisponible : {exc}") from exc
