from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field


class PeriodSummary(BaseModel):
    start: str | None = None
    end: str | None = None


class SensorSummary(BaseModel):
    valid_rows: int
    missing_rate: float
    min: float | None = None
    median: float | None = None
    max: float | None = None
    latest: float | None = None


class TimestampQuality(BaseModel):
    valid_timestamps: int
    duplicate_timestamps: int
    median_interval_seconds: float | None = None
    gap_count: int
    estimated_missing_intervals: int


class SensorDeviation(BaseModel):
    sensor: str
    deviation_score: float
    baseline: float | None = None
    value: float | None = None


class AnomalyRecord(BaseModel):
    model_config = ConfigDict(extra="allow")

    alert_id: str
    timestamp: str | None = None
    anomaly_score: float
    severity: Literal["info", "warning", "critical"] = "info"
    top_sensor: str | None = None
    sensor_deviations: list[SensorDeviation] = Field(default_factory=list)
    status: Literal["new", "acknowledged", "resolved"] = "new"


class ModelInfo(BaseModel):
    model_config = ConfigDict(extra="allow")

    trained: bool
    source: str | None = None
    trained_at: str | None = None
    training_rows: int | None = None
    features: list[str] = Field(default_factory=list)
    contamination: float | None = None
    metadata_error: str | None = None


class ModelConfigResponse(BaseModel):
    trained: bool
    model_status: str
    contamination: float
    n_estimators: int
    max_training_samples: int
    training_chunk_size: int
    warning_deviation_threshold: float
    critical_deviation_threshold: float
    metadata: ModelInfo


class DashboardResponse(BaseModel):
    source: str
    period: PeriodSummary
    timestamp_quality: TimestampQuality
    rows_analyzed: int
    anomaly_count: int
    anomaly_rate: float
    health_score: float
    model_status: str
    model_info: ModelInfo
    sensors: list[str]
    sensor_summary: dict[str, SensorSummary]
    chart: list[dict[str, Any]]
    anomalies: list[AnomalyRecord]


class HealthResponse(BaseModel):
    status: Literal["ok", "degraded"]
    dataset_available: bool
    dataset: str
    model_available: bool


class AlertStatusUpdate(BaseModel):
    status: Literal["new", "acknowledged", "resolved"]


class AlertStatusResponse(BaseModel):
    alert_id: str
    status: Literal["new", "acknowledged", "resolved"]
    updated_at: str



class AlertBulkStatusUpdate(BaseModel):
    alert_ids: list[str] = Field(min_length=1, max_length=100)
    status: Literal["new", "acknowledged", "resolved"]


class AlertBulkStatusResponse(BaseModel):
    updated_count: int
    status: Literal["new", "acknowledged", "resolved"]
    updated_at: str


class IngestionStatusResponse(BaseModel):
    archive_available: bool
    archive_days: list[str]
    archive_files: int
    archived_events: int
    archive_bytes: int
    latest_modified: str | None = None
    dead_letter_available: bool
    dead_letter_events: int
    dead_letter_bytes: int


class AlertHistoryItem(BaseModel):
    history_id: int
    previous_status: Literal["new", "acknowledged", "resolved"]
    status: Literal["new", "acknowledged", "resolved"]
    updated_at: str


class AlertHistoryResponse(BaseModel):
    alert_id: str
    items: list[AlertHistoryItem]


class QualityReportResponse(BaseModel):
    available: bool
    report: dict[str, Any] | None = None


class GoldLayerStatus(BaseModel):
    name: str
    available: bool
    version: int | None = None
    active_files: int = 0
    total_bytes: int = 0
    last_modified: str | None = None
    row_count: int = 0


class GoldAnalyticsResponse(BaseModel):
    available: bool
    processed_dir: str
    layers: list[GoldLayerStatus]
    daily_metrics: list[dict[str, Any]] = Field(default_factory=list)
    hourly_metrics: list[dict[str, Any]] = Field(default_factory=list)
    sensor_summary: list[dict[str, Any]] = Field(default_factory=list)
    duty_cycle: list[dict[str, Any]] = Field(default_factory=list)


class SparkMllibPredictionsResponse(BaseModel):
    available: bool
    metadata: dict[str, Any] | None = None
    total: int = 0
    anomaly_count: int = 0
    offset: int = 0
    limit: int = 50
    items: list[dict[str, Any]] = Field(default_factory=list)


class RetentionPolicyResponse(BaseModel):
    version: str | None = None
    effective_date: str | None = None
    policies: dict[str, dict[str, Any]] = Field(default_factory=dict)
    purge_mode: str | None = None
    audit_log: str | None = None


class RetentionPlanResponse(BaseModel):
    generated_at: str
    data_dir: str
    policy: dict[str, int]
    delete_count: int
    entries: list[dict[str, Any]] = Field(default_factory=list)


class MetadataCatalogResponse(BaseModel):
    generated_at: str | None = None
    version: str | None = None
    dataset: dict[str, Any] = Field(default_factory=dict)
    columns: list[dict[str, Any]] = Field(default_factory=list)
    layers: list[dict[str, Any]] = Field(default_factory=list)
    kafka: dict[str, Any] = Field(default_factory=dict)
    retention: dict[str, Any] = Field(default_factory=dict)
    rgpd: dict[str, Any] = Field(default_factory=dict)
