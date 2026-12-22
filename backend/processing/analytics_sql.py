"""Versioned Spark SQL queries for the MetroPT Gold lakehouse layer."""

from __future__ import annotations

COMP_STATE_SIGNALS = ("COMP", "DV_eletric", "Towers", "MPG", "LPS", "Pressure_switch", "Oil_level", "Caudal_impulses")


def quote_sql_identifier(identifier: str) -> str:
    """Safely quote a Spark SQL identifier using backticks."""
    return "`" + identifier.replace("`", "``") + "`"


def gold_daily_metrics_query(sensor_columns: list[str], source_view: str = "silver_telemetry") -> str:
    """Aggregate Silver telemetry into daily summary statistics."""
    if not sensor_columns:
        raise ValueError("sensor_columns cannot be empty.")
    aggregations = ["COUNT(1) AS `record_count`"]
    for sensor in sensor_columns:
        quoted = quote_sql_identifier(sensor)
        aggregations.extend([
            f"AVG({quoted}) AS {quote_sql_identifier(sensor + '_mean')}",
            f"MIN({quoted}) AS {quote_sql_identifier(sensor + '_min')}",
            f"MAX({quoted}) AS {quote_sql_identifier(sensor + '_max')}",
            f"STDDEV({quoted}) AS {quote_sql_identifier(sensor + '_stddev')}",
        ])
    return (
        "SELECT `event_date`, "
        + ", ".join(aggregations)
        + f" FROM {quote_sql_identifier(source_view)} "
        "GROUP BY `event_date` "
        "ORDER BY `event_date`"
    )


def gold_hourly_metrics_query(sensor_columns: list[str], source_view: str = "silver_telemetry") -> str:
    """Aggregate Silver telemetry into hourly windows for operational trend analysis."""
    if not sensor_columns:
        raise ValueError("sensor_columns cannot be empty.")
    aggregations = [
        "COUNT(1) AS `record_count`",
        "MIN(`timestamp`) AS `window_start`",
        "MAX(`timestamp`) AS `window_end`",
    ]
    for sensor in sensor_columns:
        quoted = quote_sql_identifier(sensor)
        aggregations.extend([
            f"AVG({quoted}) AS {quote_sql_identifier(sensor + '_mean')}",
            f"MIN({quoted}) AS {quote_sql_identifier(sensor + '_min')}",
            f"MAX({quoted}) AS {quote_sql_identifier(sensor + '_max')}",
        ])
    return (
        "SELECT `event_date`, HOUR(`timestamp`) AS `event_hour`, "
        + ", ".join(aggregations)
        + f" FROM {quote_sql_identifier(source_view)} "
        "GROUP BY `event_date`, HOUR(`timestamp`) "
        "ORDER BY `event_date`, `event_hour`"
    )


def gold_sensor_summary_query(sensor_columns: list[str], source_view: str = "silver_telemetry") -> str:
    """Compute long-format statistical and data-quality profile per sensor via Spark SQL."""
    if not sensor_columns:
        raise ValueError("sensor_columns cannot be empty.")
    quoted_view = quote_sql_identifier(source_view)
    selects = []
    for sensor in sensor_columns:
        quoted = quote_sql_identifier(sensor)
        literal = sensor.replace("'", "''")
        selects.append(
            "SELECT "
            f"'{literal}' AS `sensor_name`, "
            f"COUNT({quoted}) AS `valid_count`, "
            f"SUM(CASE WHEN {quoted} IS NULL THEN 1 ELSE 0 END) AS `null_count`, "
            f"CASE WHEN COUNT(1) = 0 THEN 0.0 "
            f"ELSE CAST(SUM(CASE WHEN {quoted} IS NULL THEN 1 ELSE 0 END) AS DOUBLE) / COUNT(1) END AS `null_rate`, "
            f"AVG({quoted}) AS `mean_value`, "
            f"STDDEV({quoted}) AS `stddev_value`, "
            f"MIN({quoted}) AS `min_value`, "
            f"MAX({quoted}) AS `max_value`, "
            f"PERCENTILE_APPROX({quoted}, 0.50) AS `p50_value`, "
            f"PERCENTILE_APPROX({quoted}, 0.95) AS `p95_value`, "
            f"PERCENTILE_APPROX({quoted}, 0.99) AS `p99_value` "
            f"FROM {quoted_view}"
        )
    return " UNION ALL ".join(selects)


def gold_duty_cycle_query(sensor_columns: list[str], source_view: str = "silver_telemetry") -> str | None:
    """Compute daily duty cycle (activation rate) for MetroPT binary compressor indicators."""
    available = [name for name in COMP_STATE_SIGNALS if name in sensor_columns]
    if not available:
        return None
    aggregations = ["COUNT(1) AS `record_count`"]
    for signal in available:
        quoted = quote_sql_identifier(signal)
        aggregations.append(
            f"AVG(CASE WHEN {quoted} >= 0.5 THEN 1.0 ELSE 0.0 END) AS {quote_sql_identifier(signal + '_duty_cycle')}"
        )
    return (
        "SELECT `event_date`, "
        + ", ".join(aggregations)
        + f" FROM {quote_sql_identifier(source_view)} "
        "GROUP BY `event_date` "
        "ORDER BY `event_date`"
    )
