"""Shared telemetry schema rules for the MetroPT dataset."""

# Geographic coordinates and GPS fix quality describe vehicle metadata rather
# than compressor behavior. Keep them in cleaned records, but exclude them from
# sensor modeling and sensor-level summaries.
NON_SENSOR_COLUMNS = frozenset({"event_id", "gpsLong", "gpsLat", "gpsQuality", "Unnamed: 0"})
