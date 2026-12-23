"""Final metadata catalog: dataset, layers, Kafka, API and RFPD registers."""

from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
CATALOG_PATH = ROOT / "docs" / "metadata_catalog.json"
DATA_CATALOG_MD = ROOT / "docs" / "DATA_CATALOG.md"

SENSOR_COLUMNS = (
    "TP2", "TP3", "H1", "DV_pressure", "Reservoirs", "Oil_temperature",
    "Flowmeter", "Motor_current", "Caudal_impulses", "COMP", "DV_eletric",
    "Towers", "MPG", "LPS", "Pressure_switch", "Oil_level",
)
GPS_COLUMNS = ("gpsLong", "gpsLat", "gpsSpeed", "gpsQuality")
BINARY_FLAGS = ("COMP", "DV_eletric", "Towers", "MPG", "LPS", "Pressure_switch", "Oil_level", "Caudal_impulses")

PERSONAL_DATA_NOTES = (
    "Aucun identifiant direct (nom, e-mail, adresse) dans l'en-tête MetroPT-3. "
    "Les coordonnées GPS (gpsLong, gpsLat, gpsSpeed, gpsQuality) peuvent être "
    "indirectement identifiantes; elles sont exclues du modèle et des résumés capteurs."
)

# Chapitre A.4 du RGPD: registre des activités de traitement.
RGPD_REGISTER = [
    {
        "id": "ROPA-01",
        "activity": "Ingestion télémétrie MetroPT via Kafka Connect",
        "purpose": "Collecter les mesures capteurs pour la maintenance prédictive",
        "legal_basis": "Intérêt légitime (art. 6.1.f) - à confirmer par le responsable",
        "data_categories": ["signaux capteurs", "timestamps", "coordonnées GPS"],
        "data_subjects": "Équipements/actifs industriels; pas de personnes identifiées",
        "recipients": ["équipe data", "Superset/BI (si activé)"],
        "retention_days": 30,
        "security_measures": ["ports locaux 127.0.0.1", "token API optionnel", "Kafka Connect protégé"],
    },
    {
        "id": "ROPA-02",
        "activity": "Transformation Bronze/Silver/Gold et analytics",
        "purpose": "Agréger les mesures, calculer les indicateurs de maintenance",
        "legal_basis": "Intérêt légitime (art. 6.1.f) - à confirmer",
        "data_categories": ["agrégats capteurs", "indicateurs horaires/journaliers"],
        "data_subjects": "Équipements/actifs industriels",
        "recipients": ["dashboard React", "Superset"],
        "retention_days": 90,
        "security_measures": ["minimisation GPS", "contrôle d'accès local"],
    },
    {
        "id": "ROPA-03",
        "activity": "Entraînement et scoring MLlib",
        "purpose": "Détecter les anomalies de fonctionnement",
        "legal_basis": "Intérêt légitime (art. 6.1.f) - à confirmer",
        "data_categories": ["features capteurs", "scores d'anomalie"],
        "data_subjects": "Équipements/actifs industriels",
        "recipients": ["API backend", "MLflow"],
        "retention_days": 365,
        "security_measures": ["exclusion GPS des features", "tracking MLflow local"],
    },
]

RGPD_RIGHTS = [
    {"right": "Accès (art. 15)", "implementation": "Inventaire et provenance via metadata_catalog.json et dataset_provenance.py"},
    {"right": "Rectification (art. 16)", "implementation": "Rejet Silver/Gold puis recalcul via le DAG Airflow"},
    {"right": "Effacement (art. 17)", "implementation": "backend.governance.retention plan/execute + purge des alertes résolues"},
    {"right": "Limitation (art. 18)", "implementation": "Exclusion des colonnes GPS du modèle et des résumés capteurs"},
    {"right": "Portabilité (art. 20)", "implementation": "Export JSONL (archives) et parquet Delta (couches)"},
    {"right": "Opposition (art. 21)", "implementation": "Désactivation des services/volumes; retention_days=0 non purgé (plan par défaut)"},
]


def build_catalog(policy_path: Path | None = None) -> dict:
    """Build the catalog structure, reading retention policy if available."""
    policy = None
    if policy_path and policy_path.is_file():
        policy = json.loads(policy_path.read_text(encoding="utf-8"))
    return {
        "generated_at": datetime.now(tz=timezone.utc).isoformat(),
        "version": "1.0",
        "dataset": {
            "name": "MetroPT-3",
            "source": "https://archive.ics.uci.edu/dataset/791/metropt%203%20dataset",
            "path": "data/raw/dataset_train.csv",
            "format": "CSV",
            "timestamp_column": "timestamp",
            "sensor_count": len(SENSOR_COLUMNS),
            "sensor_columns": list(SENSOR_COLUMNS),
            "gps_columns": list(GPS_COLUMNS),
            "binary_flag_columns": list(BINARY_FLAGS),
            "personal_data_notes": PERSONAL_DATA_NOTES,
            "labels": "Aucun libellé de panne fiable vérifié",
        },
        "columns": [
            {"name": "timestamp", "role": "timestamp", "sensitive": False},
            *[{"name": c, "role": "binary_flag" if c in BINARY_FLAGS else "sensor", "sensitive": False} for c in SENSOR_COLUMNS],
            *[{"name": c, "role": "gps_metadata", "sensitive": True} for c in GPS_COLUMNS],
        ],
        "layers": [
            {
                "name": "Bronze",
                "path": "data/processed/bronze",
                "format": "Delta",
                "key": "event_id",
                "provenance": "_source_file, _ingested_at",
            },
            {"name": "Silver", "path": "data/processed/silver", "format": "Delta", "key": "event_id", "partition": "event_date"},
            {"name": "Gold daily", "path": "data/processed/gold", "format": "Delta", "key": "event_date"},
            {"name": "Gold hourly", "path": "data/processed/gold_hourly", "format": "Delta", "key": "event_date, event_hour"},
            {"name": "Gold sensor summary", "path": "data/processed/gold_sensor_summary", "format": "Delta", "key": "sensor_name"},
            {"name": "Gold duty cycle", "path": "data/processed/gold_duty_cycle", "format": "Delta", "key": "event_date"},
            {"name": "BI snapshot", "path": "data/analytics/gold_bi.db", "format": "SQLite"},
        ],
        "kafka": {
            "topic": "metropt.telemetry.raw",
            "event_schema": {
                "event_id": "SHA-256 déterministe",
                "timestamp": "ISO 8601",
                "source": "string",
                "sensors": "map<string, number|null>",
            },
            "archive": "data/ingested/YYYY-MM-DD/events.jsonl",
            "dead_letter": "data/ingested/dead-letter/events.jsonl",
            "connect_url": "http://127.0.0.1:8083 (auth Basic si KAFKA_CONNECT_USER/PASSWORD)",
        },
        "api_endpoints": [
            {"path": "/api/health", "auth": "public"},
            {"path": "/metrics", "auth": "public"},
            {"path": "/api/ingestion/status", "auth": "optional token"},
            {"path": "/api/dashboard", "auth": "optional token"},
            {"path": "/api/alerts", "auth": "optional token"},
            {"path": "/api/analytics/gold", "auth": "optional token"},
            {"path": "/api/analytics/quality", "auth": "optional token"},
            {"path": "/api/model/config", "auth": "optional token"},
            {"path": "/api/model/spark-mllib", "auth": "optional token"},
            {"path": "/api/model/spark-mllib/predictions", "auth": "optional token"},
            {"path": "/api/reports/summary", "auth": "optional token"},
            {"path": "/api/governance/retention", "auth": "optional token"},
            {"path": "/api/governance/retention/plan", "auth": "optional token"},
            {"path": "/api/governance/catalog", "auth": "optional token"},
        ],
        "retention": policy if policy else {},
        "rgpd": {
            "legal_basis_status": "À confirmer par le responsable de données",
            "register": RGPD_REGISTER,
            "rights": RGPD_RIGHTS,
        },
    }


def write_catalog(path: Path = CATALOG_PATH, policy_path: Path | None = None) -> dict:
    catalog = build_catalog(policy_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(catalog, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    return catalog


def update_markdown(catalog: dict, path: Path = DATA_CATALOG_MD) -> None:
    """Idempotently replace the final catalog section in DATA_CATALOG.md."""
    if not path.is_file():
        return
    text = path.read_text(encoding="utf-8")
    marker = "## Catalogue final (métadonnées structurées)"
    if marker in text:
        text = text.split(marker)[0].rstrip() + "\n"
    lines = [marker, "", f"Généré le {catalog['generated_at']}. Source machine : `docs/metadata_catalog.json`.", ""]
    lines += ["| Colonne | Rôle | Sensible |", "|---|---|---|"]
    for col in catalog["columns"]:
        lines.append(f"| `{col['name']}` | {col['role']} | {'oui' if col['sensitive'] else 'non'} |")
    lines += ["", "| Couche | Chemin | Format | Clé |", "|---|---|---|---|"]
    for layer in catalog["layers"]:
        lines.append(f"| {layer['name']} | `{layer['path']}` | {layer['format']} | {layer.get('key', '-')} |")
    lines += ["", "### Registre RGPD simplifié", "", "| ID | Activité | Base légale | Rétention (j) |", "|---|---|---|---|"]
    for item in catalog["rgpd"]["register"]:
        lines.append(f"| {item['id']} | {item['activity']} | {item['legal_basis']} | {item['retention_days']} |")
    lines.append("")
    path.write_text(text + "\n".join(lines), encoding="utf-8")


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Write the structured metadata catalog.")
    parser.add_argument("--output", default=str(CATALOG_PATH))
    parser.add_argument("--policy", default=str(ROOT / "docs" / "retention-policy.json"))
    parser.add_argument("--no-markdown", action="store_true")
    args = parser.parse_args()
    catalog = write_catalog(Path(args.output), Path(args.policy))
    if not args.no_markdown:
        update_markdown(catalog)
    print(f"Catalog written to {args.output} ({len(catalog['columns'])} columns, {len(catalog['layers'])} layers)")
