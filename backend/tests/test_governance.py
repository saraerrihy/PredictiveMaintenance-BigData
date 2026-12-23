"""Tests for retention policy, metadata catalog, Kafka Connect auth and compliance."""

from __future__ import annotations

import base64
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from fastapi.testclient import TestClient

from backend.api.main import app
from backend.governance import compliance_check
from backend.governance.metadata_catalog import RGPD_REGISTER, build_catalog, update_markdown
from backend.governance.retention import (
    effective_days,
    execute_purge,
    load_policy,
    plan_purge,
    purge_alerts,
)
from backend.ingestion.register_file_source import connect_auth_headers, register_file_source

ROOT = Path(__file__).resolve().parents[2]
POLICY = ROOT / "docs" / "retention-policy.json"


class RetentionPolicyTests(unittest.TestCase):
    def test_policy_file_is_valid_and_has_required_keys(self):
        policy = load_policy(POLICY)
        self.assertEqual(policy["version"], "1.0")
        for key in ("archives", "lakehouse", "quality", "operational", "models"):
            self.assertIn(key, policy["policies"])
        self.assertTrue(policy["security"]["confirm_required"])

    def test_effective_days_rejects_unknown_or_negative_override(self):
        policy = load_policy(POLICY)
        with self.assertRaises(ValueError):
            effective_days(policy, {"missing": 3})
        with self.assertRaises(ValueError):
            effective_days(policy, {"archives": -1})
        self.assertEqual(effective_days(policy, {"archives": 7})["archives"], 7)

    def test_plan_is_dry_run_and_selects_expired_entries_only(self):
        with tempfile.TemporaryDirectory() as directory:
            data = Path(directory)
            old_day = data / "ingested" / "2020-01-01"
            new_day = data / "ingested" / "2026-12-20"
            old_day.mkdir(parents=True)
            new_day.mkdir(parents=True)
            (old_day / "events.jsonl").write_text("{}\n", encoding="utf-8")
            (new_day / "events.jsonl").write_text("{}\n", encoding="utf-8")
            old_layer = data / "processed" / "old_layer"
            old_layer.mkdir(parents=True)
            old_file = old_layer / "part-old.parquet"
            old_file.write_text("x", encoding="utf-8")
            os.utime(old_file, (1_600_000_000, 1_600_000_000))
            new_layer = data / "processed" / "silver"
            new_layer.mkdir(parents=True)
            keep_file = new_layer / "part-new.parquet"
            keep_file.write_text("x", encoding="utf-8")
            (data / "processed" / ".gitkeep").write_text("", encoding="utf-8")

            as_of = datetime(2026, 12, 23, tzinfo=timezone.utc)
            plan = plan_purge(data, {"archives": 30, "lakehouse": 90, "quality": 90, "operational": 180, "models": 365}, as_of=as_of)
            deleting = {Path(item["path"]).name for item in plan["entries"] if item["action"] == "delete"}
            keeping = {Path(item["path"]).name for item in plan["entries"] if item["action"] == "keep"}

            self.assertIn("2020-01-01", deleting)
            self.assertNotIn("2026-12-20", deleting)
            self.assertIn("old_layer", deleting)
            self.assertIn("silver", keeping)
            self.assertNotIn(".gitkeep", deleting | keeping)
            self.assertTrue(old_day.exists(), "plan must not delete anything")

    def test_execute_requires_confirmation_then_deletes_and_audits(self):
        with tempfile.TemporaryDirectory() as directory:
            data = Path(directory)
            expired = data / "ingested" / "2020-01-01"
            expired.mkdir(parents=True)
            (expired / "events.jsonl").write_text("{}\n", encoding="utf-8")
            keep = data / "ingested" / "2026-12-20"
            keep.mkdir(parents=True)
            (keep / "events.jsonl").write_text("{}\n", encoding="utf-8")
            plan = plan_purge(
                data,
                {"archives": 30, "lakehouse": 90, "quality": 90, "operational": 180, "models": 365},
                as_of=datetime(2026, 12, 23, tzinfo=timezone.utc),
            )
            with self.assertRaises(RuntimeError):
                execute_purge(plan, operator="tester", confirm=False)
            self.assertTrue(expired.exists())

            record = execute_purge(plan, operator="tester", confirm=True)
            self.assertEqual(record["operator"], "tester")
            self.assertIn("2020-01-01", " ".join(record["removed"]))
            self.assertFalse(expired.exists())
            self.assertTrue(keep.exists())
            audit = data / "retention" / "audit.jsonl"
            lines = audit.read_text(encoding="utf-8").splitlines()
            self.assertEqual(json.loads(lines[-1])["operator"], "tester")

    def test_purge_alerts_only_removes_old_resolved_rows(self):
        import sqlite3

        with tempfile.TemporaryDirectory() as directory:
            db = Path(directory) / "alerts.db"
            connection = sqlite3.connect(str(db))
            connection.execute(
                "CREATE TABLE alert_status (alert_id TEXT PRIMARY KEY, status TEXT NOT NULL, updated_at TEXT NOT NULL)"
            )
            connection.execute(
                "CREATE TABLE alert_status_history (history_id INTEGER PRIMARY KEY AUTOINCREMENT, alert_id TEXT NOT NULL, "
                "previous_status TEXT NOT NULL, status TEXT NOT NULL, updated_at TEXT NOT NULL)"
            )
            connection.executemany(
                "INSERT INTO alert_status VALUES (?, ?, ?)",
                [
                    ("old-resolved", "resolved", "2025-01-01T00:00:00+00:00"),
                    ("new-resolved", "resolved", "2026-12-20T00:00:00+00:00"),
                    ("old-new", "new", "2025-01-01T00:00:00+00:00"),
                ],
            )
            connection.commit()
            connection.close()

            with self.assertRaises(RuntimeError):
                purge_alerts(db, 180, confirm=False)
            result = purge_alerts(db, 180, confirm=True, as_of=datetime(2026, 12, 23, tzinfo=timezone.utc).date())
            self.assertEqual(result["deleted"], 1)
            connection = sqlite3.connect(str(db))
            rows = {row[0] for row in connection.execute("SELECT alert_id FROM alert_status")}
            connection.close()
            self.assertEqual(rows, {"new-resolved", "old-new"})


class MetadataCatalogTests(unittest.TestCase):
    def test_catalog_contains_columns_layers_kafka_and_rgpd(self):
        catalog = build_catalog(POLICY)
        names = [col["name"] for col in catalog["columns"]]
        self.assertEqual(len(names), 21)
        self.assertIn("timestamp", names)
        self.assertIn("gpsLong", names)
        sensitive = {col["name"] for col in catalog["columns"] if col["sensitive"]}
        self.assertEqual(sensitive, {"gpsLong", "gpsLat", "gpsSpeed", "gpsQuality"})
        self.assertEqual(catalog["kafka"]["topic"], "metropt.telemetry.raw")
        self.assertGreaterEqual(len(catalog["layers"]), 6)
        self.assertTrue(any(item["id"] == "ROPA-01" for item in catalog["rgpd"]["register"]))
        self.assertEqual(len(catalog["rgpd"]["register"]), len(RGPD_REGISTER))
        self.assertIn("archives", catalog["retention"]["policies"])

    def test_catalog_document_generation_is_idempotent(self):
        catalog = build_catalog(POLICY)
        with tempfile.TemporaryDirectory() as directory:
            target = Path(directory) / "DATA_CATALOG.md"
            target.write_text("# Catalogue\n\nExistant\n", encoding="utf-8")
            update_markdown(catalog, target)
            first = target.read_text(encoding="utf-8")
            update_markdown(catalog, target)
            second = target.read_text(encoding="utf-8")
            self.assertEqual(first, second)
            self.assertEqual(first.count("## Catalogue final"), 1)
            self.assertIn("`gpsLong`", first)


class KafkaConnectSecurityTests(unittest.TestCase):
    def test_auth_headers_empty_when_unconfigured(self):
        with patch.dict(os.environ, {"KAFKA_CONNECT_USER": "", "KAFKA_CONNECT_PASSWORD": ""}):
            self.assertEqual(connect_auth_headers(), {})

    def test_auth_headers_basic_when_configured(self):
        with patch.dict(os.environ, {"KAFKA_CONNECT_USER": "metropt", "KAFKA_CONNECT_PASSWORD": "secret"}):
            headers = connect_auth_headers()
        expected = base64.b64encode(b"metropt:secret").decode("ascii")
        self.assertEqual(headers, {"Authorization": f"Basic {expected}"})

    def test_partial_credentials_are_rejected(self):
        with patch.dict(os.environ, {"KAFKA_CONNECT_USER": "metropt", "KAFKA_CONNECT_PASSWORD": ""}):
            with self.assertRaisesRegex(ValueError, "both be set"):
                connect_auth_headers()

    def test_register_uses_basic_auth_when_configured(self):
        captured = {}

        class FakeResponse:
            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return False

            def read(self):
                return b'{"name": "metropt-csv-source"}'

        def fake_urlopen(request, timeout=30):
            captured["auth"] = request.get_header("Authorization")
            captured["url"] = request.full_url
            return FakeResponse()

        with patch.dict(os.environ, {"KAFKA_CONNECT_USER": "u", "KAFKA_CONNECT_PASSWORD": "p"}):
            with patch("backend.ingestion.register_file_source.urlopen", fake_urlopen):
                result = register_file_source("/data/file.csv", "topic")
        self.assertEqual(result["name"], "metropt-csv-source")
        self.assertTrue(captured["auth"].startswith("Basic "))
        self.assertTrue(captured["url"].endswith("/connectors/metropt-csv-source/config"))


class ComplianceCheckTests(unittest.TestCase):
    def test_compliance_checks_pass_on_repository(self):
        report = compliance_check.run_checks(ROOT)
        self.assertTrue(report["compliant"], report["failures"])

    def test_secret_scan_detects_private_key_but_ignores_placeholders(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "bad.py").write_text("KEY = '-----BEGIN RSA PRIVATE KEY-----'\n", encoding="utf-8")
            (root / "ok.env.example").write_text("PASSWORD=replace-with-a-local-password\n", encoding="utf-8")
            findings = compliance_check.scan_secrets(root)
            self.assertTrue(any("bad.py" in item for item in findings))

    def test_port_check_flags_public_binding(self):
        with tempfile.TemporaryDirectory() as directory:
            compose = Path(directory) / "docker-compose.yml"
            compose.write_text('ports:\n  - "0.0.0.0:8080:8080"\n  - "127.0.0.1:8000:8000"\n', encoding="utf-8")
            issues = compliance_check.check_ports_bound_locally(compose)
            self.assertEqual(len(issues), 1)
            self.assertIn("0.0.0.0:8080:8080", issues[0])


class GovernanceApiTests(unittest.TestCase):
    def test_retention_policy_endpoint(self):
        response = TestClient(app).get("/api/governance/retention")
        self.assertEqual(response.status_code, 200)
        body = response.json()
        self.assertEqual(body["version"], "1.0")
        self.assertIn("archives", body["policies"])
        self.assertTrue(body["purge_mode"])

    def test_retention_plan_endpoint_is_read_only(self):
        response = TestClient(app).get("/api/governance/retention/plan")
        self.assertEqual(response.status_code, 200)
        body = response.json()
        self.assertIn("delete_count", body)
        self.assertIsInstance(body["entries"], list)

    def test_catalog_endpoint(self):
        response = TestClient(app).get("/api/governance/catalog")
        self.assertEqual(response.status_code, 200)
        body = response.json()
        self.assertEqual(len(body["columns"]), 21)
        self.assertIn("register", body["rgpd"])

    def test_governance_endpoints_require_token_when_auth_enabled(self):
        with patch.dict(os.environ, {"API_AUTH_TOKEN": "secret-token"}):
            client = TestClient(app)
            self.assertEqual(client.get("/api/governance/catalog").status_code, 401)
            ok = client.get("/api/governance/catalog", headers={"X-API-Key": "secret-token"})
            self.assertEqual(ok.status_code, 200)


if __name__ == "__main__":
    unittest.main()
