"""Tests for the optional API authentication middleware."""

from __future__ import annotations

import os
import unittest
from unittest.mock import patch

from fastapi.testclient import TestClient

from backend.api.main import app


class OptionalApiAuthTests(unittest.TestCase):
    def test_auth_disabled_by_default_allows_requests(self):
        with patch.dict(os.environ, {"API_AUTH_TOKEN": ""}):
            client = TestClient(app)
            response = client.get("/api/model/config")
        self.assertEqual(response.status_code, 200)

    def test_auth_enabled_rejects_missing_token(self):
        with patch.dict(os.environ, {"API_AUTH_TOKEN": "secret-token"}):
            client = TestClient(app)
            response = client.get("/api/model/config")
        self.assertEqual(response.status_code, 401)

    def test_auth_enabled_accepts_bearer_token(self):
        with patch.dict(os.environ, {"API_AUTH_TOKEN": "secret-token"}):
            client = TestClient(app)
            response = client.get(
                "/api/model/config",
                headers={"Authorization": "Bearer secret-token"},
            )
        self.assertEqual(response.status_code, 200)

    def test_auth_enabled_accepts_api_key_header(self):
        with patch.dict(os.environ, {"API_AUTH_TOKEN": "secret-token"}):
            client = TestClient(app)
            response = client.get(
                "/api/model/config",
                headers={"X-API-Key": "secret-token"},
            )
        self.assertEqual(response.status_code, 200)

    def test_health_and_metrics_stay_public(self):
        with patch.dict(os.environ, {"API_AUTH_TOKEN": "secret-token"}):
            client = TestClient(app)
            health = client.get("/api/health")
            metrics = client.get("/metrics")
        self.assertEqual(health.status_code, 200)
        self.assertEqual(metrics.status_code, 200)


if __name__ == "__main__":
    unittest.main()
