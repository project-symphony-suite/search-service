"""Tests for the operational HTTP surface."""

import pytest
from fastapi.testclient import TestClient

from search_service.app import app

client = TestClient(app)


@pytest.mark.integration
def test_health_has_request_id() -> None:
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}
    assert response.headers["X-Request-ID"]


@pytest.mark.integration
def test_ready_is_explicitly_process_only() -> None:
    response = client.get("/ready")
    assert response.status_code == 200
    assert response.json()["scope"] == "process-only"


@pytest.mark.integration
def test_metrics_is_prometheus_text() -> None:
    response = client.get("/metrics")
    assert response.status_code == 200
    assert "search_service_up 1" in response.text
