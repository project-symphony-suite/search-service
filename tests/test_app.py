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


def test_listing_index_and_search_are_ranked() -> None:
    payload = {
        "id": "stay-1",
        "title": "Quiet coastal stay",
        "description": "Near the beach",
        "city": "Goa",
        "price_minor": 9500,
    }
    indexed = client.put("/v1/listings/stay-1", json=payload)
    assert indexed.status_code == 200
    response = client.get("/v1/search/listings", params={"q": "coastal beach", "city": "Goa"})
    assert response.status_code == 200
    assert response.json()["total"] == 1
    assert response.json()["items"][0]["id"] == "stay-1"


def test_listing_index_rejects_invalid_values() -> None:
    response = client.put(
        "/v1/listings/stay-2", json={"id": "stay-2", "title": "", "city": "Goa", "price_minor": 0}
    )
    assert response.status_code == 422
