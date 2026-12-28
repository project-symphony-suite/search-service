"""HTTP, search-adapter and cache tests."""

import asyncio
from collections.abc import Iterator
from unittest.mock import patch

import pytest
from fastapi.testclient import TestClient

from search_service.app import app
from search_service.stores import InMemorySearchCache


@pytest.fixture
def client() -> Iterator[TestClient]:
    with TestClient(app) as test_client:
        yield test_client


def test_health_has_request_id(client: TestClient) -> None:
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}
    assert response.headers["X-Request-ID"]


def test_ready_checks_configured_dependencies(client: TestClient) -> None:
    response = client.get("/ready")
    assert response.status_code == 200
    assert response.json() == {"status": "ready"}


def test_metrics_is_prometheus_text(client: TestClient) -> None:
    response = client.get("/metrics")
    assert response.status_code == 200
    assert "search_service_up 1" in response.text


def test_listing_index_and_search_are_ranked(client: TestClient) -> None:
    payload = {
        "id": "stay-1",
        "title": "Quiet coastal stay",
        "description": "Near the beach",
        "city": "Goa",
        "currency": "USD",
        "price_minor": 9500,
    }
    indexed = client.put(
        "/v1/listings/stay-1", headers={"Authorization": "Bearer " + "A" * 43}, json=payload
    )
    assert indexed.status_code == 200
    response = client.get("/v1/search/listings", params={"q": "coastal beach", "city": "Goa"})
    assert response.status_code == 200
    assert response.json()["total"] == 1
    assert response.json()["items"][0]["id"] == "stay-1"


def test_listing_index_rejects_invalid_values(client: TestClient) -> None:
    response = client.put(
        "/v1/listings/stay-2",
        headers={"Authorization": "Bearer " + "A" * 43},
        json={"id": "stay-2", "title": "", "city": "Goa", "currency": "USD", "price_minor": 0},
    )
    assert response.status_code == 422


def test_listing_index_rejects_path_id_mismatch(client: TestClient) -> None:
    payload = {
        "id": "body-id",
        "title": "Valid listing",
        "city": "Goa",
        "currency": "USD",
        "price_minor": 9500,
    }
    response = client.put(
        "/v1/listings/path-id", headers={"Authorization": "Bearer " + "A" * 43}, json=payload
    )
    assert response.status_code == 400


def test_search_rejects_invalid_parameters(client: TestClient) -> None:
    response = client.get("/v1/search/listings", params={"limit": 101})
    assert response.status_code == 400


def test_in_memory_search_cache_invalidates() -> None:
    async def exercise() -> None:
        cache = InMemorySearchCache()
        await cache.set("goa:coastal", {"items": [{"id": "stay-1"}], "total": 1})
        assert await cache.get("goa:coastal") == {
            "items": [{"id": "stay-1"}],
            "total": 1,
        }
        await cache.invalidate()
        assert await cache.get("goa:coastal") is None

    asyncio.run(exercise())


@pytest.mark.integration
def test_opensearch_indexes_and_returns_a_listing(client: TestClient) -> None:
    payload = {
        "id": "phase4-opensearch-listing",
        "title": "Unique lunar harbor inn",
        "description": "Quiet rooms beside the observatory",
        "city": "Oslo",
        "currency": "USD",
        "price_minor": 8700,
    }
    indexed = client.put(
        "/v1/listings/phase4-opensearch-listing",
        headers={"Authorization": "Bearer " + "A" * 43},
        json=payload,
    )
    assert indexed.status_code == 200
    response = client.get(
        "/v1/search/listings",
        params={"q": "lunar harbor", "city": "OSLO", "limit": 5},
    )
    assert response.status_code == 200
    assert response.json()["total"] == 1
    assert response.json()["items"][0]["id"] == "phase4-opensearch-listing"


@pytest.mark.integration
def test_redis_search_cache_is_invalidated_after_upsert(client: TestClient) -> None:
    listing_id = "phase4-cache-invalidation"
    first = {
        "id": listing_id,
        "title": "Cedar Lantern Test Listing",
        "description": "A unique cedar lantern room",
        "city": "Test City",
        "currency": "USD",
        "price_minor": 5100,
    }
    updated = {
        **first,
        "title": "Revised Harbor Place",
        "description": "A quiet harbor apartment",
    }
    assert (
        client.put(
            f"/v1/listings/{listing_id}",
            headers={"Authorization": "Bearer " + "A" * 43},
            json=first,
        ).status_code
        == 200
    )
    params = {"q": "cedar lantern", "city": "test city"}
    assert client.get("/v1/search/listings", params=params).json()["total"] == 1
    assert client.get("/v1/search/listings", params=params).json()["total"] == 1
    assert (
        client.put(
            f"/v1/listings/{listing_id}",
            headers={"Authorization": "Bearer " + "A" * 43},
            json=updated,
        ).status_code
        == 200
    )
    result = client.get("/v1/search/listings", params=params)
    assert result.status_code == 200
    assert result.json()["total"] == 0


def test_cached_response_avoids_second_search(client: TestClient) -> None:
    with patch("search_service.stores.InMemoryListingIndex.search", return_value=([], 0)) as search:
        for _ in range(2):
            assert client.get("/v1/search/listings").json() == {"items": [], "total": 0}
        search.assert_awaited_once()


@pytest.mark.parametrize("amount", [True, False, "9500", 1.0, 1.2, 0, -1, 9007199254740992])
def test_strict_listing_price(client: TestClient, amount: object) -> None:
    doc = {"id": "a", "title": "Inn", "city": "Kyoto", "price_minor": amount, "currency": "JPY"}
    assert (
        client.put(
            "/v1/listings/a", headers={"Authorization": "Bearer " + "A" * 43}, json=doc
        ).status_code
        == 422
    )
    assert client.get("/v1/search/listings").json()["total"] == 0


def test_reindex_requires_verified_currency(client: TestClient) -> None:
    legacy = {
        "id": "a",
        "title": "Inn",
        "city": "Kyoto",
        "price_minor": 9500,
        "city_normalized": "kyoto",
    }
    path = "/v1/listings/a"
    assert (
        client.put(path, headers={"Authorization": "Bearer " + "A" * 43}, json=legacy).status_code
        == 422
    )
    for code in ["ZZZ", "usd", ""]:
        assert (
            client.put(
                path,
                headers={"Authorization": "Bearer " + "A" * 43},
                json={**legacy, "currency": code},
            ).status_code
            == 422
        )
    assert (
        client.put(
            path,
            headers={"Authorization": "Bearer " + "A" * 43},
            json={**legacy, "currency": "JPY"},
        ).status_code
        == 200
    )
    item = client.get("/v1/search/listings").json()["items"][0]
    assert (item["currency"], item["price_minor"]) == ("JPY", 9500)
    assert "city_normalized" not in item
    for amount in [1, 9007199254740991]:
        assert (
            client.put(
                path,
                headers={"Authorization": "Bearer " + "A" * 43},
                json={**legacy, "currency": "KWD", "price_minor": amount},
            ).status_code
            == 200
        )
