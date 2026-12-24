"""Unit tests for external store adapters and cache versioning."""

import asyncio
import json
from typing import cast
from unittest.mock import AsyncMock

import httpx
import pytest
from redis.asyncio import Redis

from search_service.stores import (
    InMemoryListingIndex,
    InMemorySearchCache,
    OpenSearchListingIndex,
    RedisSearchCache,
)


def test_opensearch_adapter_creates_mapping_upserts_and_searches() -> None:
    requests: list[httpx.Request] = []

    def respond(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if request.method == "HEAD":
            return httpx.Response(404)
        if request.url.path == "/listings_v2/_search":
            return httpx.Response(
                200,
                json={
                    "hits": {
                        "total": {"value": 1},
                        "hits": [
                            {
                                "_score": 2.5,
                                "_source": {
                                    "id": "stay-1",
                                    "title": "Quiet coast",
                                    "description": "Near the beach",
                                    "city": "Goa",
                                    "city_normalized": "goa",
                                    "currency": "USD",
                                    "price_minor": 9500,
                                },
                            }
                        ],
                    }
                },
            )
        if request.url.path == "/_cluster/health":
            return httpx.Response(200, json={"status": "yellow"})
        return httpx.Response(201, json={"result": "created"})

    async def exercise() -> None:
        client = httpx.AsyncClient(
            base_url="http://opensearch.test", transport=httpx.MockTransport(respond)
        )
        index = OpenSearchListingIndex(client)
        await index.initialize()
        await index.upsert(
            {
                "id": "stay/1",
                "title": "Quiet coast",
                "description": "Near the beach",
                "city": "Goa",
                "currency": "USD",
                "price_minor": 9500,
            }
        )
        matches, total = await index.search(["quiet"], "goa", 10)
        await index.ready()
        await index.close()
        assert total == 1
        assert matches[0][1]["id"] == "stay-1"
        assert "city_normalized" not in matches[0][1]

    asyncio.run(exercise())
    assert requests[1].url.path == "/listings_v2"
    assert requests[2].url.raw_path.startswith(b"/listings_v2/_doc/stay%2F1")


def test_redis_search_cache_uses_epoch_and_ttl() -> None:
    async def exercise() -> None:
        client = AsyncMock()
        client.get.side_effect = ["4", json.dumps({"items": [], "total": 0}), "4"]
        cache = RedisSearchCache(cast(Redis, client))
        assert await cache.get("goa:coastal:20") == {"items": [], "total": 0}
        await cache.set("goa:coastal:20", {"items": [], "total": 0})
        client.set.assert_awaited_once()
        assert client.set.await_args is not None
        assert client.set.await_args.kwargs["ex"] == 30
        await cache.invalidate()
        client.incr.assert_awaited_once_with(RedisSearchCache.epoch_key)

    asyncio.run(exercise())


def test_invalid_upstream_payloads() -> None:
    async def exercise() -> None:
        client = AsyncMock()
        client.get.side_effect = [b"4", "null", None, None]
        cache = RedisSearchCache(client)
        with pytest.raises(ValueError):
            await cache.get("bad")
        assert await cache.get("missing") is None
        transport = httpx.MockTransport(lambda _: httpx.Response(200, json={"hits": None}))
        async with httpx.AsyncClient(base_url="http://search.test", transport=transport) as http:
            index = OpenSearchListingIndex(http)
            await index.initialize()
            with pytest.raises(ValueError):
                await index.search([], None, 3)

    asyncio.run(exercise())


def test_expired_cache_and_filtered_results() -> None:
    async def exercise() -> None:
        cache = InMemorySearchCache()
        cache.ttl_seconds = 0
        await cache.set("stale", {"items": [], "total": 0})
        assert await cache.get("stale") is None
        index = InMemoryListingIndex()
        await index.upsert({"id": "1", "title": "Coast", "city": "Goa", "description": "stay"})
        assert await index.search([], "Delhi", 1) == ([], 0)
        assert await index.search(["snow"], None, 1) == ([], 0)

    asyncio.run(exercise())
