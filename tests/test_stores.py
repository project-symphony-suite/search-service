"""Unit tests for external store adapters and cache versioning."""

import asyncio
import json
from typing import cast
from unittest.mock import AsyncMock

import httpx
from redis.asyncio import Redis

from search_service.stores import OpenSearchListingIndex, RedisSearchCache


def test_opensearch_adapter_creates_mapping_upserts_and_searches() -> None:
    requests: list[httpx.Request] = []

    def respond(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if request.method == "HEAD":
            return httpx.Response(404)
        if request.url.path == "/listings_v1/_search":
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
    assert requests[1].url.path == "/listings_v1"
    assert requests[2].url.raw_path.startswith(b"/listings_v1/_doc/stay%2F1")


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
