"""Check actual module entry points without opening network listeners."""

import runpy
import sys
from unittest.mock import AsyncMock, patch

import httpx
import pytest
from fastapi.testclient import TestClient
from redis.exceptions import RedisError

from search_service.app import app, validate_address


def test_launch_only_when_executed(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HTTP_ADDR", "127.0.0.1:8765")
    with patch("uvicorn.run") as serve:
        runpy.run_module("search_service.__main__")
        serve.assert_not_called()
        runpy.run_module("search_service.__main__", run_name="__main__")
        serve.assert_called_once_with("search_service.app:app", host="127.0.0.1", port=8765)


@pytest.mark.parametrize("address", ["localhost", "localhost:0", "localhost:65536"])
def test_reject_invalid_bind_address(address: str) -> None:
    with pytest.raises(ValueError, match="HTTP_ADDR"):
        validate_address(address)


def test_index_initialization_failure_closes_client(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("OPENSEARCH_URL", "http://index.test")
    index = AsyncMock()
    index.head.side_effect = httpx.ReadTimeout("timed out")
    with (
        patch("search_service.app.httpx.AsyncClient", return_value=index),
        pytest.raises(httpx.ReadTimeout),
        TestClient(app),
    ):
        pytest.fail("startup should fail before accepting requests")
    index.aclose.assert_awaited_once()


@pytest.mark.parametrize("cache_down", [True, False])
def test_configured_dependencies_are_closed(
    monkeypatch: pytest.MonkeyPatch, cache_down: bool
) -> None:
    monkeypatch.setenv("OPENSEARCH_URL", "http://index.test")
    monkeypatch.setenv("REDIS_URL", "redis://cache.test")
    index = AsyncMock()
    index.head.return_value = httpx.Response(
        200, request=httpx.Request("HEAD", "http://index.test")
    )
    index.get.side_effect = httpx.ReadTimeout("timeout")
    index.put.side_effect = httpx.ConnectError("unavailable")
    index.post.side_effect = httpx.ConnectError("unavailable")
    cache = AsyncMock()
    with (
        patch("search_service.app.httpx.AsyncClient", return_value=index),
        patch("search_service.app.Redis.from_url", return_value=cache),
    ):
        if cache_down:
            cache.get.side_effect = RedisError("disconnected")
            with pytest.raises(RedisError), TestClient(app):
                pytest.fail("startup should fail before accepting requests")
        else:
            with TestClient(app) as client:
                cache.get.return_value = None
                assert client.get("/ready").status_code == 503
                assert client.get("/v1/search/listings").status_code == 503
                payload = {
                    "id": "1",
                    "title": "Stay",
                    "city": "Goa",
                    "currency": "USD",
                    "price_minor": 99,
                }
                assert (
                    client.put(
                        "/v1/listings/1",
                        headers={"Authorization": "Bearer " + "A" * 43},
                        json=payload,
                    ).status_code
                    == 503
                )
    index.aclose.assert_awaited_once()
    cache.aclose.assert_awaited_once()


def test_cache_outage_falls_back_to_index(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("OPENSEARCH_URL", raising=False)
    monkeypatch.setenv("REDIS_URL", "redis://cache.test")
    cache = AsyncMock()
    with patch("search_service.app.Redis.from_url", return_value=cache), TestClient(app) as client:
        payload = {
            "id": "1",
            "title": "Stay",
            "city": "Goa",
            "currency": "USD",
            "price_minor": 99,
            "description": "",
        }
        cache.incr.side_effect = RedisError("offline")
        assert (
            client.put(
                "/v1/listings/1", headers={"Authorization": "Bearer " + "A" * 43}, json=payload
            ).status_code
            == 200
        )
        cache.get.side_effect = RedisError("offline")
        assert client.get("/v1/search/listings").json() == {"items": [payload], "total": 1}


def test_worker_cli_requires_store_url(monkeypatch: pytest.MonkeyPatch) -> None:
    # The worker is already imported by unit tests. Run it as a fresh CLI module.
    module = "search_service.worker"
    monkeypatch.delitem(sys.modules, module, raising=False)
    monkeypatch.delenv("OPENSEARCH_URL", raising=False)
    with pytest.raises(KeyError, match="OPENSEARCH_URL"):
        runpy.run_module(module, run_name="__main__")
