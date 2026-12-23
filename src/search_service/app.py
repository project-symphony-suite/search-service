"""HTTP application and process-level operational endpoints."""

import json
import logging
import os
import re
import uuid
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Protocol

import httpx
from fastapi import FastAPI, HTTPException, Request, Response
from pydantic import BaseModel, Field
from redis.asyncio import Redis
from redis.exceptions import RedisError

from search_service.stores import (
    InMemoryListingIndex,
    InMemorySearchCache,
    ListingIndex,
    OpenSearchListingIndex,
    RedisSearchCache,
    SearchCache,
)

_ADDRESS_PATTERN = re.compile(r"^(?:\[[0-9a-fA-F:]+\]|[^:]+):(\d{1,5})$")


def _validate_address(value: str) -> str:
    match = _ADDRESS_PATTERN.fullmatch(value)
    if match is None or not 1 <= int(match.group(1)) <= 65535:
        raise ValueError("HTTP_ADDR must be a host and port from 1 to 65535")
    return value


def _configure_logging() -> None:
    class JsonFormatter(logging.Formatter):
        def format(self, record: logging.LogRecord) -> str:
            return json.dumps(
                {
                    "timestamp": datetime.now(UTC).isoformat(),
                    "level": record.levelname.lower(),
                    "message": record.getMessage(),
                    **getattr(record, "fields", {}),
                }
            )

    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    root = logging.getLogger()
    root.handlers.clear()
    root.addHandler(handler)
    root.setLevel(logging.INFO)


_configure_logging()
_logger = logging.getLogger("search_service")
_http_addr = _validate_address(os.getenv("HTTP_ADDR", "0.0.0.0:8080"))
_ = _http_addr


class ListingDocument(BaseModel):
    id: str = Field(min_length=1, max_length=100)
    title: str = Field(min_length=1, max_length=200)
    description: str = Field(default="", max_length=2000)
    city: str = Field(min_length=1, max_length=100)
    price_minor: int = Field(gt=0)


class RedisFactory(Protocol):
    """Only use supported connection options from redis-py's open kwargs."""

    @classmethod
    def from_url(
        cls,
        url: str,
        *,
        decode_responses: bool,
        socket_connect_timeout: float,
        socket_timeout: float,
    ) -> Redis: ...


def _redis_client(url: str, factory: type[RedisFactory] = Redis) -> Redis:
    return factory.from_url(
        url, decode_responses=True, socket_connect_timeout=1.0, socket_timeout=1.0
    )


@asynccontextmanager
async def lifespan(application: FastAPI) -> AsyncGenerator[None]:
    opensearch_url = os.getenv("OPENSEARCH_URL")
    if opensearch_url:
        opensearch_client = httpx.AsyncClient(base_url=opensearch_url.rstrip("/"), timeout=3.0)
        opensearch_index = OpenSearchListingIndex(opensearch_client)
        try:
            await opensearch_index.initialize()
        except Exception:
            await opensearch_index.close()
            raise
        listing_index: ListingIndex = opensearch_index
    else:
        listing_index = InMemoryListingIndex()

    redis_url = os.getenv("REDIS_URL")
    redis_client: Redis | None = None
    if redis_url:
        redis_client = _redis_client(redis_url)
        search_cache: SearchCache = RedisSearchCache(redis_client)
        try:
            await search_cache.ready()
        except Exception:
            await search_cache.close()
            await listing_index.close()
            raise
    else:
        search_cache = InMemorySearchCache()

    application.state.listing_index = listing_index
    application.state.search_cache = search_cache
    try:
        yield
    finally:
        await listing_index.close()
        await search_cache.close()


app = FastAPI(title="Project Symphony Search Service", version="0.1.0", lifespan=lifespan)


@app.middleware("http")
async def request_context(
    request: Request, call_next: Callable[[Request], Awaitable[Response]]
) -> Response:
    request_id = request.headers.get("X-Request-ID") or str(uuid.uuid4())
    response = await call_next(request)
    response.headers["X-Request-ID"] = request_id
    _logger.info(
        "http_request",
        extra={
            "fields": {
                "request_id": request_id,
                "method": request.method,
                "path": request.url.path,
                "status_code": response.status_code,
            }
        },
    )
    return response


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/ready")
async def ready(request: Request) -> dict[str, str]:
    listing_index: ListingIndex = request.app.state.listing_index
    search_cache: SearchCache = request.app.state.search_cache
    try:
        await listing_index.ready()
        await search_cache.ready()
    except (httpx.HTTPError, RedisError) as error:
        raise HTTPException(status_code=503, detail="search dependency unavailable") from error
    return {"status": "ready"}


@app.get("/metrics", response_class=Response)
async def metrics() -> Response:
    body = (
        "# HELP search_service_up Service process is running.\n"
        "# TYPE search_service_up gauge\n"
        "search_service_up 1\n"
    )
    return Response(content=body, media_type="text/plain; version=0.0.4; charset=utf-8")


@app.put("/v1/listings/{listing_id}")
async def index_listing(
    listing_id: str, document: ListingDocument, request: Request
) -> dict[str, str]:
    if listing_id != document.id:
        raise HTTPException(status_code=400, detail="path and document IDs must match")
    listing_index: ListingIndex = request.app.state.listing_index
    search_cache: SearchCache = request.app.state.search_cache
    try:
        await listing_index.upsert(document.model_dump())
    except (httpx.HTTPError, ValueError) as error:
        raise HTTPException(status_code=503, detail="search index unavailable") from error
    try:
        await search_cache.invalidate()
    except RedisError:
        _logger.exception("search_cache_invalidation_failed")
    return {"id": listing_id, "status": "indexed"}


@app.get("/v1/search/listings")
async def search_listings(
    request: Request, q: str = "", city: str | None = None, limit: int = 20
) -> dict[str, object]:
    if len(q) > 200 or (city is not None and len(city) > 100) or not 1 <= limit <= 100:
        raise HTTPException(status_code=400, detail="invalid search parameters")
    terms = q.casefold().split()
    request_key = json.dumps(
        [terms, city.casefold() if city is not None else None, limit],
        separators=(",", ":"),
    )
    listing_index: ListingIndex = request.app.state.listing_index
    search_cache: SearchCache = request.app.state.search_cache
    try:
        cached = await search_cache.get(request_key)
        if cached is not None:
            return cached
    except (RedisError, ValueError):
        _logger.exception("search_cache_read_failed")
    try:
        matches, total = await listing_index.search(terms, city, limit)
    except (httpx.HTTPError, ValueError) as error:
        raise HTTPException(status_code=503, detail="search index unavailable") from error
    response: dict[str, object] = {
        "items": [item for _, item in matches[:limit]],
        "total": total,
    }
    try:
        await search_cache.set(request_key, response)
    except RedisError:
        _logger.exception("search_cache_write_failed")
    return response
