"""HTTP application and process-level operational endpoints."""

import json
import logging
import os
import re
import uuid
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import Protocol

from fastapi import FastAPI, HTTPException, Request, Response
from pydantic import BaseModel, Field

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
app = FastAPI(title="Project Symphony Search Service", version="0.1.0")
_http_addr = _validate_address(os.getenv("HTTP_ADDR", "0.0.0.0:8080"))
_ = _http_addr


class ListingDocument(BaseModel):
    id: str = Field(min_length=1, max_length=100)
    title: str = Field(min_length=1, max_length=200)
    description: str = Field(default="", max_length=2000)
    city: str = Field(min_length=1, max_length=100)
    price_minor: int = Field(gt=0)


class ListingIndex(Protocol):
    def upsert(self, document: dict[str, object]) -> None: ...

    def search(
        self, terms: list[str], city: str | None, limit: int
    ) -> list[tuple[int, dict[str, object]]]: ...


class InMemoryListingIndex:
    def __init__(self) -> None:
        self._items: dict[str, dict[str, object]] = {}

    def upsert(self, document: dict[str, object]) -> None:
        self._items[str(document["id"])] = document

    def search(
        self, terms: list[str], city: str | None, limit: int
    ) -> list[tuple[int, dict[str, object]]]:
        matches = []
        for item in self._items.values():
            haystack = f"{item['title']} {item['description']} {item['city']}".casefold()
            if city is not None and str(item["city"]).casefold() != city.casefold():
                continue
            score = sum(haystack.count(term) for term in terms)
            if not terms or score:
                matches.append((score, item))
        matches.sort(key=lambda result: (-result[0], str(result[1]["id"])))
        return matches[:limit]


_listing_index: ListingIndex = InMemoryListingIndex()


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
async def ready() -> dict[str, str]:
    return {"status": "ready", "scope": "process-only"}


@app.get("/metrics", response_class=Response)
async def metrics() -> Response:
    body = (
        "# HELP search_service_up Service process is running.\n"
        "# TYPE search_service_up gauge\n"
        "search_service_up 1\n"
    )
    return Response(content=body, media_type="text/plain; version=0.0.4; charset=utf-8")


@app.put("/v1/listings/{listing_id}")
async def index_listing(listing_id: str, document: ListingDocument) -> dict[str, str]:
    if listing_id != document.id:
        raise HTTPException(status_code=400, detail="path and document IDs must match")
    _listing_index.upsert(document.model_dump())
    return {"id": listing_id, "status": "indexed"}


@app.get("/v1/search/listings")
async def search_listings(
    q: str = "", city: str | None = None, limit: int = 20
) -> dict[str, object]:
    if len(q) > 200 or (city is not None and len(city) > 100) or not 1 <= limit <= 100:
        raise HTTPException(status_code=400, detail="invalid search parameters")
    terms = q.casefold().split()
    matches = _listing_index.search(terms, city, limit)
    return {"items": [item for _, item in matches[:limit]], "total": len(matches)}
