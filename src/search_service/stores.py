"""Search index and cache adapters used by the Search Service."""

import hashlib
import json
import time
from collections.abc import Mapping
from typing import Protocol
from urllib.parse import quote

import httpx
from pydantic import BaseModel, Field, FiniteFloat, NonNegativeInt
from redis.asyncio import Redis

from .currency import Currency


class ListingDocument(BaseModel):
    id: str = Field(min_length=1, max_length=100)
    title: str = Field(min_length=1, max_length=200)
    description: str = Field(default="", max_length=2000)
    city: str = Field(min_length=1, max_length=100)
    currency: Currency
    price_minor: int = Field(strict=True, gt=0, le=9007199254740991)


Listing = dict[str, object]
SearchResult = dict[str, object]


class ListingIndex(Protocol):
    async def upsert(self, document: Listing) -> None: ...

    async def search(
        self, terms: list[str], city: str | None, limit: int
    ) -> tuple[list[tuple[float, Listing]], int]: ...

    async def ready(self) -> None: ...

    async def close(self) -> None: ...


class InMemoryListingIndex:
    def __init__(self) -> None:
        self._items: dict[str, Listing] = {}

    async def upsert(self, document: Listing) -> None:
        self._items[str(document["id"])] = document

    async def search(
        self, terms: list[str], city: str | None, limit: int
    ) -> tuple[list[tuple[float, Listing]], int]:
        matches: list[tuple[float, Listing]] = []
        for item in self._items.values():
            haystack = f"{item['title']} {item['description']} {item['city']}".casefold()
            if city is not None and str(item["city"]).casefold() != city.casefold():
                continue
            score = float(sum(haystack.count(term) for term in terms))
            if not terms or score:
                matches.append((score, item))
        matches.sort(key=lambda result: (-result[0], str(result[1]["id"])))
        return matches[:limit], len(matches)

    async def ready(self) -> None:
        return None

    async def close(self) -> None:
        return None


class Total(BaseModel):
    value: NonNegativeInt


class Hit(BaseModel):
    source: ListingDocument = Field(alias="_source")
    score: FiniteFloat | None = Field(None, alias="_score")


class Hits(BaseModel):
    hits: list[Hit]
    total: Total | NonNegativeInt


class SearchResponse(BaseModel):
    hits: Hits


class CachedResponse(BaseModel):
    items: list[ListingDocument]
    total: NonNegativeInt


class OpenSearchListingIndex:
    index_name = "listings_v2"

    def __init__(self, client: httpx.AsyncClient) -> None:
        self._client = client

    async def initialize(self) -> None:
        response = await self._client.head(f"/{self.index_name}")
        if response.status_code == 404:
            response = await self._client.put(
                f"/{self.index_name}",
                json={
                    "mappings": {
                        "dynamic": "strict",
                        "properties": {
                            "id": {"type": "keyword"},
                            "title": {"type": "text"},
                            "description": {"type": "text"},
                            "city": {"type": "keyword"},
                            "city_normalized": {"type": "keyword"},
                            "price_minor": {"type": "long", "coerce": False},
                            "currency": {"type": "keyword"},
                        },
                    }
                },
            )
            response.raise_for_status()
        else:
            response.raise_for_status()

    async def upsert(self, document: Listing) -> None:
        source = dict(document)
        source["city_normalized"] = str(document["city"]).casefold()
        document_id = str(document["id"])
        response = await self._client.put(
            f"/{self.index_name}/_doc/{quote(document_id, safe='')}?refresh=wait_for",
            json=source,
        )
        response.raise_for_status()

    async def search(
        self, terms: list[str], city: str | None, limit: int
    ) -> tuple[list[tuple[float, Listing]], int]:
        must: list[Mapping[str, object]]
        if terms:
            must = [
                {
                    "multi_match": {
                        "query": " ".join(terms),
                        "fields": ["title^3", "description"],
                        "operator": "or",
                    }
                }
            ]
        else:
            must = [{"match_all": {}}]
        filters: list[Mapping[str, object]] = []
        if city is not None:
            filters.append({"term": {"city_normalized": city.casefold()}})
        query = {"bool": {"must": must, "filter": filters}}
        response = await self._client.post(
            f"/{self.index_name}/_search",
            json={"size": limit, "query": query, "sort": [{"_score": "desc"}, {"_id": "asc"}]},
        )
        response.raise_for_status()
        page = SearchResponse.model_validate_json(response.content, strict=True).hits
        total = page.total.value if isinstance(page.total, Total) else page.total
        results: list[tuple[float, Listing]] = []
        for hit in page.hits:
            results.append((hit.score or 0.0, hit.source.model_dump()))
        return results, total

    async def ready(self) -> None:
        response = await self._client.get(
            "/_cluster/health", params={"wait_for_status": "yellow", "timeout": "1s"}
        )
        response.raise_for_status()

    async def close(self) -> None:
        await self._client.aclose()


class SearchCache(Protocol):
    async def get(self, request_key: str) -> SearchResult | None: ...

    async def set(self, request_key: str, value: SearchResult) -> None: ...

    async def invalidate(self) -> None: ...

    async def ready(self) -> None: ...

    async def close(self) -> None: ...


def _digest(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


class InMemorySearchCache:
    ttl_seconds = 30

    def __init__(self) -> None:
        self._epoch = 0
        self._items: dict[str, tuple[float, SearchResult]] = {}

    def _key(self, request_key: str) -> str:
        return f"{self._epoch}:{_digest(request_key)}"

    async def get(self, request_key: str) -> SearchResult | None:
        key = self._key(request_key)
        item = self._items.get(key)
        if item is None:
            return None
        expires_at, value = item
        if expires_at <= time.monotonic():
            self._items.pop(key, None)
            return None
        return value

    async def set(self, request_key: str, value: SearchResult) -> None:
        self._items[self._key(request_key)] = (time.monotonic() + self.ttl_seconds, value)

    async def invalidate(self) -> None:
        self._epoch += 1
        self._items.clear()

    async def ready(self) -> None:
        return None

    async def close(self) -> None:
        return None


class RedisSearchCache:
    ttl_seconds = 30
    epoch_key = "ps:search:cache:v2:epoch"

    def __init__(self, client: Redis) -> None:
        self._client = client

    async def _key(self, request_key: str) -> str:
        epoch = await self._client.get(self.epoch_key)
        if isinstance(epoch, bytes):
            epoch = epoch.decode("utf-8")
        return f"ps:search:cache:v2:{epoch or '0'}:{_digest(request_key)}"

    async def get(self, request_key: str) -> SearchResult | None:
        value = await self._client.get(await self._key(request_key))
        if value is None:
            return None
        return CachedResponse.model_validate_json(value, strict=True).model_dump()

    async def set(self, request_key: str, value: SearchResult) -> None:
        await self._client.set(await self._key(request_key), json.dumps(value), ex=self.ttl_seconds)

    async def invalidate(self) -> None:
        await self._client.incr(self.epoch_key)

    async def ready(self) -> None:
        await self._client.get(self.epoch_key)

    async def close(self) -> None:
        await self._client.aclose()
