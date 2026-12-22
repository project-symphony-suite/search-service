# Search Service

Project Symphony's Python search and discovery service. With `OPENSEARCH_URL`, validated listing writes and text/city searches use the versioned `listings_v1` OpenSearch index. With `REDIS_URL`, query results use a 30 second cache-aside cache that is invalidated after listing updates. When either variable is omitted, the service uses an in-memory adapter for isolated development. Kafka-driven index updates remain Phase 5 work.

## Requirements

- Python 3.12.12 (`.python-version`)
- uv 0.12.8, Gitleaks 8.30.1
- Docker for image builds

Install the pinned toolchain with `uv tool install ruff==0.14.10`, `uv tool install mypy==1.19.1`, and `uv tool install pip-audit==2.10.0`. Install Gitleaks 8.30.1 using your platform package manager.

## Run

```sh
uv sync --locked
cp .env.example .env
set -a && . ./.env && set +a
uv run --locked python -m search_service
```

The server listens on `HTTP_ADDR` (default `0.0.0.0:8080`). `OPENSEARCH_URL` defaults to `http://localhost:9200` in `.env.example`; `REDIS_URL` defaults to `redis://localhost:6379`. Do not put real credentials in `.env.example`; `.env` is ignored by Git.

## Endpoints

- `GET /health`: process health
- `GET /ready`: process and configured OpenSearch/Redis readiness.
- `GET /metrics`: Prometheus text format
- `PUT /v1/listings/{listingId}`: validates and idempotently upserts one listing document; it invalidates cached search results after a successful index write.
- `GET /v1/search/listings?q=...&city=...&limit=...`: returns text relevance results from OpenSearch (or the in-memory adapter) and caches them for 30 seconds in Redis (or the in-memory adapter).

Search results are derived data. If Redis is unavailable, reads fall back to the index and cache writes/invalidation are logged; if OpenSearch is unavailable, readiness fails and index/search requests return `503`. The OpenSearch index is versioned as `listings_v1`; rebuild it from source listing data or events when its mapping changes.

Each response includes `X-Request-ID`. Structured JSON logs include that ID, method, path and status.

## Quality gates

Run `make hooks` once per checkout, then `make check`. Individual commands follow the standard names: `fmt`, `fmt-check`, `lint`, `typecheck`, `test`, `test-integration`, `build`, and `scan`. `make test` runs isolated tests; `make test-integration` requires the local OpenSearch and Redis services and checks indexing, query, and cache invalidation behavior.

## Container

```sh
docker build -t search-service:local .
docker run --rm -p 8080:8080 search-service:local
```

## Pull request checks

GitHub runs `Required quality` on pull requests and merge groups using `make check` with disposable service containers. Locally, run the same checks with the dependencies above, then run `bash scripts/scan-image.sh` with Docker running. Docker pulls Trivy 0.69.3 automatically. A high or critical image vulnerability or a scan failure blocks this check. Fix the underlying issue and rerun the checks before merging.
