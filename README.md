# Search Service

Project Symphony's Python search and discovery service. Phase 3 provides validated listing indexing and text/city search over an in-memory adapter. Data is lost on restart; OpenSearch connectivity and event-driven index updates follow Phase 4/5.

## Requirements

- Python 3.12.12 (`.python-version`)
- uv 0.9.18, Gitleaks 8.30.1
- Docker for image builds

Install the pinned toolchain with `uv tool install ruff==0.14.10`, `uv tool install mypy==1.19.1`, and `uv tool install pip-audit==2.10.0`. Install Gitleaks 8.30.1 using your platform package manager.

## Run

```sh
uv sync --locked
cp .env.example .env
set -a && . ./.env && set +a
uv run --locked python -m search_service
```

The server listens on `HTTP_ADDR` (default `0.0.0.0:8080`). Do not put real credentials in `.env.example`; `.env` is ignored by Git.

## Endpoints

- `GET /health`: process health
- `GET /ready`: process-only readiness; dependency checks will be added with OpenSearch/event integration.
- `GET /metrics`: Prometheus text format
- `PUT /v1/listings/{listingId}`: validates and indexes one listing document in memory.
- `GET /v1/search/listings?q=...&city=...&limit=...`: returns deterministic text relevance results.

Each response includes `X-Request-ID`. Structured JSON logs include that ID, method, path and status.

## Quality gates

Run `make hooks` once per checkout, then `make check`. Individual commands follow the standard names: `fmt`, `fmt-check`, `lint`, `typecheck`, `test`, `test-integration`, `build`, and `scan`. Integration tests are currently a reserved test lane and contain no external service calls.

## Container

```sh
docker build -t search-service:local .
docker run --rm -p 8080:8080 search-service:local
```
