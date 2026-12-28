# Search Service

Project Symphony's Python search and discovery service. With `OPENSEARCH_URL`, validated listing writes and text/city searches use the versioned `listings_v2` OpenSearch index. With `REDIS_URL`, query results use a 30 second cache-aside cache that is invalidated after listing updates. When either variable is omitted, the service uses an in-memory adapter for isolated development.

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

Search results are derived data. If Redis is unavailable, reads fall back to the index and cache writes/invalidation are logged; if OpenSearch is unavailable, readiness fails and index/search requests return `503`. The OpenSearch index is versioned as `listings_v2`; rebuild it from source listing data or events when its mapping changes.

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

## Kafka worker

Start Kafka and the local data stores, then run `make topics` in the platform repository. From this repository run the following in a separate process from the HTTP API.

```sh
export KAFKA_BOOTSTRAP_SERVERS=localhost:9092
export OPENSEARCH_URL=http://127.0.0.1:9200
uv run --locked python -m search_service.worker
```

Group `ps.search.v1` reads `ps.booking.v1`. Inspect `GET /booking_state_v1/_doc/<booking_id>` in OpenSearch. The strict projection stores unit ID, booking ID, status and revision separately from listing documents. A creation starts pending payment at revision 1. Confirmation, expiry and cancellation from pending are revision 2. Cancelling a confirmed booking advances to revision 3. OpenSearch external versions reject a stale confirmation or duplicate cancellation. The projection omits customer and payment fields, so the existing index mapping is compatible. Deploy the worker before enabling saga producers. It accepts both legacy and complete saga creation payloads.

The worker validates v1 event metadata, keys and required payload fields and discards unknown additions. Customer IDs are omitted from the projection. Transient failures get three total attempts with exponential backoff and jitter. Malformed input and exhausted writes produce a source topic, partition, offset and reason on `ps.search.v1.dlq`. The worker only commits the next offset after a successful projection or acknowledged dead letter. A broker failure during publication or commit stops the worker so restart can retry the uncommitted input. Duplicate letters are possible. Deduplicate by source coordinates, investigate and replay the original event with its original key before source retention expires.

Run `make check` with the same services online. The live test creates and removes unique Kafka topics and a disposable OpenSearch index. Tests also inject transient failures and a failed dead-letter acknowledgement. The adapter uses aiokafka 0.15.0. Its small local type stubs describe the client methods used here and must be checked when upgrading.

## Required quality checks

Run `make check` before pushing. The GitHub **Required quality** job runs
the same checks, followed by the image scan. Strict mypy and Pyright check
source, tests and coverage tooling. Ruff checks async calls and exception
handling. Pytest treats warnings as errors. Unit tests must cover more than 95% of lines and more
than 95% of branches. The gate compares unrounded counts for each metric.
Integration tests run separately against the dependencies documented above.

## Currency v1

Use exact uppercase codes from [the shared currency fixture](https://github.com/project-symphony-suite/project-symphony/blob/main/contracts/events/currency-v1.json).
Refresh the local catalog and test fixture together before enabling new codes in producers.
Legacy bookings without payment fields remain valid. Unsupported codes follow the invalid-event path.

## Migrating listing prices

Every listing PUT requires a supported currency and a JSON integer price_minor
from 1 through 9007199254740991. Prices represent minor units of that currency.
For example, 9500 JPY is 9500 yen. Search never converts amounts.

Before switching reads, pause writes or mirror them to both deployments. Start
the new deployment off traffic to create listings_v2. Replay each listings_v1
document through PUT /v1/listings/{id} with the currency verified against the
source record. Quarantine unknown currencies and invalid amounts. Reconcile IDs,
prices, currencies and counts before cutover. The v2 Redis namespace ignores
old cached results. Keep v1 intact for rollback and reconcile intervening writes
before routing back. No automatic backfill assumes a default currency.

## Internal HTTP access

Provide a separate random base64url bearer credential per operation (43–128 characters). Missing or invalid configuration disables the operation with 503. Missing, duplicate or incorrect authorization returns 401. Keep credentials outside Git.

- `PUT /v1/listings/{listing_id}` requires `CATALOG_WRITE_TOKEN`.

The public documentation routes are disabled. Health, readiness and metrics remain available to internal probes.
