"""HTTP application and process-level operational endpoints."""

import json
import logging
import os
import re
import uuid
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime

from fastapi import FastAPI, Request, Response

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
