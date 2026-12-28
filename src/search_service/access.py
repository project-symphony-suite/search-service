"""Authenticate a single internal HTTP operation before its handler runs."""

import os
import re
from collections.abc import Callable
from secrets import compare_digest

from fastapi import HTTPException, Request


def require_workload(setting: str) -> Callable[[Request], None]:
    def authorize(request: Request) -> None:
        credential = os.getenv(setting, "")
        if not re.fullmatch(r"[A-Za-z0-9_-]{43,128}", credential):
            raise HTTPException(503, "workload_unavailable")
        headers = request.headers.getlist("authorization")
        if len(headers) != 1 or not compare_digest(
            headers[0].encode(), b"Bearer " + credential.encode()
        ):
            raise HTTPException(401, "unauthorized")

    return authorize
