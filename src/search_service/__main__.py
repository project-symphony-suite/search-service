"""Start the local HTTP server."""

import os

import uvicorn

if __name__ == "__main__":
    host, port_text = os.getenv("HTTP_ADDR", "0.0.0.0:8080").rsplit(":", maxsplit=1)
    uvicorn.run("search_service.app:app", host=host, port=int(port_text))
