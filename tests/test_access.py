import pytest
from fastapi.testclient import TestClient

from search_service.app import app


def test_catalog_write_token_boundary(monkeypatch: pytest.MonkeyPatch) -> None:
    with TestClient(app) as client:
        url = "/v1/listings/fixture"
        assert client.put(url).status_code == 401
        assert client.put(url, headers={"Authorization": "Bearer " + "B" * 43}).status_code == 401
        assert (
            client.put(url, headers=[("Authorization", "Bearer " + "A" * 43)] * 2).status_code
            == 401
        )
        monkeypatch.delenv("CATALOG_WRITE_TOKEN")
        assert client.put(url).status_code == 503
