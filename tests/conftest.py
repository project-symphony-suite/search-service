import pytest


@pytest.fixture(autouse=True)
def workload_credentials(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CATALOG_WRITE_TOKEN", "A" * 43)
