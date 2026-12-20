.PHONY: fmt fmt-check lint typecheck test test-integration build scan check hooks

fmt:
	uv run --locked ruff format .

fmt-check:
	uv run --locked ruff format --check .

lint:
	uv run --locked ruff check .

typecheck:
	uv run --locked mypy src tests

test:
	uv run --locked pytest --cov=search_service --cov-fail-under=80

test-integration:
	uv run --locked pytest -m integration

build:
	uv build

scan:
	uv run --locked pip-audit
	gitleaks dir . --no-banner

check: fmt-check lint typecheck test build scan

hooks:
	git config core.hooksPath .githooks
