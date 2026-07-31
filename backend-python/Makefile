.PHONY: sync format lint typecheck contracts test check ci

sync:
	uv sync --frozen

format:
	uv run ruff format .

lint:
	uv run ruff check .
	uv run ruff format --check .

typecheck:
	uv run mypy

contracts:
	uv run python scripts/contracts.py verify

test:
	uv run pytest

check: lint typecheck contracts test

ci:
	./scripts/ci.sh
