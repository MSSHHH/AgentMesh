#!/usr/bin/env bash
set -euo pipefail

uv sync --frozen
uv run --frozen ruff check .
uv run --frozen ruff format --check .
uv run --frozen mypy
uv run --frozen python scripts/contracts.py verify
uv run --frozen pytest
