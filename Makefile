.PHONY: help sync test fmt lint

help:
	@grep -E '^[a-z-]+:' Makefile | cut -d: -f1

sync:
	uv sync

test:
	uv run pytest

fmt:
	uv run ruff format .
	uv run ruff check --fix .

lint:
	uv run ruff format --check .
	uv run ruff check .
