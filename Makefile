.PHONY: help sync test fmt lint up down reset logs topics producer consumer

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

up:
	docker compose up -d

down:
	docker compose down

reset:
	docker compose down -v
	docker compose up -d

logs:
	docker compose logs -f kafka

topics:
	docker compose run --rm kafka-init

producer:
	uv run python -m tickplant.producer.main

consumer:
	uv run python -m tickplant.consumer.main
