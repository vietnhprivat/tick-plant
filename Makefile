BASE ?= origin/main
export BUILDX_NO_DEFAULT_ATTESTATIONS := 1

.PHONY: help sync test fmt lint up deploy down flink-stop reset logs topics producer consumer sink signals paper-trader app clickhouse gaps check-bars migrate check-migrations

help:
	@grep -E '^[a-z-]+:' Makefile | cut -d: -f1

sync:
	uv sync
	uv sync --project flink

test:
	uv run pytest

fmt:
	uv run ruff format .
	uv run ruff check --fix .

lint:
	uv run ruff format --check .
	uv run ruff check .

up:
	docker compose up -d --build

deploy:
	docker compose up -d --build --no-deps producer sink signals paper-trader dagster-code streamlit

down:
	-$(MAKE) flink-stop
	docker compose down

flink-stop:
	docker compose run --rm --no-deps flink-submit bash /opt/flink/stop.sh

reset:
	docker compose down -v
	docker compose up -d --build

logs:
	docker compose logs -f producer sink signals paper-trader

topics:
	docker compose run --rm kafka-init

producer:
	uv run python -m tickplant.producer.main

consumer:
	uv run python -m tickplant.consumer.main

clickhouse:
	docker compose exec clickhouse clickhouse-client --user tickplant --password tickplant

gaps:
	docker compose exec -T clickhouse clickhouse-client --user tickplant --password tickplant --format PrettyCompact < infra/clickhouse/queries/trade_gaps.sql

check-bars:
	docker compose exec -T clickhouse clickhouse-client --user tickplant --password tickplant --format PrettyCompact < infra/clickhouse/queries/check_bars.sql

migrate:
	docker compose run --rm clickhouse-migrate

check-migrations:
	bash infra/clickhouse/check_migrations.sh $(BASE)

sink:
	METRICS_PORT=8001 uv run python -m tickplant.sinks.clickhouse

signals:
	METRICS_PORT=8002 uv run python -m tickplant.signals.main

paper-trader:
	METRICS_PORT=8003 uv run python -m tickplant.paper.main

app:
	uv run streamlit run app/streamlit_app.py
