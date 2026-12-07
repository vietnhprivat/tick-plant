# tick-plant

Self-hosted crypto market data platform. Learning project for market data engineering:
Coinbase WebSocket → Kafka → ClickHouse → Parquet, with Flink, Polars and Nautilus Trader later.

No real trading.

## Layout

```
tick-plant/
├── pyproject.toml      uv workspace root, shared ruff/pytest config
├── pipeline/           data capture package (tickplant)
│   └── src/tickplant/
│       └── venues/     venue adapters (all Coinbase specifics live here)
└── data/               gitignored
```

## Setup

```bash
uv sync
cp .env.example .env
uv run pre-commit install
```

## Commands

```bash
make sync    # install workspace
make test    # pytest
make fmt     # ruff format + fix
make lint    # ruff check only
```

## Milestones

1. Coinbase L1 + trades → Kafka  ← in progress
2. Kafka → ClickHouse
3. ClickHouse → Parquet daily export
4. Flink SQL: 1m bars + spreads
5. Polars research on Parquet
6. Nautilus backtests
