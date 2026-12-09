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
├── quant/              Nautilus Trader backtests over the lake (tickplant_quant)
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

## Backtests

```bash
uv run python -m tickplant_quant.backtest --start 2026-12-08 --end 2026-12-08 [--fees] \
    [--model-date 2026-12-08 | --placeholder]
```

Signals come from the ridge model (`model_signal_source`): lake `features_10s` rows predicted
with the given model, or by default with the newest model trained before each row's date, as
the live signal service does. Each signal is stamped at window_start + 15 s: the 10 s window
plus the 5 s the Flink watermark holds it, so backtest and live timing match. `--placeholder`
uses the 1 minute mean reversion placeholder instead.

`run_backtest` in `tickplant_quant.backtest` returns fills, positions, an equity curve and
summary stats. Paths come from environment variables; relative values resolve against the
repository root, not the working directory:

- `LAKE_ROOT` (default `data/lake`): the Parquet lake, including the `instruments` table
  written by the Dagster `instruments` asset
- `NAUTILUS_CATALOG_ROOT` (default `data/nautilus`): the Nautilus catalog built from the lake
- `MODELS_ROOT` (default `data/models`): ridge models written by the Dagster `ridge_model` asset

## Milestones

1. Coinbase L1 + trades → Kafka  ← in progress
2. Kafka → ClickHouse
3. ClickHouse → Parquet daily export
4. Flink SQL: 1m bars + spreads
5. Polars research on Parquet
6. Nautilus backtests
