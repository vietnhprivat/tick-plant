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
├── app/                Streamlit research and PnL app (tickplant_app)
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
with the given model, or by default with the model in effect, as the live signal service
does: model D - 1 from D 01:00 UTC, model D - 2 before that. Each signal is stamped at
window_start + 20 s, which covers the p99 of the live emission lag. The backtest fills at the
first trade at or after that time, at the trade's price; the paper trader also waits for the
signal's emission and skips signals replayed after an outage. The training label starts there
too. The shared rules live in `tickplant.timing`. `--placeholder` uses the
1 minute mean reversion placeholder instead.

`run_backtest` in `tickplant_quant.backtest` returns fills, positions, an equity curve and
summary stats. Paths come from environment variables; relative values resolve against the
repository root, not the working directory:

- `LAKE_ROOT` (default `data/lake`): the Parquet lake, including the `instruments` table
  written by the Dagster `instruments` asset
- `NAUTILUS_CATALOG_ROOT` (default `data/nautilus`): the Nautilus catalog built from the lake
- `MODELS_ROOT` (default `data/models`): ridge models written by the Dagster `ridge_model` asset

## Flink restarts

Checkpoints are kept on cancel and failure. `make down` runs `make flink-stop` first, which
stops each running job with a savepoint under `savepoints/<job>` in the `flink-checkpoints`
volume. On `make up`, `flink/submit.sh` skips jobs that are not yet finished, cancelled or
failed, and restores the others from the newest savepoint or retained checkpoint of the job ids
recorded under `jobs/<job>`. It then deletes checkpoint and savepoint directories that are
neither a running job's nor a restore point.

The Table API cannot set operator uids, so Flink derives them from the job graph. A change
that keeps the operator graph and state types, such as a different expression or threshold,
restores fully. Restores pass `--allowNonRestoredState`, so state for operators that no longer
exist is dropped. A change to an aggregation's state types fails on restore: delete
`jobs/<job>` and `savepoints/<job>` in the volume to start that job fresh from its Kafka group
offsets.

## App

```bash
make app    # http://localhost:8501, or the compose service streamlit
```

Four pages: live paper trading PnL from ClickHouse `paper_fills`, marked to the latest
`features_10s` mid; backtests on lake days; ridge model coefficients and scores; and signal
statistics (IC, hit rate, threshold trade returns, deciles) against the realized 60 s mid
return, from live `signals_10s` or replayed from the lake. It reads `LAKE_ROOT`,
`MODELS_ROOT`, `NAUTILUS_CATALOG_ROOT` and the `CLICKHOUSE_*` variables the sink uses.

## Milestones

1. Coinbase L1 + trades → Kafka  ← in progress
2. Kafka → ClickHouse
3. ClickHouse → Parquet daily export
4. Flink SQL: 1m bars + spreads
5. Polars research on Parquet
6. Nautilus backtests
