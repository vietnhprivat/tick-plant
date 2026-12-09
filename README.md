# tick-plant

A self-hosted real-time crypto market-data and quant platform: Coinbase quotes and trades flow through Kafka and Flink into ClickHouse and a Parquet lake, where a daily Ridge model, a live signal service, a paper trader and NautilusTrader backtests consume them. It is a portfolio project about the platform (ingestion, stream processing, orchestration, observability); no real orders are ever placed.

## Architecture

```mermaid
flowchart LR
    WS[Coinbase WebSocket] --> P[producer]
    P --> K1[(Kafka md.quotes, md.trades)]
    K1 --> F[Flink: bars_1m, spreads_1m, features_10s]
    F --> K2[(Kafka derived.*)]
    K1 --> S[sink]
    K2 --> S
    S --> CH[(ClickHouse)]
    REST[Coinbase REST] --> D[Dagster]
    CH --> D
    D --> L[(Parquet lake)]
    D --> M[(Ridge model)]
    K2 --> SIG[signal service]
    M --> SIG
    SIG --> K2
    K2 --> PT[paper trader]
    PT --> K2
    L --> N[NautilusTrader backtests]
    M --> N
    CH --> ST[Streamlit]
    L --> ST
    N --> ST
```

Dagster handles trade gap backfill from the REST API, the daily Parquet export, the instruments table and the daily Ridge model. Prometheus, Grafana, Loki and Alloy monitor the stack.

## Design decisions

- **Kafka as a replayable log.** Topics keep 7 days, capped at 2 GiB per partition, except `paper.fills`, which is kept forever. A sink that is down resumes from its committed offsets, and Flink restores from its latest retained checkpoint, so outages are caught up from the log rather than lost.
- **Event time with watermarks.** Flink windows on the exchange timestamp and closes them with watermarks, so bars and features do not depend on when messages happen to arrive.
- **At-least-once delivery, idempotent sinks.** Duplicates are expected; ClickHouse ReplacingMergeTree tables collapse them and readers use `FINAL`.
- **Gaps are measured.** Trade-id gap detection finds missing trades, and a Dagster asset backfills them from the REST API with an asset check that reports remaining gaps.
- **Two timestamps.** `exchange_ts` is the venue's clock, `recv_ts` is ours; the difference is a latency measure and event-time logic uses only the former.
- **One Dagster run per partition.** Each UTC day is its own run (the run coordinator allows one at a time), so a failed day is retried alone.
- **Training/serving parity.** Paper trading and backtests use one shared signal-timing constant and one model-selection rule.

## Run it from scratch

Prerequisites: Docker with Compose, and [uv](https://docs.astral.sh/uv/).

```bash
cp .env.example .env
mkdir -p data/lake data/models data/nautilus
make up
```

`make up` builds the images and starts everything. It creates the Kafka topics (`kafka-init`), applies the ClickHouse migrations (`clickhouse-migrate`) and submits the three Flink jobs (`flink-submit`). The `mkdir` keeps a rootful Docker from creating root-owned bind-mount directories. Then the producer, sink, signal service, paper trader, Dagster, Streamlit and monitoring services come up.

| Service | URL |
| --- | --- |
| Grafana | http://localhost:3001 (anonymous viewer, admin login from `GRAFANA_USER` / `GRAFANA_PASSWORD`) |
| Dagster | http://localhost:3000 |
| Streamlit | http://localhost:8501 |
| Kafka UI | http://localhost:8080 |
| Prometheus | http://localhost:9090 |
| Flink UI | http://localhost:8081 |
| ClickHouse HTTP | http://localhost:8123 (native protocol on 9000) |
| Kafka (host) | localhost:9092 |

Other targets: `make down` (takes Flink savepoints first), `make flink-stop`, `make reset` (also deletes volumes), `make logs`, `make topics`, `make migrate`, `make clickhouse` (SQL shell), `make gaps`, `make check-bars`.

## First run

Signals and the paper trader stay idle until a full UTC day has been exported to the lake and the first model has been trained from it. The `lake_daily` schedule does this automatically at 00:10 UTC for the previous day, and the first model becomes usable from 01:00 UTC on the following day. The instruments table is refreshed by the `instruments_daily` schedule at 00:05 UTC. Both schedules are enabled by default.

To process a missed or historical day by hand, open Dagster at http://localhost:3000 and go to Jobs, `lake_daily`, Materialize, then choose the partition (partitions start at 2026-12-08). The assets live in the groups `lake` and `models`.

## Daily operation

- `make up` rebuilds images and recreates only the containers whose image or configuration changed.
- `make deploy` rebuilds and restarts only the application services (producer, sink, signals, paper-trader, dagster-code, streamlit) without touching Kafka, ClickHouse or Flink. Use it after code changes.
- Flink job files are mounted from the host and `submit.sh` skips jobs that are already running, so `make up` does not redeploy changed job code. Run `make flink-stop`, which stops every running job with a savepoint, then `make up`: `submit.sh` resubmits the jobs with the new code, restored from those savepoints. `make down` takes the same savepoints before stopping the stack. See [Flink restarts](#flink-restarts) for changes that cannot restore.

## Flink restarts

Checkpoints are kept on cancel and failure. `make down` runs `make flink-stop` first, which
stops each running job with a savepoint under `savepoints/<job>` in the `flink-checkpoints`
volume. On `make up`, `flink/submit.sh` skips jobs that are not yet finished, cancelled or
failed, and restores the others from the newest savepoint or retained checkpoint of the job ids
recorded under `jobs/<job>`. It then deletes every retained checkpoint directory whose job id is
neither present on the cluster nor holding a restore point, every complete savepoint that is not
a restore point, and the records of deleted job ids. A job submitted by hand is pruned the same
way once it is no longer present.

The Table API cannot set operator uids, so Flink derives each uid from the operator's position
in the job graph. Changing an expression or a constant keeps the graph and restores fully.
Adding, removing or reordering an operator, or anything that changes chaining, such as a new
filter, moves the uids of the operators after it, and a change to an aggregate's accumulators
changes its state type. Unmatched state fails the job at startup, and a changed state type fails
it on every restart. Restores do not pass `--allowNonRestoredState`, because it would silently
drop the window state and bring back partial windows. To start one job fresh from its Kafka group offsets, here `features_10s`:

```bash
docker compose exec flink-jobmanager flink list --running
docker compose exec flink-jobmanager flink cancel <job id of features_10s>
docker compose exec flink-jobmanager bash -c '
  for job_id in $(ls /opt/flink/checkpoints/jobs/features_10s); do
    rm -rf /opt/flink/checkpoints/$job_id
  done
  rm -rf /opt/flink/checkpoints/jobs/features_10s /opt/flink/checkpoints/savepoints/features_10s'
docker compose run --rm --no-deps flink-submit
```

The first windows after a fresh start are partial, as before this change.

## Backtests

CLI:

```bash
uv run python -m tickplant_quant.backtest --start 2026-12-08 --end 2026-12-08 [--fees] \
    [--model-date 2026-12-08 | --placeholder]
```

Signals come from the ridge model (`model_signal_source`): lake `features_10s` rows predicted
with the model pinned by `--model-date`, or by default with the model in effect, as the live signal service
does: model D - 1 from D 01:00 UTC, model D - 2 before that. Each signal is stamped at
window_start + 20 s, which covers the p99 of the live emission lag. The backtest fills at the
first trade at or after that time, at the trade's price; the paper trader also waits for the
signal's emission and skips signals replayed after an outage. The training label starts there
too. The shared rules live in `tickplant.timing`. `--placeholder` uses the
1 minute mean reversion placeholder instead.
Paths come from `LAKE_ROOT`, `MODELS_ROOT` and `NAUTILUS_CATALOG_ROOT`.

Streamlit (`make app` locally, or the `streamlit` compose service) has four pages: live paper PnL, backtests on lake days, model coefficients and scores, and signal statistics (IC, hit rate, threshold trade returns, deciles).

## Repository layout

```
pipeline/       tickplant: producer, sink, signal service, paper trader, venue adapter
orchestration/  tickplant_orchestration: Dagster assets, schedules, REST backfill
quant/          tickplant_quant: lake and Nautilus catalog, strategy, backtests
app/            tickplant_app: Streamlit app
flink/          PyFlink jobs and submit script
infra/          Kafka topics, ClickHouse migrations and queries, monitoring config
docker-compose.yml, Makefile, .env.example
```

## Results

The Ridge model trained on one day of data has negative out-of-sample R squared and an information coefficient near zero. Paper trading and backtest PnL are negative after fees. There is no alpha here; the point of the project is the platform, and the model exists to exercise the training, serving and backtesting path end to end.
