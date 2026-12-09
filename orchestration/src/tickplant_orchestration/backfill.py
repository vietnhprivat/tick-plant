from collections.abc import Sequence
from functools import partial
from typing import Any

import dagster as dg
from clickhouse_connect.driver.client import Client

from tickplant_orchestration.coinbase_rest import (
    TRADE_COLUMNS,
    CoinbaseRest,
    missing_trades,
    to_row,
)
from tickplant_orchestration.resources import ClickHouseResource

daily_partitions = dg.DailyPartitionsDefinition(start_date="2026-12-08")

LOOKAROUND_DAYS = 7

GAPS_QUERY = """
WITH
    toDateTime64({day:Date}, 9, 'UTC') AS day_start,
    day_start + INTERVAL 1 DAY AS day_end,
    day_start - INTERVAL {lookaround_days:UInt32} DAY AS lookback_start,
    day_end + INTERVAL {lookaround_days:UInt32} DAY AS lookahead_end
SELECT
    symbol,
    previous_trade_id,
    trade_id,
    toUnixTimestamp64Nano(previous_exchange_ts),
    toUnixTimestamp64Nano(exchange_ts)
FROM (
    SELECT
        symbol,
        toUInt64(trade_id) AS trade_id,
        exchange_ts,
        lagInFrame(toUInt64(trade_id)) OVER symbol_trades AS previous_trade_id,
        lagInFrame(exchange_ts) OVER symbol_trades AS previous_exchange_ts
    FROM trades FINAL
    WHERE venue = 'coinbase'
        AND exchange_ts >= lookback_start
        AND exchange_ts < lookahead_end
        AND (
            exchange_ts >= day_start AND exchange_ts < day_end
            OR (symbol, exchange_ts) IN (
                SELECT symbol, max(exchange_ts)
                FROM trades
                WHERE venue = 'coinbase'
                    AND exchange_ts >= lookback_start
                    AND exchange_ts < day_start
                GROUP BY symbol
            )
            OR (symbol, exchange_ts) IN (
                SELECT symbol, min(exchange_ts)
                FROM trades
                WHERE venue = 'coinbase'
                    AND exchange_ts >= day_end
                    AND exchange_ts < lookahead_end
                GROUP BY symbol
            )
        )
    WINDOW symbol_trades AS (
        PARTITION BY symbol
        ORDER BY toUInt64(trade_id)
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    )
)
WHERE previous_trade_id > 0 AND trade_id > previous_trade_id + 1
ORDER BY symbol, trade_id
"""

EXISTING_QUERY = """
SELECT trade_id
FROM trades FINAL
WHERE venue = 'coinbase'
    AND symbol = {symbol:String}
    AND exchange_ts BETWEEN fromUnixTimestamp64Nano({start:Int64}, 'UTC')
        AND fromUnixTimestamp64Nano({end:Int64}, 'UTC')
    AND toUInt64(trade_id) > {previous_trade_id:UInt64}
    AND toUInt64(trade_id) < {next_trade_id:UInt64}
"""


COMPLETENESS_QUERY = """
SELECT 1
FROM {table}
WHERE {time_column} >= toDateTime64({{day:Date}} + 1, 9, 'UTC')
LIMIT 1
"""

completeness_retry_policy = dg.RetryPolicy(max_retries=4, delay=180, backoff=dg.Backoff.EXPONENTIAL)


def require_day_complete(client: Client, table: str, time_column: str, day: str) -> None:
    query = COMPLETENESS_QUERY.format(table=table, time_column=time_column)
    if client.query(query, parameters={"day": day}).result_rows:
        return
    raise dg.Failure(
        f"{table} has no rows with {time_column} after {day}: "
        f"the pipeline has not moved past {day} yet, so the day may be incomplete"
    )


def find_gaps(client: Client, day: str) -> Sequence[Sequence[Any]]:
    """Find trade id gaps whose missing trades may fall on `day`.

    Each symbol's trades on the day are joined with its last trade before the day and its first
    trade after it, each looked up at most LOOKAROUND_DAYS (7, the Kafka retention) away, so
    every gap between consecutive trades in that set overlaps the day.
    """
    parameters = {"day": day, "lookaround_days": LOOKAROUND_DAYS}
    return client.query(GAPS_QUERY, parameters=parameters).result_rows


def existing_trade_ids(client: Client, symbol: str, gap: Sequence[Any]) -> set[str]:
    _, previous_trade_id, next_trade_id, start, end = gap
    parameters = {
        "symbol": symbol,
        "start": start,
        "end": end,
        "previous_trade_id": previous_trade_id,
        "next_trade_id": next_trade_id,
    }
    rows = client.query(EXISTING_QUERY, parameters=parameters).result_rows
    return {row[0] for row in rows}


@dg.asset(
    group_name="lake",
    partitions_def=daily_partitions,
    retry_policy=completeness_retry_policy,
)
def trades_backfill(
    context: dg.AssetExecutionContext, clickhouse: ClickHouseResource
) -> dg.MaterializeResult:
    client = clickhouse.get_client()
    day = context.partition_key
    require_day_complete(client, "trades", "exchange_ts", day)
    rest = CoinbaseRest()
    gaps = find_gaps(client, day)
    inserted = 0
    for gap in gaps:
        symbol, previous_trade_id, next_trade_id, _, _ = gap
        fetch_page = partial(rest.trades_page, symbol)
        trades = missing_trades(fetch_page, previous_trade_id, next_trade_id)
        existing = existing_trade_ids(client, symbol, gap)
        rows = []
        days_inserted = set()
        for trade in trades:
            if str(trade["trade_id"]) in existing:
                continue
            rows.append(to_row(symbol, trade))
            days_inserted.add(trade["time"][:10])
        context.log.info(
            f"{symbol} gap {previous_trade_id}..{next_trade_id}: "
            f"fetched {len(trades)}, inserting {len(rows)}"
        )
        if not rows:
            continue
        client.insert("trades", rows, column_names=TRADE_COLUMNS)
        inserted += len(rows)
        observation = dg.AssetObservation(
            asset_key=context.asset_key,
            partition=day,
            metadata={"days_inserted": sorted(days_inserted)},
        )
        context.log_event(observation)
    return dg.MaterializeResult(metadata={"gaps_found": len(gaps), "trades_inserted": inserted})


@dg.asset_check(asset=trades_backfill, partitions_def=daily_partitions)
def no_trade_gaps(
    context: dg.AssetCheckExecutionContext, clickhouse: ClickHouseResource
) -> dg.AssetCheckResult:
    gaps = find_gaps(clickhouse.get_client(), context.partition_key)
    missing = 0
    for _, previous_trade_id, next_trade_id, _, _ in gaps:
        missing += next_trade_id - previous_trade_id - 1
    return dg.AssetCheckResult(
        passed=not gaps, metadata={"gaps_remaining": len(gaps), "trades_missing": missing}
    )
