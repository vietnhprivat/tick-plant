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

GAPS_QUERY = """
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
    WHERE venue = 'coinbase' AND toDate(exchange_ts) BETWEEN {day:Date} - 1 AND {day:Date} + 1
    WINDOW symbol_trades AS (
        PARTITION BY symbol
        ORDER BY toUInt64(trade_id)
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    )
)
WHERE previous_trade_id > 0
    AND trade_id > previous_trade_id + 1
    AND toDate(previous_exchange_ts) <= {day:Date}
    AND toDate(exchange_ts) >= {day:Date}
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
SELECT count()
FROM {table}
WHERE {time_column} >= toDateTime64({{day:Date}} + 1, 9, 'UTC')
"""


def require_day_complete(client: Client, table: str, time_column: str, day: str) -> None:
    query = COMPLETENESS_QUERY.format(table=table, time_column=time_column)
    rows_after_day = client.query(query, parameters={"day": day}).result_rows[0][0]
    if rows_after_day:
        return
    raise dg.Failure(
        f"{table} has no rows with {time_column} after {day}: "
        f"the pipeline has not moved past {day} yet, so the day may be incomplete"
    )


def find_gaps(client: Client, day: str) -> Sequence[Sequence[Any]]:
    return client.query(GAPS_QUERY, parameters={"day": day}).result_rows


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


@dg.asset(group_name="lake", partitions_def=daily_partitions)
def trades_backfill(
    context: dg.AssetExecutionContext, clickhouse: ClickHouseResource
) -> dg.MaterializeResult:
    client = clickhouse.get_client()
    day = context.partition_key
    require_day_complete(client, "trades", "exchange_ts", day)
    rest = CoinbaseRest()
    gaps = find_gaps(client, day)
    inserted = 0
    days_inserted = set()
    for gap in gaps:
        symbol, previous_trade_id, next_trade_id, _, _ = gap
        fetch_page = partial(rest.trades_page, symbol)
        trades = missing_trades(fetch_page, previous_trade_id, next_trade_id)
        existing = existing_trade_ids(client, symbol, gap)
        rows = []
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
    metadata = {
        "gaps_found": len(gaps),
        "trades_inserted": inserted,
        "days_inserted": sorted(days_inserted),
    }
    return dg.MaterializeResult(metadata=metadata)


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
