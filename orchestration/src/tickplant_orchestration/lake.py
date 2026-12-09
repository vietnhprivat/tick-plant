import os
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import dagster as dg
import pyarrow as pa
import pyarrow.parquet as pq
from clickhouse_connect.driver.client import Client

from tickplant_orchestration.backfill import (
    completeness_retry_policy,
    daily_partitions,
    require_day_complete,
    trades_backfill,
)
from tickplant_orchestration.resources import ClickHouseResource

TABLE_QUERY = """
SELECT * EXCEPT (venue, symbol)
FROM {table} FINAL
WHERE venue = {{venue:String}}
    AND symbol = {{symbol:String}}
    AND toDate({time_column}) = {{day:Date}}
ORDER BY {order_by}
"""

BARS_QUERY = """
SELECT
    toDateTime64(toStartOfMinute(exchange_ts), 9, 'UTC') AS window_start,
    argMin(price, toUInt64(trade_id)) AS open,
    max(price) AS high,
    min(price) AS low,
    argMax(price, toUInt64(trade_id)) AS close,
    CAST(sum(size) AS Decimal(18, 8)) AS volume,
    CAST(sumIf(size, taker_side = 'buy') AS Decimal(18, 8)) AS buy_volume,
    CAST(sumIf(size, taker_side = 'sell') AS Decimal(18, 8)) AS sell_volume,
    CAST(sum(toDecimal128(price, 8) * size) / sum(size) AS Decimal(18, 8)) AS vwap,
    toUInt32(count()) AS trade_count
FROM trades FINAL
WHERE venue = {venue:String}
    AND symbol = {symbol:String}
    AND toDate(exchange_ts) = {day:Date}
GROUP BY window_start
ORDER BY window_start
"""

ROW_COUNT_CHECK = "row_count_matches_clickhouse"
WINDOW_COUNT_CHECK = "windows_per_symbol"
WINDOWS_PER_DAY = 8640
MINIMUM_WINDOWS = int(WINDOWS_PER_DAY * 0.95)


def lake_root() -> Path:
    return Path(os.environ.get("LAKE_ROOT", "data/lake"))


def write_parquet(table: pa.Table, directory: Path) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / "data.parquet"
    temporary = directory / ".data.parquet.tmp"
    pq.write_table(table, temporary, compression="zstd")
    os.replace(temporary, path)
    return path


def symbols_for_day(
    client: Client, table: str, time_column: str, day: str
) -> Sequence[Sequence[Any]]:
    query = f"""
    SELECT DISTINCT venue, symbol
    FROM {table} FINAL
    WHERE toDate({time_column}) = {{day:Date}}
    ORDER BY venue, symbol
    """
    return client.query(query, parameters={"day": day}).result_rows


def export_query(
    client: Client, table_name: str, query: str, symbols: Sequence[Sequence[Any]], day: str
) -> dict[str, dict[str, int | str]]:
    written = {}
    for venue, symbol in symbols:
        parameters = {"venue": venue, "symbol": symbol, "day": day}
        table = client.query_arrow(query, parameters=parameters, use_strings=True)
        directory = lake_root() / table_name / f"venue={venue}" / f"symbol={symbol}" / f"date={day}"
        path = write_parquet(table, directory)
        written[f"{venue}/{symbol}"] = {"rows": table.num_rows, "path": str(path)}
    return written


def export_day(
    client: Client, table: str, time_column: str, day: str, order_by: str
) -> dict[str, dict[str, int | str]]:
    require_day_complete(client, table, time_column, day)
    query = TABLE_QUERY.format(table=table, time_column=time_column, order_by=order_by)
    symbols = symbols_for_day(client, table, time_column, day)
    return export_query(client, table, query, symbols, day)


def export_result(
    client: Client,
    written: dict[str, dict[str, int | str]],
    count_query: str,
    day: str,
    checks: Sequence[dg.AssetCheckResult] = (),
) -> dg.MaterializeResult:
    rows_written = 0
    for export in written.values():
        rows_written += int(export["rows"])
    clickhouse_rows = client.query(count_query, parameters={"day": day}).result_rows[0][0]
    check = dg.AssetCheckResult(
        check_name=ROW_COUNT_CHECK,
        passed=rows_written == clickhouse_rows,
        metadata={"rows_written": rows_written, "clickhouse_rows": clickhouse_rows},
    )
    return dg.MaterializeResult(
        metadata={"rows": rows_written, "exports": written},
        check_results=[check, *checks],
    )


def table_count_query(table: str, time_column: str) -> str:
    return f"SELECT count() FROM {table} FINAL WHERE toDate({time_column}) = {{day:Date}}"


def window_count_check(written: dict[str, dict[str, int | str]]) -> dg.AssetCheckResult:
    windows = {}
    for key, export in written.items():
        windows[key] = int(export["rows"])
    return dg.AssetCheckResult(
        check_name=WINDOW_COUNT_CHECK,
        passed=bool(windows) and min(windows.values()) >= MINIMUM_WINDOWS,
        severity=dg.AssetCheckSeverity.WARN,
        metadata={"expected": WINDOWS_PER_DAY, "minimum": MINIMUM_WINDOWS, **windows},
    )


def row_count_check(asset_name: str) -> list[dg.AssetCheckSpec]:
    return [dg.AssetCheckSpec(ROW_COUNT_CHECK, asset=asset_name, partitions_def=daily_partitions)]


@dg.asset(
    group_name="lake",
    partitions_def=daily_partitions,
    retry_policy=completeness_retry_policy,
    deps=[trades_backfill],
    check_specs=row_count_check("lake_trades"),
)
def lake_trades(
    context: dg.AssetExecutionContext, clickhouse: ClickHouseResource
) -> dg.MaterializeResult:
    client = clickhouse.get_client()
    day = context.partition_key
    written = export_day(client, "trades", "exchange_ts", day, "exchange_ts, toUInt64(trade_id)")
    return export_result(client, written, table_count_query("trades", "exchange_ts"), day)


@dg.asset(
    group_name="lake",
    partitions_def=daily_partitions,
    retry_policy=completeness_retry_policy,
    check_specs=row_count_check("lake_quotes"),
)
def lake_quotes(
    context: dg.AssetExecutionContext, clickhouse: ClickHouseResource
) -> dg.MaterializeResult:
    client = clickhouse.get_client()
    day = context.partition_key
    written = export_day(client, "quotes", "exchange_ts", day, "exchange_ts")
    return export_result(client, written, table_count_query("quotes", "exchange_ts"), day)


@dg.asset(
    group_name="lake",
    partitions_def=daily_partitions,
    retry_policy=completeness_retry_policy,
    check_specs=row_count_check("lake_spreads"),
)
def lake_spreads(
    context: dg.AssetExecutionContext, clickhouse: ClickHouseResource
) -> dg.MaterializeResult:
    client = clickhouse.get_client()
    day = context.partition_key
    written = export_day(client, "spreads_1m", "window_start", day, "window_start")
    return export_result(client, written, table_count_query("spreads_1m", "window_start"), day)


@dg.asset(
    group_name="lake",
    partitions_def=daily_partitions,
    retry_policy=completeness_retry_policy,
    check_specs=[
        *row_count_check("lake_features"),
        dg.AssetCheckSpec(
            WINDOW_COUNT_CHECK,
            asset="lake_features",
            partitions_def=daily_partitions,
            description=(
                f"Warns when a symbol has fewer than {MINIMUM_WINDOWS} of the {WINDOWS_PER_DAY} "
                "10 s windows in a day. Flink emits no window without quotes, so a few missing "
                "windows are normal."
            ),
        ),
    ],
)
def lake_features(
    context: dg.AssetExecutionContext, clickhouse: ClickHouseResource
) -> dg.MaterializeResult:
    client = clickhouse.get_client()
    day = context.partition_key
    written = export_day(client, "features_10s", "window_start", day, "window_start")
    count_query = table_count_query("features_10s", "window_start")
    return export_result(client, written, count_query, day, [window_count_check(written)])


@dg.asset(
    group_name="lake",
    partitions_def=daily_partitions,
    retry_policy=completeness_retry_policy,
    deps=[trades_backfill],
    check_specs=row_count_check("lake_bars"),
)
def lake_bars(
    context: dg.AssetExecutionContext, clickhouse: ClickHouseResource
) -> dg.MaterializeResult:
    client = clickhouse.get_client()
    day = context.partition_key
    require_day_complete(client, "trades", "exchange_ts", day)
    symbols = symbols_for_day(client, "trades", "exchange_ts", day)
    written = export_query(client, "bars_1m", BARS_QUERY, symbols, day)
    count_query = """
    SELECT uniqExact(venue, symbol, toStartOfMinute(exchange_ts))
    FROM trades FINAL
    WHERE toDate(exchange_ts) = {day:Date}
    """
    return export_result(client, written, count_query, day)
