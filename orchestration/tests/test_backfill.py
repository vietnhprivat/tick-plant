import datetime
import os
import uuid
from pathlib import Path

import clickhouse_connect
import dagster as dg
import pytest
from clickhouse_connect.driver.exceptions import OperationalError
from tickplant_orchestration.backfill import find_gaps, require_day_complete

MIGRATIONS = Path(__file__).parents[2] / "infra" / "clickhouse" / "migrations"
DAY = "2026-12-08"


@pytest.fixture
def client():
    settings = {
        "host": os.environ.get("CLICKHOUSE_HOST", "localhost"),
        "port": int(os.environ.get("CLICKHOUSE_PORT", "8123")),
        "username": os.environ.get("CLICKHOUSE_USER", "tickplant"),
        "password": os.environ.get("CLICKHOUSE_PASSWORD", "tickplant"),
    }
    try:
        admin = clickhouse_connect.get_client(**settings)
    except OperationalError:
        pytest.skip("ClickHouse is not reachable")
    database = f"tickplant_test_{uuid.uuid4().hex}"
    admin.command(f"CREATE DATABASE {database}")
    try:
        for path in sorted(MIGRATIONS.glob("*.sql")):
            if path.name.startswith("001_"):
                continue
            admin.command(path.read_text().replace("tickplant.", f"{database}."))
        yield clickhouse_connect.get_client(**settings, database=database)
    finally:
        admin.command(f"DROP DATABASE {database}")


def insert_trades(client, symbol: str, trades: list[tuple[int, str]]) -> None:
    rows = []
    for trade_id, time in trades:
        timestamp = datetime.datetime.fromisoformat(time).replace(tzinfo=datetime.UTC)
        rows.append(
            ("coinbase", symbol, str(trade_id), 1, 1, "buy", timestamp, timestamp, "websocket")
        )
    columns = [
        "venue",
        "symbol",
        "trade_id",
        "price",
        "size",
        "taker_side",
        "exchange_ts",
        "recv_ts",
        "source",
    ]
    client.insert("trades", rows, column_names=columns)


def test_gaps_overlapping_the_day_include_those_crossing_midnight(client) -> None:
    insert_trades(client, "INSIDE", [(10, "2026-12-08 12:00:00"), (20, "2026-12-08 13:00:00")])
    insert_trades(client, "INTO_NEXT", [(10, "2026-12-08 23:30:00"), (20, "2026-12-09 00:30:00")])
    insert_trades(client, "FROM_PREV", [(10, "2026-12-07 23:30:00"), (20, "2026-12-08 00:30:00")])
    insert_trades(client, "ACROSS", [(10, "2026-12-07 23:30:00"), (20, "2026-12-09 00:30:00")])
    insert_trades(client, "PREV_DAY", [(10, "2026-12-07 10:00:00"), (20, "2026-12-07 11:00:00")])
    insert_trades(client, "NEXT_DAY", [(10, "2026-12-09 10:00:00"), (20, "2026-12-09 11:00:00")])
    insert_trades(client, "NO_GAP", [(10, "2026-12-08 23:59:00"), (11, "2026-12-09 00:01:00")])

    def gap_symbols(day: str) -> list[str]:
        symbols = []
        for symbol, previous_trade_id, trade_id, _, _ in find_gaps(client, day):
            assert (previous_trade_id, trade_id) == (10, 20)
            symbols.append(symbol)
        return symbols

    assert gap_symbols(DAY) == ["ACROSS", "FROM_PREV", "INSIDE", "INTO_NEXT"]
    assert gap_symbols("2026-12-09") == ["INTO_NEXT", "NEXT_DAY"]


def test_day_is_complete_only_once_rows_exist_after_it(client) -> None:
    insert_trades(client, "BTC-USD", [(1, "2026-12-08 23:59:59.999999")])
    with pytest.raises(dg.Failure, match="has not moved past 2026-12-08"):
        require_day_complete(client, "trades", "exchange_ts", DAY)

    insert_trades(client, "BTC-USD", [(2, "2026-12-09 00:00:00")])
    require_day_complete(client, "trades", "exchange_ts", DAY)
