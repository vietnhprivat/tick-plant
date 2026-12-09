import datetime
import os
from pathlib import Path
from typing import Any

import clickhouse_connect
import polars as pl
import streamlit as st
from clickhouse_connect.driver.client import Client
from tickplant.model import Model, load_model, model_cutoff
from tickplant.signals.main import SIGNAL_NAME
from tickplant_quant.lake import VENUE, days, lake_root, models_root, read_days
from tickplant_quant.signals import PREDICTION_SCHEMA, model_predictions

LIVE_TTL = 10
RESEARCH_TTL = 60
LAKE_TTL = 300

FILLS_QUERY = """
SELECT symbol, strategy, signal, fill_ts, side, quantity, price, notional, position_after
FROM paper_fills FINAL
WHERE venue = {venue:String}
ORDER BY fill_ts
"""

MARKS_QUERY = """
SELECT window_start + INTERVAL 10 SECOND AS ts, symbol, mid
FROM features_10s FINAL
WHERE venue = {venue:String}
    AND symbol IN {symbols:Array(String)}
    AND window_start >= {start:DateTime64(9, 'UTC')} - INTERVAL 10 SECOND
ORDER BY ts
"""

SIGNALS_QUERY = """
SELECT window_start, predicted_return
FROM signals_10s FINAL
WHERE venue = {venue:String}
    AND symbol = {symbol:String}
    AND signal = {signal:String}
    AND toDate(window_start) BETWEEN {start:Date} AND {end:Date}
ORDER BY window_start
"""

MIDS_QUERY = """
SELECT window_start, mid
FROM features_10s FINAL
WHERE venue = {venue:String}
    AND symbol = {symbol:String}
    AND toDate(window_start) BETWEEN {start:Date} AND {end:Date} + 1
ORDER BY window_start
"""


@st.cache_resource
def clickhouse() -> Client:
    return clickhouse_connect.get_client(
        host=os.environ.get("CLICKHOUSE_HOST", "localhost"),
        port=int(os.environ.get("CLICKHOUSE_PORT", "8123")),
        username=os.environ.get("CLICKHOUSE_USER", "tickplant"),
        password=os.environ.get("CLICKHOUSE_PASSWORD", "tickplant"),
        database="tickplant",
        autogenerate_session_id=False,
    )


def query(sql: str, parameters: dict[str, Any]) -> pl.DataFrame:
    return pl.DataFrame(clickhouse().query_arrow(sql, parameters=parameters, use_strings=True))


@st.cache_data(ttl=LIVE_TTL)
def tables() -> list[str]:
    rows = clickhouse().query("SHOW TABLES").result_rows
    names = []
    for row in rows:
        names.append(row[0])
    return names


@st.cache_data(ttl=LIVE_TTL)
def paper_fills() -> pl.DataFrame | None:
    if "paper_fills" not in tables():
        return None
    return query(FILLS_QUERY, {"venue": VENUE})


@st.cache_data(ttl=LIVE_TTL)
def marks(symbols: list[str], start: datetime.datetime) -> pl.DataFrame:
    """Mid of each 10 s window, stamped at the window's end when it becomes known."""
    return query(MARKS_QUERY, {"venue": VENUE, "symbols": symbols, "start": start})


@st.cache_data(ttl=RESEARCH_TTL)
def live_signals(
    symbol: str, start_date: datetime.date, end_date: datetime.date
) -> pl.DataFrame | None:
    if "signals_10s" not in tables():
        return None
    parameters = {
        "venue": VENUE,
        "symbol": symbol,
        "signal": SIGNAL_NAME,
        "start": start_date,
        "end": end_date,
    }
    return query(SIGNALS_QUERY, parameters)


@st.cache_data(ttl=RESEARCH_TTL)
def clickhouse_mids(
    symbol: str, start_date: datetime.date, end_date: datetime.date
) -> pl.DataFrame:
    parameters = {"venue": VENUE, "symbol": symbol, "start": start_date, "end": end_date}
    return query(MIDS_QUERY, parameters)


def partition_values(directory: Path, prefix: str) -> list[str]:
    values = set()
    for path in directory.glob(f"*/{prefix}=*"):
        values.add(path.name.removeprefix(f"{prefix}="))
    return sorted(values)


@st.cache_data(ttl=LAKE_TTL)
def lake_days(table: str) -> list[datetime.date]:
    directory = lake_root() / table / f"venue={VENUE}"
    dates = []
    for value in partition_values(directory, "date"):
        dates.append(datetime.date.fromisoformat(value))
    return dates


@st.cache_data(ttl=LAKE_TTL)
def lake_symbols(table: str) -> list[str]:
    return partition_values(lake_root() / table, "symbol")


@st.cache_data(ttl=LAKE_TTL)
def lake_mids(symbol: str, start_date: datetime.date, end_date: datetime.date) -> pl.DataFrame:
    features = read_days("features_10s", symbol, start_date, end_date + datetime.timedelta(days=1))
    if features is None:
        return pl.DataFrame(schema={"window_start": pl.Datetime("ns", "UTC"), "mid": pl.Float64})
    return features.select("window_start", "mid")


@st.cache_data(ttl=LAKE_TTL)
def lake_predictions(
    symbol: str,
    start_date: datetime.date,
    end_date: datetime.date,
    model_date: datetime.date | None,
    models_version: float,
) -> pl.DataFrame:
    """Lake features predicted as in model_predictions; models_version only keys the cache."""
    features = read_days("features_10s", symbol, start_date, end_date)
    if features is None:
        return pl.DataFrame(schema=PREDICTION_SCHEMA)
    return model_predictions(features, symbol, model_date)


def model_symbols() -> list[str]:
    symbols = []
    for path in sorted(models_root().glob("symbol=*")):
        symbols.append(path.name.removeprefix("symbol="))
    return symbols


def model_dates(symbols: list[str]) -> list[datetime.date]:
    """Dates with a trained model for every one of the symbols, newest first."""
    common: set[str] | None = None
    for symbol in symbols:
        dates = set()
        for path in (models_root() / f"symbol={symbol}").glob("date=*/model.json"):
            dates.add(path.parent.name.removeprefix("date="))
        common = dates if common is None else common & dates
    result = []
    for value in sorted(common or set(), reverse=True):
        result.append(datetime.date.fromisoformat(value))
    return result


def models_version(symbol: str) -> float:
    """Newest model.json modification time, a cache key so a new model shows at once."""
    newest = 0.0
    for path in (models_root() / f"symbol={symbol}").glob("date=*/model.json"):
        newest = max(newest, path.stat().st_mtime)
    return newest


def missing_models(
    symbols: list[str], start_date: datetime.date, end_date: datetime.date
) -> list[str]:
    """Days that start without a model in effect, one message per symbol."""
    messages = []
    for symbol in symbols:
        dates = model_dates([symbol])
        uncovered = []
        for day in days(start_date, end_date):
            day_start = datetime.datetime.combine(day, datetime.time(), datetime.UTC)
            if dates and dates[-1] <= model_cutoff(day_start):
                continue
            uncovered.append(day.isoformat())
        if uncovered:
            messages.append(f"{symbol}: no model in effect at the start of {', '.join(uncovered)}")
    return messages


@st.cache_data(ttl=LAKE_TTL)
def model_history(symbol: str, models_version: float) -> pl.DataFrame:
    """Scores of every trained model for the symbol; models_version only keys the cache."""
    rows = []
    for trained_on in model_dates([symbol]):
        metrics = symbol_model(symbol, trained_on).metrics
        rows.append(
            {
                "trained_on": trained_on.isoformat(),
                "rows": metrics.get("rows"),
                "r2_in_sample": metrics.get("r2_in_sample"),
                "r2_out_of_sample": metrics.get("r2_out_of_sample"),
                "ic_out_of_sample": metrics.get("ic_out_of_sample"),
            }
        )
    return pl.DataFrame(rows)


def symbol_model(symbol: str, day: datetime.date) -> Model:
    return load_model(models_root() / f"symbol={symbol}" / f"date={day.isoformat()}" / "model.json")
