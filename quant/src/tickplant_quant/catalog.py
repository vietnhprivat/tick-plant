import datetime
import json
from decimal import Decimal
from pathlib import Path

import numpy as np
import polars as pl
from nautilus_trader.model.data import QuoteTick, TradeTick
from nautilus_trader.model.enums import AggressorSide
from nautilus_trader.model.identifiers import InstrumentId, Symbol, Venue
from nautilus_trader.model.instruments import CurrencyPair
from nautilus_trader.model.objects import Currency, Money, Price, Quantity
from nautilus_trader.persistence.catalog import ParquetDataCatalog

from tickplant_quant.lake import VENUE as LAKE_VENUE
from tickplant_quant.lake import data_directory, days, existing_paths, lake_root

VENUE = Venue("COINBASE")
AGGRESSOR_SIDES = {"buy": AggressorSide.BUYER.value, "sell": AggressorSide.SELLER.value}
DAY_NANOSECONDS = 86_400 * 1_000_000_000


def catalog_root() -> Path:
    return data_directory("NAUTILUS_CATALOG_ROOT", "data/nautilus")


def instrument_id(symbol: str) -> InstrumentId:
    return InstrumentId(Symbol(symbol), VENUE)


def instrument_metadata(symbol: str) -> dict[str, str]:
    directory = lake_root() / "instruments" / f"venue={LAKE_VENUE}"
    paths = sorted(directory.glob("date=*/data.parquet"))
    for path in reversed(paths):
        instruments = pl.read_parquet(path).filter(pl.col("product_id") == symbol)
        if instruments.height > 0:
            return instruments.row(0, named=True)
    raise LookupError(
        f"No instrument metadata for {symbol} under {directory}: "
        "materialize the Dagster 'instruments' asset first"
    )


def currency_pair(metadata: dict[str, str]) -> CurrencyPair:
    price_increment = Price.from_str(metadata["price_increment"])
    size_increment = Quantity.from_str(metadata["base_increment"])
    size_precision = size_increment.precision
    quote_currency = Currency.from_str(metadata["quote_currency_id"])
    return CurrencyPair(
        instrument_id=instrument_id(metadata["product_id"]),
        raw_symbol=Symbol(metadata["product_id"]),
        base_currency=Currency.from_str(metadata["base_currency_id"]),
        quote_currency=quote_currency,
        price_precision=price_increment.precision,
        size_precision=size_precision,
        price_increment=price_increment,
        size_increment=size_increment,
        min_quantity=Quantity(float(metadata["base_min_size"]), size_precision),
        max_quantity=Quantity(float(metadata["base_max_size"]), size_precision),
        min_notional=Money(Decimal(metadata["quote_min_size"]), quote_currency),
        maker_fee=Decimal(0),
        taker_fee=Decimal(0),
        ts_event=0,
        ts_init=0,
    )


def with_taker_fee(instrument: CurrencyPair, taker_fee: Decimal) -> CurrencyPair:
    values = CurrencyPair.to_dict(instrument)
    values["maker_fee"] = str(taker_fee)
    values["taker_fee"] = str(taker_fee)
    return CurrencyPair.from_dict(values)


def floats(frame: pl.DataFrame, column: str) -> np.ndarray:
    return frame[column].cast(pl.Float64).to_numpy(writable=True)


def nanoseconds(frame: pl.DataFrame, column: str) -> np.ndarray:
    return frame[column].dt.epoch("ns").cast(pl.UInt64).to_numpy(writable=True)


def quote_ticks(quotes: pl.DataFrame, instrument: CurrencyPair) -> list[QuoteTick]:
    quotes = quotes.sort("recv_ts", maintain_order=True)
    return QuoteTick.from_raw_arrays_to_list(
        instrument.id,
        instrument.price_precision,
        instrument.size_precision,
        floats(quotes, "bid"),
        floats(quotes, "ask"),
        floats(quotes, "bid_size"),
        floats(quotes, "ask_size"),
        nanoseconds(quotes, "exchange_ts"),
        nanoseconds(quotes, "recv_ts"),
    )


def trade_ticks(trades: pl.DataFrame, instrument: CurrencyPair) -> list[TradeTick]:
    trades = trades.sort("recv_ts", maintain_order=True)
    aggressor_sides = trades["taker_side"].replace_strict(AGGRESSOR_SIDES, return_dtype=pl.UInt8)
    return TradeTick.from_raw_arrays_to_list(
        instrument.id,
        instrument.price_precision,
        instrument.size_precision,
        floats(trades, "price"),
        floats(trades, "size"),
        aggressor_sides.to_numpy(writable=True),
        trades["trade_id"].to_list(),
        nanoseconds(trades, "exchange_ts"),
        nanoseconds(trades, "recv_ts"),
    )


def open_catalog(directory: Path) -> ParquetDataCatalog:
    directory.mkdir(parents=True, exist_ok=True)
    return ParquetDataCatalog(directory)


def ensure_instrument(catalog: ParquetDataCatalog, symbol: str) -> CurrencyPair:
    existing = catalog.instruments(instrument_ids=[instrument_id(symbol).value])
    if existing:
        return existing[0]
    instrument = currency_pair(instrument_metadata(symbol))
    catalog.write_data([instrument])
    return instrument


def day_start_nanoseconds(day: datetime.date) -> int:
    start = datetime.datetime.combine(day, datetime.time(), datetime.UTC)
    return int(start.timestamp()) * 1_000_000_000


def fingerprint(paths: list[Path]) -> str:
    sources = []
    for path in paths:
        status = path.stat()
        sources.append([str(path), status.st_mtime_ns, status.st_size])
    return json.dumps(sources)


def received_between(paths: list[Path], start: int, end: int) -> pl.DataFrame:
    if not paths:
        return pl.DataFrame()
    frame = pl.read_parquet(paths)
    return frame.filter(pl.col("recv_ts").dt.epoch("ns").is_between(start, end))


def write_day(catalog: ParquetDataCatalog, instrument: CurrencyPair, day: datetime.date) -> None:
    start = day_start_nanoseconds(day)
    end = start + DAY_NANOSECONDS - 1
    symbol = instrument.raw_symbol.value
    for table, data_class, convert in (
        ("quotes", QuoteTick, quote_ticks),
        ("trades", TradeTick, trade_ticks),
    ):
        paths = existing_paths(table, symbol, day - datetime.timedelta(days=1), day)
        source = fingerprint(paths)
        marker = Path(catalog.path) / "lake_sources" / table / symbol / f"{day.isoformat()}.json"
        if marker.exists() and marker.read_text() == source:
            continue
        marker.unlink(missing_ok=True)
        catalog.delete_data_range(data_class, instrument.id.value, start, end)
        frame = received_between(paths, start, end)
        if frame.height > 0:
            catalog.write_data(convert(frame, instrument), start=start, end=end)
        marker.parent.mkdir(parents=True, exist_ok=True)
        marker.write_text(source)


def build_catalog(
    start_date: datetime.date,
    end_date: datetime.date,
    symbols: list[str],
    directory: Path,
) -> ParquetDataCatalog:
    catalog = open_catalog(directory)
    for symbol in symbols:
        instrument = ensure_instrument(catalog, symbol)
        for day in days(start_date, end_date):
            write_day(catalog, instrument, day)
    return catalog
