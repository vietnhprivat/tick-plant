import datetime
import json
import urllib.request
from decimal import Decimal
from pathlib import Path

import numpy as np
import polars as pl
from nautilus_trader.model.currencies import USD
from nautilus_trader.model.data import QuoteTick, TradeTick
from nautilus_trader.model.enums import AggressorSide
from nautilus_trader.model.identifiers import InstrumentId, Symbol, Venue
from nautilus_trader.model.instruments import CurrencyPair
from nautilus_trader.model.objects import Currency, Money, Price, Quantity
from nautilus_trader.persistence.catalog import ParquetDataCatalog

from tickplant_quant.lake import VENUE as LAKE_VENUE
from tickplant_quant.lake import days, lake_path, lake_root

VENUE = Venue("COINBASE")
DEFAULT_CATALOG_DIRECTORY = Path("data/nautilus")
PRODUCT_URL = "https://api.coinbase.com/api/v3/brokerage/market/products/{symbol}"
AGGRESSOR_SIDES = {"buy": AggressorSide.BUYER.value, "sell": AggressorSide.SELLER.value}
DAY_NANOSECONDS = 86_400 * 1_000_000_000


def instrument_id(symbol: str) -> InstrumentId:
    return InstrumentId(Symbol(symbol), VENUE)


def instrument_metadata(symbol: str) -> dict[str, str]:
    paths = sorted(
        (lake_root() / "instruments" / f"venue={LAKE_VENUE}").glob("date=*/data.parquet")
    )
    for path in reversed(paths):
        instruments = pl.read_parquet(path).filter(pl.col("product_id") == symbol)
        if instruments.height > 0:
            return instruments.row(0, named=True)
    with urllib.request.urlopen(PRODUCT_URL.format(symbol=symbol), timeout=10) as response:
        return json.load(response)


def currency_pair(metadata: dict[str, str], taker_fee: Decimal = Decimal(0)) -> CurrencyPair:
    price_increment = Price.from_str(metadata["price_increment"])
    size_increment = Quantity.from_str(metadata["base_increment"])
    size_precision = size_increment.precision
    return CurrencyPair(
        instrument_id=instrument_id(metadata["product_id"]),
        raw_symbol=Symbol(metadata["product_id"]),
        base_currency=Currency.from_str(metadata["base_currency_id"]),
        quote_currency=Currency.from_str(metadata["quote_currency_id"]),
        price_precision=price_increment.precision,
        size_precision=size_precision,
        price_increment=price_increment,
        size_increment=size_increment,
        min_quantity=Quantity(float(metadata["base_min_size"]), size_precision),
        max_quantity=Quantity(float(metadata["base_max_size"]), size_precision),
        min_notional=Money(Decimal(metadata["quote_min_size"]), USD),
        maker_fee=taker_fee,
        taker_fee=taker_fee,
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


def open_catalog(directory: Path = DEFAULT_CATALOG_DIRECTORY) -> ParquetDataCatalog:
    directory = directory.resolve()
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


def write_day(catalog: ParquetDataCatalog, instrument: CurrencyPair, day: datetime.date) -> None:
    start = day_start_nanoseconds(day)
    end = start + DAY_NANOSECONDS - 1
    symbol = instrument.raw_symbol.value
    for table, data_class, convert in (
        ("quotes", QuoteTick, quote_ticks),
        ("trades", TradeTick, trade_ticks),
    ):
        if (start, end) in catalog.get_intervals(data_class, instrument.id.value):
            continue
        path = lake_path(table, symbol, day)
        if not path.exists():
            continue
        catalog.write_data(convert(pl.read_parquet(path), instrument), start=start, end=end)


def build_catalog(
    start_date: datetime.date,
    end_date: datetime.date,
    symbols: list[str],
    directory: Path = DEFAULT_CATALOG_DIRECTORY,
) -> ParquetDataCatalog:
    catalog = open_catalog(directory)
    for symbol in symbols:
        instrument = ensure_instrument(catalog, symbol)
        for day in days(start_date, end_date):
            write_day(catalog, instrument, day)
    return catalog
