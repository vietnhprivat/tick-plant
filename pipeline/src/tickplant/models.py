import json
from dataclasses import dataclass, fields


@dataclass(frozen=True, slots=True)
class Quote:
    venue: str
    symbol: str
    bid: str
    ask: str
    bid_size: str
    ask_size: str
    exchange_ts: int
    recv_ts: int


@dataclass(frozen=True, slots=True)
class Trade:
    venue: str
    symbol: str
    trade_id: str
    price: str
    size: str
    taker_side: str
    exchange_ts: int
    recv_ts: int


@dataclass(frozen=True, slots=True)
class Bar:
    venue: str
    symbol: str
    window_start: int
    open: str
    high: str
    low: str
    close: str
    volume: str
    buy_volume: str
    sell_volume: str
    vwap: str
    trade_count: int


@dataclass(frozen=True, slots=True)
class Spread:
    venue: str
    symbol: str
    window_start: int
    mean_spread: str
    min_spread: str
    max_spread: str
    mean_spread_bps: float
    last_bid: str
    last_ask: str
    quote_count: int


@dataclass(frozen=True, slots=True)
class Feature:
    venue: str
    symbol: str
    window_start: int
    mid: float
    return_10s: float | None
    return_1m: float | None
    return_5m: float | None
    volatility_1m: float | None
    spread_bps: float
    size_imbalance: float
    quote_count: int
    trade_count: int
    volume: float
    trade_imbalance: float
    vwap_distance: float


@dataclass(frozen=True, slots=True)
class Signal:
    venue: str
    symbol: str
    signal: str
    window_start: int
    available_ts: int
    predicted_return: float
    model_date: str
    emitted_ts: int


@dataclass(frozen=True, slots=True)
class PaperFill:
    venue: str
    symbol: str
    strategy: str
    signal: str
    fill_ts: int
    trade_id: str
    side: str
    quantity: float
    price: float
    notional: float
    position_after: float
    signal_window_start: int


Record = Quote | Trade | Bar | Spread | Feature | Signal | PaperFill


def from_json[T: Record](model: type[T], value: bytes) -> T:
    data = json.loads(value)
    return model(**{field.name: data[field.name] for field in fields(model)})
