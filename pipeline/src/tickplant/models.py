from dataclasses import dataclass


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


Record = Quote | Trade | Bar | Spread | Feature
