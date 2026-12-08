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
