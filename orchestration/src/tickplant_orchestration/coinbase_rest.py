import time
from collections.abc import Callable
from typing import Any

import httpx
from tickplant.venues.coinbase import TAKER_SIDE, VENUE, to_nanoseconds

TRADES_URL = "https://api.exchange.coinbase.com/products/{symbol}/trades"
PRODUCT_URL = "https://api.coinbase.com/api/v3/brokerage/market/products/{symbol}"
TRADE_COLUMNS = [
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
REQUEST_INTERVAL_SECONDS = 0.2
ATTEMPTS = 6


class CoinbaseRest:
    def __init__(self) -> None:
        self.http = httpx.Client(timeout=10)
        self.last_request = 0.0

    def get(self, url: str, params: dict[str, Any] | None = None) -> Any:
        for attempt in range(ATTEMPTS):
            time.sleep(max(0.0, self.last_request + REQUEST_INTERVAL_SECONDS - time.monotonic()))
            self.last_request = time.monotonic()
            try:
                response = self.http.get(url, params=params)
            except httpx.TransportError:
                time.sleep(2**attempt)
                continue
            if response.status_code == 429 or response.status_code >= 500:
                time.sleep(2**attempt)
                continue
            response.raise_for_status()
            return response.json()
        raise RuntimeError(f"GET {url} failed after {ATTEMPTS} attempts")

    def trades_page(self, symbol: str, cursor: int) -> list[dict[str, Any]]:
        return self.get(TRADES_URL.format(symbol=symbol), {"after": cursor, "limit": 1000})

    def product(self, symbol: str) -> dict[str, Any]:
        return self.get(PRODUCT_URL.format(symbol=symbol))


def missing_trades(
    fetch_page: Callable[[int], list[dict[str, Any]]],
    previous_trade_id: int,
    next_trade_id: int,
) -> list[dict[str, Any]]:
    trades = []
    cursor = next_trade_id
    while True:
        page = fetch_page(cursor)
        if not page:
            return trades
        for trade in page:
            if previous_trade_id < trade["trade_id"] < next_trade_id:
                trades.append(trade)
        smallest = min(trade["trade_id"] for trade in page)
        if smallest <= previous_trade_id + 1 or smallest >= cursor:
            return trades
        cursor = smallest


def to_row(symbol: str, trade: dict[str, Any]) -> tuple:
    exchange_ts = to_nanoseconds(trade["time"])
    return (
        VENUE,
        symbol,
        str(trade["trade_id"]),
        trade["price"],
        trade["size"],
        TAKER_SIDE[trade["side"].upper()],
        exchange_ts,
        exchange_ts,
        "rest",
    )
