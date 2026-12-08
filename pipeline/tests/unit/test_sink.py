import json

import pytest
from tickplant.models import Trade
from tickplant.sinks.clickhouse import to_row

TRADE = {
    "venue": "coinbase",
    "symbol": "BTC-USD",
    "trade_id": "1",
    "price": "47588.66",
    "size": "0.1",
    "taker_side": "buy",
    "exchange_ts": 10,
    "recv_ts": 20,
}


def test_to_row_ignores_extra_fields_and_rejects_missing_ones() -> None:
    with_extra_field = {**TRADE, "new_field": "x"}
    assert to_row(Trade, json.dumps(with_extra_field).encode()) == tuple(TRADE.values())

    without_price = dict(TRADE)
    del without_price["price"]
    with pytest.raises(KeyError):
        to_row(Trade, json.dumps(without_price).encode())
