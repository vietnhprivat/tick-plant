import json

import pytest
from tickplant.models import Feature, Trade
from tickplant.sinks.clickhouse import TABLES, to_row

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


def test_to_row_maps_flink_feature_message() -> None:
    message = (
        b'{"venue":"coinbase","symbol":"ETH-USD","window_start":1796779040000000000,'
        b'"mid":1428.96,"return_10s":-1.119570085086341E-4,"return_1m":3.640334910812726E-4,'
        b'"return_5m":8.895488516413863E-4,"volatility_1m":1.4273022393063547E-4,'
        b'"spread_bps":0.5693591751424828,"size_imbalance":0.07136732479677012,'
        b'"quote_count":44,"trade_count":14,"volume":5.68133644,'
        b'"trade_imbalance":-0.9915842512576142,"vwap_distance":1.0362221068982436E-5}'
    )

    row = to_row(Feature, message)

    assert TABLES[Feature] == "features_10s"
    assert row[:4] == ("coinbase", "ETH-USD", 1796779040000000000, 1428.96)
    assert row[10:12] == (44, 14)
    assert row[-1] == 1.0362221068982436e-5


def test_to_row_keeps_null_feature_history() -> None:
    message = (
        b'{"venue":"coinbase","symbol":"BTC-USD","window_start":1796748260000000000,'
        b'"mid":46383.525,"return_10s":null,"return_1m":null,"return_5m":null,'
        b'"volatility_1m":null,"spread_bps":0.0021556860020852144,'
        b'"size_imbalance":0.10623525987337647,"quote_count":47,"trade_count":0,'
        b'"volume":0.0,"trade_imbalance":0.0,"vwap_distance":0.0}'
    )

    row = to_row(Feature, message)

    assert row[4:8] == (None, None, None, None)
    assert row[8] == 0.0021556860020852144
