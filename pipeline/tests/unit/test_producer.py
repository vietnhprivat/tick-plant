import logging

import pytest
from tickplant.models import Trade
from tickplant.producer.main import is_new_trade


def trade(trade_id: int) -> Trade:
    return Trade("coinbase", "BTC-USD", str(trade_id), "1", "1", "buy", 0, 0)


def test_is_new_trade_drops_replays_and_warns_on_gaps(caplog: pytest.LogCaptureFixture) -> None:
    last_trade_ids: dict[str, int] = {}

    assert is_new_trade(trade(10), last_trade_ids)
    assert is_new_trade(trade(11), last_trade_ids)
    assert not is_new_trade(trade(11), last_trade_ids)
    assert not is_new_trade(trade(9), last_trade_ids)
    assert caplog.records == []

    with caplog.at_level(logging.WARNING):
        assert is_new_trade(trade(15), last_trade_ids)
    assert caplog.messages == ["BTC-USD missed 3 trades after 11"]
