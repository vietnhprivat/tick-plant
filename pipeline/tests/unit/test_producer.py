import asyncio
import logging
import signal
from collections.abc import AsyncIterator
from pathlib import Path

import pytest
import tickplant.producer.main as producer_main
from tickplant.models import Trade
from tickplant.producer.main import is_new_trade
from tickplant.venues import coinbase

FIXTURES = Path(__file__).parent.parent / "fixtures" / "coinbase"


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


class FakeProducer:
    def __init__(self, config: dict) -> None:
        self.queued: list[str] = []
        self.delivered: list[str] = []

    def produce(self, topic: str, **kwargs: object) -> None:
        self.queued.append(topic)

    def poll(self, timeout: float) -> int:
        return 0

    def flush(self, timeout: float) -> int:
        self.delivered.extend(self.queued)
        self.queued.clear()
        return 0


def test_sigterm_stops_between_websocket_messages_and_flushes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    producers: list[FakeProducer] = []

    def make_producer(config: dict) -> FakeProducer:
        producers.append(FakeProducer(config))
        return producers[-1]

    async def stream(symbols: list[str], url: str) -> AsyncIterator[tuple[str, int]]:
        assert signal.getsignal(signal.SIGTERM) is not signal.SIG_DFL
        signal.raise_signal(signal.SIGTERM)
        yield (FIXTURES / "market_trades.json").read_text(), 0
        await asyncio.sleep(60)
        yield (FIXTURES / "ticker.json").read_text(), 0

    monkeypatch.setattr(producer_main, "Producer", make_producer)
    monkeypatch.setattr(producer_main, "last_trade_ids_in_kafka", lambda servers, topic: {})
    monkeypatch.setattr(coinbase, "stream", stream)

    with pytest.raises(asyncio.CancelledError):
        asyncio.run(producer_main.run())

    assert producers[0].queued == []
    assert producers[0].delivered == ["md.trades", "md.trades"]
