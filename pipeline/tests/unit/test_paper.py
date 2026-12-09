from collections import deque

import pytest
from tickplant.models import PaperFill, Signal, Trade
from tickplant.paper.main import Book, PaperTrader, restore_books

SECOND = 1_000_000_000
START = 1_796_774_400 * SECOND


def at(seconds: float) -> int:
    return START + int(seconds * SECOND)


def signal(window_seconds: int, predicted_return: float, name: str = "ridge_1m") -> Signal:
    window_start = at(window_seconds)
    return Signal(
        venue="coinbase",
        symbol="BTC-USD",
        signal=name,
        window_start=window_start,
        available_ts=window_start + 10 * SECOND,
        predicted_return=predicted_return,
        model_date="2026-12-08",
        emitted_ts=window_start + 15 * SECOND,
    )


def trade(seconds: float, price: float, trade_id: str = "1") -> Trade:
    return Trade("coinbase", "BTC-USD", trade_id, str(price), "0.1", "buy", at(seconds), 0)


def trader(books: dict[str, Book] | None = None) -> PaperTrader:
    return PaperTrader("ridge_1m", 0.0005, 5 * SECOND, books or {})


def test_signal_fills_at_first_buffered_trade_after_available_ts_plus_latency() -> None:
    paper = trader()
    assert paper.on_trade(trade(14.9, 100.0, "1")) == []
    assert paper.on_trade(trade(15, 50.0, "2")) == []
    assert paper.on_trade(trade(16, 200.0, "3")) == []

    fills = paper.on_signal(signal(0, 0.001))

    assert fills == [
        PaperFill(
            venue="coinbase",
            symbol="BTC-USD",
            strategy="threshold",
            signal="ridge_1m",
            fill_ts=at(15),
            trade_id="2",
            side="buy",
            quantity=0.02,
            price=50.0,
            notional=1.0,
            position_after=0.02,
            signal_window_start=at(0),
        )
    ]


def test_queued_signal_waits_for_a_trade_at_its_fill_time() -> None:
    paper = trader()
    assert paper.on_signal(signal(0, -0.001)) == []
    assert paper.on_trade(trade(14.9, 100.0)) == []

    fills = paper.on_trade(trade(17, 100.0))

    assert [(fill.side, fill.quantity, fill.position_after) for fill in fills] == [
        ("sell", 0.01, -0.01)
    ]
    assert paper.on_trade(trade(18, 100.0)) == []


def test_signals_read_ahead_of_trades_each_fill_in_order() -> None:
    paper = trader()
    paper.on_signal(signal(0, 0.001))
    paper.on_signal(signal(10, -0.001))
    paper.on_signal(signal(20, 0.001))

    fills = []
    for seconds in [15, 25, 35]:
        fills.extend(paper.on_trade(trade(seconds, 100.0, str(seconds))))

    sides = []
    for fill in fills:
        sides.append((fill.trade_id, fill.side, fill.quantity, fill.position_after))
    assert sides == [
        ("15", "buy", 0.01, 0.01),
        ("25", "sell", 0.02, -0.01),
        ("35", "buy", 0.02, 0.01),
    ]


def test_flip_closes_and_opens_in_one_fill() -> None:
    paper = trader({"BTC-USD": Book(position=0.01, last_window_start=at(0))})

    fills = paper.on_signal(signal(10, -0.002)) + paper.on_trade(trade(25, 200.0))

    assert len(fills) == 1
    assert fills[0].side == "sell"
    assert fills[0].quantity == pytest.approx(0.01 + 0.005)
    assert fills[0].notional == pytest.approx(3.0)
    assert fills[0].position_after == -0.005


def test_closing_to_flat_sells_the_whole_position() -> None:
    paper = trader({"BTC-USD": Book(position=0.01, last_window_start=at(0))})

    fills = paper.on_signal(signal(10, 0.0)) + paper.on_trade(trade(25, 120.0))

    assert [(fill.side, fill.quantity, fill.position_after) for fill in fills] == [
        ("sell", 0.01, 0.0)
    ]


def test_restored_book_ignores_replayed_signals_and_keeps_its_position() -> None:
    fills = [
        PaperFill(
            "coinbase",
            "BTC-USD",
            "threshold",
            "ridge_1m",
            at(15),
            "1",
            "buy",
            0.01,
            100.0,
            1.0,
            0.01,
            at(0),
        ),
        PaperFill(
            "coinbase",
            "BTC-USD",
            "threshold",
            "other",
            at(25),
            "2",
            "sell",
            0.02,
            100.0,
            2.0,
            -0.01,
            at(10),
        ),
    ]
    paper = trader(restore_books(fills, "ridge_1m"))

    assert paper.on_signal(signal(0, -0.001)) == []
    assert paper.on_signal(signal(10, 0.001)) == []
    assert paper.on_trade(trade(30, 100.0)) == []
    assert paper.books["BTC-USD"].position == 0.01


def test_first_signal_after_restart_fills_at_the_oldest_buffered_trade() -> None:
    paper = trader()
    paper.on_trade(trade(40, 100.0, "40"))
    paper.on_trade(trade(41, 100.0, "41"))

    fills = paper.on_signal(signal(0, 0.001))

    assert [fill.trade_id for fill in fills] == ["40"]


def test_ignores_other_signals_and_non_positive_prices() -> None:
    paper = trader()
    assert paper.on_signal(signal(0, 0.001, name="other")) == []
    assert "BTC-USD" not in paper.books

    paper.on_signal(signal(0, 0.001))
    assert paper.on_trade(trade(20, 0.0)) == []
    assert [fill.price for fill in paper.on_trade(trade(21, 100.0))] == [100.0]


def test_skips_signals_older_than_the_trade_buffer() -> None:
    paper = trader()
    paper.on_signal(signal(0, 0.001))
    assert paper.on_trade(trade(20 * 60, 100.0)) == []

    paper.on_trade(trade(40 * 60, 100.0))
    assert paper.on_signal(signal(60, 0.001)) == []
    assert paper.books["BTC-USD"].queue == deque()
