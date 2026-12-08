from pathlib import Path

from tickplant.models import Quote, Trade
from tickplant.venues.coinbase import parse, to_nanoseconds

FIXTURES = Path(__file__).parent.parent / "fixtures" / "coinbase"
RECEIVED_AT = 1796739411000000000


def test_parse_ticker_returns_quote() -> None:
    records = parse((FIXTURES / "ticker.json").read_text(), RECEIVED_AT)

    assert records == [
        Quote(
            venue="coinbase",
            symbol="BTC-USD",
            bid="47577.56",
            ask="47579.22",
            bid_size="0.00021168",
            ask_size="0.021",
            exchange_ts=1796739410890242940,
            recv_ts=RECEIVED_AT,
        )
    ]


def test_parse_market_trades_returns_one_trade_per_entry_oldest_first() -> None:
    records = parse((FIXTURES / "market_trades.json").read_text(), RECEIVED_AT)

    assert records == [
        Trade(
            venue="coinbase",
            symbol="BTC-USD",
            trade_id="1175949443",
            price="47588.66",
            size="0.00021168",
            taker_side="buy",
            exchange_ts=1796739412830640000,
            recv_ts=RECEIVED_AT,
        ),
        Trade(
            venue="coinbase",
            symbol="BTC-USD",
            trade_id="1175949444",
            price="47588.66",
            size="0.00186909",
            taker_side="buy",
            exchange_ts=1796739412830640000,
            recv_ts=RECEIVED_AT,
        ),
    ]


def test_parse_heartbeat_returns_nothing() -> None:
    assert parse('{"channel": "heartbeats", "events": []}', RECEIVED_AT) == []


def test_to_nanoseconds_keeps_full_precision() -> None:
    assert to_nanoseconds("2026-12-08T14:16:50.89024294Z") == 1796739410890242940
    assert to_nanoseconds("2026-12-08T14:16:50Z") == 1796739410000000000
