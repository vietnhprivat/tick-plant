import datetime
from decimal import Decimal

import polars as pl
from nautilus_trader.model.enums import AggressorSide
from tickplant_quant.catalog import currency_pair, quote_ticks, trade_ticks

METADATA = {
    "product_id": "BTC-USD",
    "base_currency_id": "BTC",
    "quote_currency_id": "USD",
    "price_increment": "0.01",
    "base_increment": "0.00000001",
    "base_min_size": "0.00000001",
    "base_max_size": "3400",
    "quote_min_size": "1",
}
EXCHANGE_TS = datetime.datetime(2026, 12, 8, 17, 0, 0, tzinfo=datetime.UTC)
RECV_TS = EXCHANGE_TS + datetime.timedelta(milliseconds=40)
EXCHANGE_NANOSECONDS = 1796749200000000000
RECV_NANOSECONDS = EXCHANGE_NANOSECONDS + 40_000_000


def lake_frame(rows: dict) -> pl.DataFrame:
    frame = pl.DataFrame(rows)
    return frame.with_columns(
        pl.col("exchange_ts", "recv_ts").cast(pl.Datetime("ns", "UTC")),
    )


def test_currency_pair_uses_coinbase_increments_and_fee() -> None:
    instrument = currency_pair(METADATA, Decimal("0.006"))
    assert instrument.id.value == "BTC-USD.COINBASE"
    assert instrument.price_precision == 2
    assert instrument.size_precision == 8
    assert instrument.min_notional.as_decimal() == Decimal(1)
    assert instrument.taker_fee == Decimal("0.006")


def test_quote_row_becomes_quote_tick_with_recv_ts_as_ts_init() -> None:
    quotes = lake_frame(
        {
            "bid": [Decimal("46389.36")],
            "ask": [Decimal("46389.37")],
            "bid_size": [Decimal("0.00767336")],
            "ask_size": [Decimal("0.03793241")],
            "exchange_ts": [EXCHANGE_TS],
            "recv_ts": [RECV_TS],
        }
    )
    [tick] = quote_ticks(quotes, currency_pair(METADATA))
    assert tick.instrument_id.value == "BTC-USD.COINBASE"
    assert str(tick.bid_price) == "46389.36"
    assert str(tick.ask_price) == "46389.37"
    assert str(tick.bid_size) == "0.00767336"
    assert str(tick.ask_size) == "0.03793241"
    assert tick.ts_event == EXCHANGE_NANOSECONDS
    assert tick.ts_init == RECV_NANOSECONDS


def test_trade_rows_map_taker_side_to_aggressor_and_sort_by_recv_ts() -> None:
    trades = lake_frame(
        {
            "trade_id": ["2", "1"],
            "price": [Decimal("46387.62"), Decimal("46387.61")],
            "size": [Decimal("0.00021663"), Decimal("0.5")],
            "taker_side": ["sell", "buy"],
            "exchange_ts": [EXCHANGE_TS, EXCHANGE_TS],
            "recv_ts": [RECV_TS, EXCHANGE_TS],
        }
    )
    first, second = trade_ticks(trades, currency_pair(METADATA))
    assert first.trade_id.value == "1"
    assert first.aggressor_side == AggressorSide.BUYER
    assert first.ts_init == EXCHANGE_NANOSECONDS
    assert second.trade_id.value == "2"
    assert second.aggressor_side == AggressorSide.SELLER
    assert str(second.price) == "46387.62"
    assert str(second.size) == "0.00021663"
    assert second.ts_event == EXCHANGE_NANOSECONDS
    assert second.ts_init == RECV_NANOSECONDS
