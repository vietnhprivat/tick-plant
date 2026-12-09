import datetime

import polars as pl
import pytest
from tickplant_app.pnl import apply_fill, equity_curve, position_ledger, with_total

START = datetime.datetime(2026, 12, 9, 12, tzinfo=datetime.UTC)


def at(seconds: int) -> datetime.datetime:
    return START + datetime.timedelta(seconds=seconds)


def test_adding_blends_the_average_price() -> None:
    assert apply_fill(1.0, 100.0, 1.0, 110.0) == (2.0, 105.0, 0.0)


def test_reducing_realizes_against_the_average_price() -> None:
    assert apply_fill(2.0, 105.0, -1.0, 115.0) == (1.0, 105.0, 10.0)
    assert apply_fill(-1.0, 100.0, 1.0, 90.0) == (0.0, 0.0, 10.0)


def test_flipping_opens_the_rest_at_the_fill_price() -> None:
    assert apply_fill(1.0, 100.0, -3.0, 90.0) == (-2.0, 90.0, -10.0)


def fills() -> pl.DataFrame:
    return pl.DataFrame(
        {
            "fill_ts": [at(0), at(20), at(30)],
            "symbol": ["BTC-USD", "BTC-USD", "ETH-USD"],
            "side": ["buy", "sell", "sell"],
            "quantity": [0.01, 0.02, 1.0],
            "price": [100.0, 110.0, 50.0],
            "notional": [1.0, 2.2, 50.0],
        }
    )


def test_ledger_tracks_position_realized_pnl_and_fees_per_symbol() -> None:
    ledger = position_ledger(fills(), 0.006)

    assert ledger["position"].to_list() == pytest.approx([0.01, -0.01, -1.0])
    assert ledger["average_price"].to_list() == pytest.approx([100.0, 110.0, 50.0])
    assert ledger["realized_pnl"].to_list() == pytest.approx([0.0, 0.1, 0.0])
    assert ledger["fees"].to_list() == pytest.approx([0.006, 0.0192, 0.3])


def test_equity_curve_marks_open_positions_to_the_mid_from_the_first_fill() -> None:
    ledger = position_ledger(fills(), 0.0)
    marks = pl.DataFrame(
        {
            "ts": [at(-10), at(10), at(40), at(40)],
            "symbol": ["BTC-USD", "BTC-USD", "BTC-USD", "ETH-USD"],
            "mid": [90.0, 105.0, 100.0, 48.0],
        }
    )

    curve = equity_curve(ledger, marks)

    assert curve["ts"].to_list() == [at(10), at(40), at(40)]
    assert curve["pnl"].to_list() == pytest.approx([0.05, 0.2, 2.0])


def test_total_carries_each_series_forward() -> None:
    curve = pl.DataFrame(
        {"ts": [at(0), at(10), at(20)], "symbol": ["A", "B", "A"], "pnl": [1.0, 2.0, 3.0]}
    )

    total = with_total(curve, "symbol", "pnl").filter(pl.col("symbol") == "Total")

    assert total["pnl"].to_list() == [1.0, 3.0, 5.0]
