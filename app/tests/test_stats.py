import datetime
import math

import polars as pl
import pytest
from tickplant_app.stats import (
    decile_returns,
    information_coefficient,
    mean_confidence_interval,
    sharpe_ratio,
    sign_hit_rate,
    threshold_trade_returns,
    trade_summary,
    with_realized_returns,
)

START = datetime.datetime(2026, 12, 8, 12, tzinfo=datetime.UTC)


def windows(count: int) -> list[datetime.datetime]:
    result = []
    for index in range(count):
        result.append(START + datetime.timedelta(seconds=10 * index))
    return result


def test_confidence_interval_is_mean_plus_minus_1_96_standard_errors() -> None:
    mean, deviation, low, high = mean_confidence_interval(pl.Series([1.0, 2.0, 3.0, 4.0]))

    margin = 1.96 * math.sqrt(5 / 3) / 2
    assert mean == 2.5
    assert deviation == pytest.approx(math.sqrt(5 / 3))
    assert low == pytest.approx(2.5 - margin)
    assert high == pytest.approx(2.5 + margin)


def test_confidence_interval_needs_the_minimum_count() -> None:
    mean, _, low, high = mean_confidence_interval(pl.Series([1.0, 2.0, 3.0]), minimum=4)

    assert mean == 2.0
    assert math.isnan(low)
    assert math.isnan(high)


def test_sharpe_scales_mean_over_sample_deviation_by_root_periods() -> None:
    values = pl.Series([0.01, 0.03])

    assert sharpe_ratio(values) == pytest.approx(0.02 / math.sqrt(0.0002))
    assert sharpe_ratio(values, 365) == pytest.approx(0.02 / math.sqrt(0.0002) * math.sqrt(365))
    assert math.isnan(sharpe_ratio(pl.Series([0.01, 0.01])))


def test_information_coefficient_is_rank_correlation() -> None:
    predicted = pl.Series([1.0, 2.0, 3.0, 4.0])

    assert information_coefficient(predicted, pl.Series([10.0, 20.0, 30.0, 1000.0])) == 1.0
    assert information_coefficient(predicted, pl.Series([4.0, 3.0, 2.0, 1.0])) == -1.0
    assert math.isnan(information_coefficient(pl.Series([1.0]), pl.Series([1.0])))


def test_sign_hit_rate_ignores_zeros() -> None:
    predicted = pl.Series([0.1, -0.1, 0.1, 0.0, 0.1])
    realized = pl.Series([0.2, 0.3, -0.1, 0.5, 0.0])

    assert sign_hit_rate(predicted, realized) == pytest.approx(1 / 3)


def test_trade_summary_counts_wins_over_decided_trades_and_needs_30_for_a_ci() -> None:
    summary = trade_summary(pl.Series([0.02, -0.01, 0.0, 0.03]))

    assert summary["trades"] == 4
    assert summary["mean"] == pytest.approx(0.01)
    assert summary["hit_rate"] == pytest.approx(2 / 3)
    assert math.isnan(summary["ci_low"])
    assert not math.isnan(trade_summary(pl.Series([0.01, 0.02] * 15))["ci_low"])


def test_realized_return_is_the_training_label_from_the_signal_delay_on() -> None:
    times = windows(9)
    mids = pl.DataFrame({"window_start": times, "mid": [1.0, 100.0, 0, 0, 0, 0, 0, 101.0, 0]})
    mids = mids.filter(pl.col("mid") > 0)
    predictions = pl.DataFrame({"window_start": times[:2], "predicted_return": [0.1, 0.2]})

    joined = with_realized_returns(predictions, mids)

    assert joined["window_start"].to_list() == [times[0]]
    assert joined["realized_return"].to_list() == pytest.approx([0.01])


def test_threshold_trades_take_the_predicted_side_and_never_overlap() -> None:
    times = windows(9)
    frame = pl.DataFrame(
        {
            "window_start": times,
            "predicted_return": [0.002, -0.002, 0.0001, 0.002, 0.002, 0.002, -0.002, 0.0, 0.002],
            "realized_return": [0.01, 0.02, 0.05, 0.03, 0.04, 0.05, 0.06, 0.07, 0.08],
        }
    )

    returns = threshold_trade_returns(frame, 0.001)

    assert returns.to_list() == pytest.approx([0.01, -0.06])


def test_deciles_split_rows_by_predicted_rank() -> None:
    predicted = []
    for index in range(20):
        predicted.append(float(index))
    frame = pl.DataFrame({"predicted_return": predicted, "realized_return": predicted})

    deciles = decile_returns(frame)

    assert deciles["decile"].to_list() == list(range(1, 11))
    assert deciles["rows"].to_list() == [2] * 10
    assert deciles["realized_return"][0] == pytest.approx(0.5)
