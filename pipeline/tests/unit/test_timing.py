import math

import pytest
from tickplant.timing import fill_after, is_late, target_direction, tradable_returns

SECOND = 1_000_000_000


@pytest.mark.parametrize(
    ("predicted_return", "direction"),
    [(0.0011, 1), (0.001, 0), (0.0, 0), (-0.001, 0), (-0.0011, -1)],
)
def test_target_direction_goes_long_or_short_beyond_threshold(
    predicted_return: float, direction: int
) -> None:
    assert target_direction(predicted_return, 0.001) == direction


def test_fill_waits_for_the_signal_delay_and_for_the_emission() -> None:
    assert fill_after(0, 16 * SECOND) == 20 * SECOND
    assert fill_after(0, 23 * SECOND) == 23 * SECOND


def test_late_is_emitted_more_than_30_seconds_after_the_window_ends() -> None:
    assert not is_late(0, 40 * SECOND)
    assert is_late(0, 40 * SECOND + 1)


def test_tradable_return_runs_from_the_row_10_seconds_on_to_the_row_70_seconds_on() -> None:
    window_starts = []
    for offset in [0, 10, 20, 30, 70, 80, 90]:
        window_starts.append(offset * SECOND)
    mids = [1.0, 100.0, 200.0, 200.0, 110.0, 0.0, 50.0]

    labels = tradable_returns(window_starts, mids)

    assert labels[0] == pytest.approx(0.1)
    assert math.isnan(labels[1])
    assert labels[2] == pytest.approx(-0.75)
    for label in labels[3:]:
        assert math.isnan(label)
