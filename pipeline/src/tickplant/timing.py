"""Timing and decision rules shared by the signal service, the paper trader, the backtest,
model training and the app, so that live trading and research make the same choices."""

import math
from collections.abc import Sequence
from datetime import timedelta
from decimal import Decimal

SECOND_NS = 1_000_000_000
WINDOW_NS = 10 * SECOND_NS
"""A features_10s row covers [window_start, window_start + 10 s); its mid is as of the end."""

SIGNAL_DELAY = timedelta(seconds=20)
"""A row's signal counts as tradable from window_start + SIGNAL_DELAY.

Flink emits a window 5 s after it ends (the watermark), and the signal service then predicts
it. Measured emitted_ts - window_start was 15.4 s at the minimum, 15.9 s at the median,
19.3 to 19.6 s at p99 and 20.7 s at the maximum. 20 s covers the p99, so the backtest, the
training label and the paper trader all start where nearly every live signal already exists;
the paper trader also waits for emitted_ts, which covers the rest."""
SIGNAL_DELAY_NS = int(SIGNAL_DELAY.total_seconds()) * SECOND_NS

LATE_AFTER_NS = 30 * SECOND_NS
"""A signal emitted more than this after window_start + 10 s was replayed after an outage; the
paper trader skips it rather than act on a 60 s forecast whose horizon has mostly passed."""

HORIZON_NS = 60 * SECOND_NS
LABEL_START_OFFSET_NS = SIGNAL_DELAY_NS - WINDOW_NS
"""The row whose mid is as of window_start + SIGNAL_DELAY starts this far after the row."""
LABEL_END_OFFSET_NS = LABEL_START_OFFSET_NS + HORIZON_NS

MODEL_AVAILABLE_AFTER = timedelta(hours=1)
"""Model D - 1 is in effect from D 01:00 UTC, model D - 2 before that.

lake_daily starts at 00:10 UTC and ridge_model trains on the finished day after it; the
slowest run so far finished at 00:47. Fixing the switch at 01:00 lets a replay or backtest
choose the same model the live service had."""

DEFAULT_THRESHOLD = 0.0002
COINBASE_TAKER_FEE = Decimal("0.006")


def fill_after(window_start: int, emitted_ts: int) -> int:
    """Earliest exchange time a signal may fill at: once it is tradable and it exists."""
    return max(window_start + SIGNAL_DELAY_NS, emitted_ts)


def is_late(window_start: int, emitted_ts: int) -> bool:
    return emitted_ts - (window_start + WINDOW_NS) > LATE_AFTER_NS


def target_direction(predicted_return: float, threshold: float) -> int:
    if predicted_return > threshold:
        return 1
    if predicted_return < -threshold:
        return -1
    return 0


def tradable_returns(window_starts: Sequence[int], mids: Sequence[float | None]) -> list[float]:
    """The training label of each row: the mid return over the 60 s after the signal is
    tradable.

    With 10 s rows and a 20 s SIGNAL_DELAY that is mid(row window_start + 70 s) /
    mid(row window_start + 10 s) - 1, both rows found by an exact window_start match. A row is
    NaN when either row is missing or has no positive mid.
    """
    mid_at: dict[int, float] = {}
    for window_start, mid in zip(window_starts, mids, strict=True):
        if mid is None or not mid > 0:
            continue
        mid_at[window_start] = mid
    labels = []
    for window_start in window_starts:
        start = mid_at.get(window_start + LABEL_START_OFFSET_NS)
        end = mid_at.get(window_start + LABEL_END_OFFSET_NS)
        if start is None or end is None:
            labels.append(math.nan)
            continue
        labels.append(end / start - 1)
    return labels
