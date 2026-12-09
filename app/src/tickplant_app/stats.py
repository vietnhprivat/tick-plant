import datetime
import math

import polars as pl

Z_95 = 1.96
HORIZON = "-60s"
HOLD = datetime.timedelta(seconds=60)
DECILES = 10
MINIMUM_TRADES_FOR_CI = 30


def mean_confidence_interval(
    values: pl.Series, minimum: int = 2
) -> tuple[float, float, float, float]:
    """Mean, sample standard deviation and the normal-approximation 95% CI of the mean.

    The CI is NaN with fewer than minimum values.
    """
    array = values.to_numpy()
    count = len(array)
    mean = float(array.mean()) if count else math.nan
    deviation = float(array.std(ddof=1)) if count > 1 else math.nan
    if count < max(minimum, 2):
        return mean, deviation, math.nan, math.nan
    margin = Z_95 * deviation / math.sqrt(count)
    return mean, deviation, mean - margin, mean + margin


def sharpe_ratio(values: pl.Series, periods_per_year: float = 1.0) -> float:
    """Mean over standard deviation, scaled by the square root of periods_per_year."""
    if values.len() < 2:
        return math.nan
    array = values.to_numpy()
    deviation = float(array.std(ddof=1))
    if deviation == 0:
        return math.nan
    return float(array.mean()) / deviation * math.sqrt(periods_per_year)


def information_coefficient(predicted: pl.Series, realized: pl.Series) -> float:
    """Spearman rank correlation of predicted and realized returns."""
    if predicted.len() < 2:
        return math.nan
    frame = pl.DataFrame({"predicted": predicted, "realized": realized})
    correlation = frame.select(pl.corr("predicted", "realized", method="spearman")).item()
    if correlation is None:
        return math.nan
    return float(correlation)


def sign_hit_rate(predicted: pl.Series, realized: pl.Series) -> float:
    """Share of rows where the predicted sign matches the realized sign, zeros left out."""
    frame = pl.DataFrame({"predicted": predicted, "realized": realized})
    frame = frame.filter(pl.col("predicted") != 0, pl.col("realized") != 0)
    if frame.is_empty():
        return math.nan
    matches = frame.select((pl.col("predicted").sign() == pl.col("realized").sign()).mean())
    return float(matches.item())


def trade_summary(returns: pl.Series) -> dict[str, float | int]:
    """Trade count, mean, std, 95% CI of the mean (from 30 trades, as in the backtest), hit
    rate over winning and losing trades, and the per-trade Sharpe."""
    array = returns.to_numpy()
    wins = int((array > 0).sum())
    losses = int((array < 0).sum())
    mean, deviation, ci_low, ci_high = mean_confidence_interval(returns, MINIMUM_TRADES_FOR_CI)
    return {
        "trades": len(array),
        "mean": mean,
        "std": deviation,
        "ci_low": ci_low,
        "ci_high": ci_high,
        "hit_rate": wins / (wins + losses) if wins + losses else math.nan,
        "sharpe": sharpe_ratio(returns),
    }


def with_realized_returns(predictions: pl.DataFrame, mids: pl.DataFrame) -> pl.DataFrame:
    """Join predictions with the realized mid return over the next 60 s, the training label.

    The label is mid(window_start + 60 s) / mid(window_start) - 1, found by an exact join on
    window_start + 60 s, so predictions whose future window is missing are dropped.
    """
    current = mids.filter(pl.col("mid") > 0).select("window_start", "mid")
    future = current.select(
        window_start=pl.col("window_start").dt.offset_by(HORIZON), future_mid="mid"
    )
    labels = current.join(future, on="window_start").select(
        "window_start", realized_return=pl.col("future_mid") / pl.col("mid") - 1
    )
    return predictions.join(labels, on="window_start").sort("window_start")


def threshold_trade_returns(frame: pl.DataFrame, threshold: float) -> pl.Series:
    """Returns of non-overlapping 60 s trades in the predicted direction for one symbol.

    A signal beyond the threshold opens a trade only once the previous one has closed, at
    window_start >= the previous entry + 60 s, so the returns are independent windows.
    """
    signals = frame.filter(pl.col("predicted_return").abs() > threshold).sort("window_start")
    rows = signals.select("window_start", "predicted_return", "realized_return").iter_rows()
    returns = []
    next_entry: datetime.datetime | None = None
    for window_start, predicted_return, realized_return in rows:
        if next_entry is not None and window_start < next_entry:
            continue
        returns.append(realized_return if predicted_return > 0 else -realized_return)
        next_entry = window_start + HOLD
    return pl.Series("trade_return", returns, dtype=pl.Float64)


def decile_returns(frame: pl.DataFrame) -> pl.DataFrame:
    """Mean predicted and realized return per decile of the predicted return."""
    ranks = pl.col("predicted_return").rank("ordinal") - 1
    deciles = frame.with_columns(decile=(ranks * DECILES // pl.len() + 1).cast(pl.Int32))
    return (
        deciles.group_by("decile")
        .agg(
            pl.col("predicted_return").mean(),
            pl.col("realized_return").mean(),
            rows=pl.len(),
        )
        .sort("decile")
    )
