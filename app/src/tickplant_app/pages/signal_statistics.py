import datetime

import polars as pl
import streamlit as st
from tickplant.timing import DEFAULT_THRESHOLD, SIGNAL_DELAY

from tickplant_app import charts, data
from tickplant_app.display import BASIS_POINT, bps, interval, model_label, number
from tickplant_app.stats import (
    decile_returns,
    information_coefficient,
    sign_hit_rate,
    threshold_trade_returns,
    trade_summary,
    with_realized_returns,
)

LIVE = "Live (ClickHouse signals_10s)"
REPLAY = "Replay (lake features and models)"


def predictions_and_mids(
    source: str,
    symbol: str,
    dates: tuple[datetime.date, datetime.date],
    model_date: datetime.date | None,
) -> tuple[pl.DataFrame | None, pl.DataFrame]:
    if source == LIVE:
        predictions = data.live_signals(symbol, dates[0], dates[1])
        return predictions, data.clickhouse_mids(symbol, dates[0], dates[1])
    version = data.models_version(symbol)
    predictions = data.lake_predictions(symbol, dates[0], dates[1], model_date, version)
    return predictions, data.lake_mids(symbol, dates[0], dates[1])


def show_signal_quality(frame: pl.DataFrame) -> None:
    st.caption(
        f"Realized return: the mid return over the 60 s from window_start + "
        f"{SIGNAL_DELAY.seconds} s, when the signal is tradable, the training label."
    )
    predicted = frame["predicted_return"]
    realized = frame["realized_return"]
    headline = st.columns(3)
    headline[0].metric("IC (Spearman)", number(information_coefficient(predicted, realized), ".4f"))
    headline[1].metric("Sign hit rate", number(sign_hit_rate(predicted, realized), ".1%"))
    headline[2].metric("Signals", f"{frame.height:,d}")


def show_threshold_trades(frame: pl.DataFrame, threshold_bps: float) -> None:
    st.subheader("Threshold trades")
    summary = trade_summary(threshold_trade_returns(frame, threshold_bps * BASIS_POINT))
    trades = st.columns(6)
    trades[0].metric("Trades", number(summary["trades"], ",.0f"))
    trades[1].metric("Mean", bps(summary["mean"]))
    trades[2].metric("Std", bps(summary["std"]))
    trades[3].metric("95% CI (bps)", interval(summary["ci_low"], summary["ci_high"]))
    trades[4].metric("Hit rate", number(summary["hit_rate"], ".1%"))
    trades[5].metric("Sharpe per trade", number(summary["sharpe"], ".3f"))
    st.caption(
        "A signal beyond the threshold opens a 60 s trade in the predicted direction, no fees, "
        "only once the previous trade has closed, so trades do not overlap. The CI needs 30 "
        "trades; the Sharpe is per trade, not annualised."
    )


def show_charts(frame: pl.DataFrame) -> None:
    in_bps = frame.select(
        predicted_bps=pl.col("predicted_return") / BASIS_POINT,
        realized_bps=pl.col("realized_return") / BASIS_POINT,
    )
    deciles = decile_returns(frame).with_columns(
        realized_bps=pl.col("realized_return") / BASIS_POINT
    )
    columns = st.columns(2)
    with columns[0]:
        st.subheader("Predicted vs realized")
        charts.scatter_chart(
            in_bps, "predicted_bps", "realized_bps", "Predicted (bps)", "Realized 60 s (bps)"
        )
    with columns[1]:
        st.subheader("Realized return by predicted decile")
        charts.signed_bar_chart(
            deciles, "decile", "realized_bps", "Realized 60 s (bps)", horizontal=False
        )


def render() -> None:
    st.title("Signal statistics")
    source = st.radio("Signals", [LIVE, REPLAY], horizontal=True)
    lake_days = data.lake_days("features_10s")
    today = datetime.datetime.now(datetime.UTC).date()
    latest = today if source == LIVE or not lake_days else lake_days[-1]
    controls = st.columns(4)
    symbol = controls[0].selectbox(
        "Symbol", data.model_symbols() or data.lake_symbols("features_10s")
    )
    period = controls[1].date_input("Dates (UTC)", value=(latest, latest), max_value=today)
    threshold_bps = controls[2].number_input(
        "Threshold (bps)", 0.0, 100.0, DEFAULT_THRESHOLD / BASIS_POINT, 0.5
    )
    model_date = controls[3].selectbox(
        "Replay model",
        [None, *data.model_dates([symbol] if symbol else [])],
        format_func=model_label,
        disabled=source == LIVE,
    )
    if not symbol or len(period) != 2:
        st.info("Pick a symbol and a start and end date.")
        return
    dates = (period[0], period[1])
    if source == REPLAY and model_date is None:
        for message in data.missing_models([symbol], dates[0], dates[1]):
            st.warning(message)

    predictions, mids = predictions_and_mids(source, symbol, dates, model_date)
    if predictions is None:
        st.info(
            "ClickHouse has no signals_10s table yet: apply migration 009 and start the "
            "signals service, or switch to Replay."
        )
        return
    frame = with_realized_returns(predictions, mids)
    if frame.is_empty():
        st.info("No signals with a realized 60 s return for this symbol and these dates.")
        return
    show_signal_quality(frame)
    show_threshold_trades(frame, threshold_bps)
    show_charts(frame)
