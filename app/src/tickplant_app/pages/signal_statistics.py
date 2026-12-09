import datetime

import polars as pl
import streamlit as st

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
    period: tuple[datetime.date, datetime.date],
    model_date: datetime.date | None,
) -> tuple[pl.DataFrame | None, pl.DataFrame]:
    if source == LIVE:
        predictions = data.live_signals(symbol, period[0], period[1])
        return predictions, data.clickhouse_mids(symbol, period[0], period[1])
    predictions = data.lake_predictions(symbol, period[0], period[1], model_date)
    return predictions, data.lake_mids(symbol, period[0], period[1])


def render() -> None:
    st.title("Signal statistics")
    source = st.radio("Signals", [LIVE, REPLAY], horizontal=True)
    days = data.lake_days("features_10s")
    today = datetime.datetime.now(datetime.UTC).date()
    latest = today if source == LIVE or not days else days[-1]
    controls = st.columns(4)
    symbols = data.model_symbols() or data.lake_symbols("features_10s")
    symbol = controls[0].selectbox("Symbol", symbols)
    period = controls[1].date_input("Dates (UTC)", value=(latest, latest), max_value=today)
    threshold_bps = controls[2].number_input("Threshold (bps)", 0.0, 100.0, 5.0, 0.5)
    model_date = controls[3].selectbox(
        "Replay model",
        [None, *data.model_dates([symbol] if symbol else [])],
        format_func=model_label,
        disabled=source == LIVE,
    )
    if not symbol or len(period) != 2:
        st.info("Pick a symbol and a start and end date.")
        return

    predictions, mids = predictions_and_mids(source, symbol, (period[0], period[1]), model_date)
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

    st.caption(
        "Realized return: mid(window_start + 60 s) / mid(window_start) - 1, the training label, "
        "joined exactly on window_start + 60 s."
    )
    headline = st.columns(3)
    headline[0].metric(
        "IC (Spearman)",
        number(information_coefficient(frame["predicted_return"], frame["realized_return"]), ".4f"),
    )
    headline[1].metric(
        "Sign hit rate",
        number(sign_hit_rate(frame["predicted_return"], frame["realized_return"]), ".1%"),
    )
    headline[2].metric("Signals", f"{frame.height:,d}")

    st.subheader("Threshold trades")
    summary = trade_summary(threshold_trade_returns(frame, threshold_bps * BASIS_POINT))
    trades = st.columns(6)
    trades[0].metric("Trades", f"{summary['trades']:,d}")
    trades[1].metric("Mean", bps(summary["mean"]))
    trades[2].metric("Std", bps(summary["std"]))
    trades[3].metric("95% CI (bps)", interval(summary["ci_low"], summary["ci_high"]))
    trades[4].metric("Hit rate", number(summary["hit_rate"], ".1%"))
    trades[5].metric("Sharpe per trade", number(summary["sharpe"], ".3f"))
    st.caption(
        "One trade per signal beyond the threshold, held 60 s in the predicted direction, no "
        "fees. Holds overlap every 10 s, so the trades are not independent and the Sharpe is "
        "per trade, not annualised."
    )

    in_bps = frame.select(
        predicted_bps=pl.col("predicted_return") / BASIS_POINT,
        realized_bps=pl.col("realized_return") / BASIS_POINT,
    )
    columns = st.columns(2)
    with columns[0]:
        st.subheader("Predicted vs realized")
        charts.scatter_chart(
            in_bps, "predicted_bps", "realized_bps", "Predicted (bps)", "Realized 60 s (bps)"
        )
    with columns[1]:
        st.subheader("Realized return by predicted decile")
        deciles = decile_returns(frame).with_columns(
            realized_bps=pl.col("realized_return") / BASIS_POINT
        )
        charts.signed_bar_chart(
            deciles, "decile", "realized_bps", "Realized 60 s (bps)", horizontal=False
        )
