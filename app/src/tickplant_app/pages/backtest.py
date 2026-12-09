import datetime
import threading

import polars as pl
import streamlit as st
from tickplant.timing import COINBASE_TAKER_FEE, DEFAULT_THRESHOLD
from tickplant_quant.backtest import BacktestResult, run_backtest
from tickplant_quant.signals import model_signal_source, placeholder_mean_reversion_signal

from tickplant_app import charts, data
from tickplant_app.display import BASIS_POINT, bps, interval, model_label, number
from tickplant_app.pnl import with_total

RIDGE = "Ridge model"
PLACEHOLDER = "Placeholder mean reversion"


def backtest(
    period: tuple[datetime.date, datetime.date],
    symbols: list[str],
    signal: str,
    model_date: datetime.date | None,
    threshold_bps: float,
    fees: bool,
    latency_ms: int,
) -> BacktestResult:
    signal_source = model_signal_source(model_date)
    if signal == PLACEHOLDER:
        signal_source = placeholder_mean_reversion_signal
    return run_backtest(
        period[0],
        period[1],
        symbols,
        signal_source=signal_source,
        threshold=threshold_bps * BASIS_POINT,
        fees=fees,
        latency_ns=latency_ms * 1_000_000,
    )


def show_result(result: BacktestResult) -> None:
    stats = result.stats
    headline = st.columns(5)
    headline[0].metric("Total PnL", f"${number(stats['total_pnl'], ',.4f')}")
    headline[1].metric("Commissions", f"${number(stats['commissions'], ',.4f')}")
    headline[2].metric("Round trips", number(stats["round_trips"], ",.0f"))
    headline[3].metric("Hit rate", number(stats["hit_rate"], ".1%"))
    headline[4].metric("Sharpe", number(stats["sharpe_annualized"], ",.2f"))
    st.caption(
        "Sharpe: mean over standard deviation of 1 minute changes in total PnL between "
        "consecutive active minutes, annualised over a 24/7 year (x sqrt(525,600))."
    )
    trades = st.columns(4)
    trades[0].metric("Mean trade return", bps(stats["mean_trade_return"]))
    trades[1].metric("Std trade return", bps(stats["std_trade_return"]))
    trades[2].metric(
        "95% CI of the mean (bps)",
        interval(stats["mean_trade_return_ci_low"], stats["mean_trade_return_ci_high"]),
    )
    trades[3].metric("Fills", number(stats["fills"], ",.0f"))
    st.caption(
        "Trade returns are realized PnL over entry notional per round trip; the CI needs 30."
    )

    st.subheader("Equity")
    active = result.equity.filter(pl.col("active").cast(pl.Int8).cum_max() == 1)
    equity = with_total(active, "instrument_id", "pnl")
    charts.line_chart(equity, "ts", "pnl", "instrument_id", "PnL (USD)")

    st.subheader("Fills")
    st.dataframe(result.fills, hide_index=True)


@st.cache_resource
def backtest_lock() -> threading.Lock:
    """One backtest at a time per process: runs share the Nautilus catalog directory."""
    return threading.Lock()


def describe(
    period: tuple[datetime.date, datetime.date],
    symbols: list[str],
    signal: str,
    model_date: datetime.date | None,
    threshold_bps: float,
    fees: bool,
    latency_ms: int,
) -> str:
    model = f" ({model_label(model_date)})" if signal == RIDGE else ""
    return (
        f"{period[0]} to {period[1]}, {', '.join(symbols)}, {signal}{model}, threshold "
        f"{threshold_bps:g} bps, fees {'on' if fees else 'off'}, latency {latency_ms} ms"
    )


def render() -> None:
    st.title("Backtest")
    days = data.lake_days("quotes")
    if not days:
        st.info("The lake has no quotes yet: materialize the Dagster lake assets first.")
        return
    available_symbols = data.lake_symbols("quotes")

    top = st.columns(3)
    period = top[0].date_input(
        "Dates (UTC)", value=(days[-1], days[-1]), min_value=days[0], max_value=days[-1]
    )
    symbols = top[1].multiselect("Symbols", available_symbols, default=available_symbols)
    signal = top[2].selectbox("Signal", [RIDGE, PLACEHOLDER])
    bottom = st.columns(4)
    model_date = bottom[0].selectbox(
        "Model",
        [None, *data.model_dates(symbols)],
        format_func=model_label,
        disabled=signal != RIDGE,
    )
    threshold_bps = bottom[1].number_input(
        "Threshold (bps)", 0.0, 100.0, DEFAULT_THRESHOLD / BASIS_POINT, 0.5
    )
    latency_ms = bottom[2].number_input("Latency (ms)", 0, 60_000, 0, 50)
    fees = bottom[3].toggle(f"Coinbase taker fee ({COINBASE_TAKER_FEE:.1%})")
    if len(period) != 2 or not symbols:
        st.info("Pick a start and end date and at least one symbol.")
        return
    dates = (period[0], period[1])
    if signal == RIDGE and model_date is None:
        for message in data.missing_models(symbols, dates[0], dates[1]):
            st.warning(message)

    if st.button("Run backtest", type="primary"):
        parameters = (dates, symbols, signal, model_date, threshold_bps, fees, latency_ms)
        with st.spinner("Building the catalog and running NautilusTrader"), backtest_lock():
            try:
                result = backtest(*parameters)
            except LookupError as error:
                st.error(str(error))
                return
        st.session_state["backtest_result"] = (describe(*parameters), result)

    stored = st.session_state.get("backtest_result")
    if stored is None:
        return
    description, result = stored
    st.caption(f"Result for {description}.")
    show_result(result)
