import polars as pl
import streamlit as st
from tickplant.timing import COINBASE_TAKER_FEE

from tickplant_app import charts, data
from tickplant_app.pnl import equity_curve, position_ledger, with_total

LATEST_FILLS = 50


def render() -> None:
    st.title("Live PnL")
    fills = data.paper_fills()
    if fills is None:
        st.info(
            "ClickHouse has no paper_fills table yet: apply migration 010 and start the "
            "paper-trader service."
        )
        return
    if fills.is_empty():
        st.info("No paper fills yet.")
        return

    books = fills.select("strategy", "signal").unique().sort("strategy", "signal").rows()
    controls = st.columns([2, 1])
    book = controls[0].selectbox("Strategy / signal", books, format_func=" / ".join)
    fees = controls[1].toggle(f"Coinbase taker fee ({COINBASE_TAKER_FEE:.1%})")
    fills = fills.filter(pl.col("strategy") == book[0], pl.col("signal") == book[1])

    ledger = position_ledger(fills, float(COINBASE_TAKER_FEE) if fees else 0.0)
    symbols = fills["symbol"].unique().sort().to_list()
    curve = equity_curve(ledger, data.marks(symbols, fills["fill_ts"][0]))
    if curve.is_empty():
        st.warning("No features_10s mids since the first fill to mark the positions to.")
        return

    latest = curve.group_by("symbol").last().sort("symbol")
    totals = st.columns(4)
    totals[0].metric("Net PnL", f"${latest['pnl'].sum():,.4f}")
    totals[1].metric("Realized", f"${latest['realized_pnl'].sum():,.4f}")
    totals[2].metric("Unrealized", f"${latest['unrealized_pnl'].sum():,.4f}")
    totals[3].metric("Fees", f"${latest['fees'].sum():,.4f}")
    st.caption(
        f"Marked to the latest 10 s mid at {latest['ts'].max():%Y-%m-%d %H:%M:%S} UTC. "
        "Realized PnL uses average cost."
    )
    st.dataframe(
        latest.select(
            "symbol",
            "position",
            "average_price",
            "mid",
            "realized_pnl",
            "unrealized_pnl",
            "fees",
            "pnl",
        ),
        hide_index=True,
    )

    st.subheader("Equity")
    charts.line_chart(with_total(curve, "symbol", "pnl"), "ts", "pnl", "symbol", "PnL (USD)")

    st.subheader("Latest fills")
    st.dataframe(
        fills.sort("fill_ts", descending=True)
        .head(LATEST_FILLS)
        .select("fill_ts", "symbol", "side", "quantity", "price", "notional", "position_after"),
        hide_index=True,
    )
