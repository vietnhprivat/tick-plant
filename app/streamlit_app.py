import streamlit as st
from tickplant_app.pages import backtest, live_pnl, model, signal_statistics

st.set_page_config(page_title="tick-plant", layout="wide")
navigation = st.navigation(
    [
        st.Page(live_pnl.render, title="Live PnL", url_path="live-pnl", default=True),
        st.Page(backtest.render, title="Backtest", url_path="backtest"),
        st.Page(model.render, title="Model", url_path="model"),
        st.Page(signal_statistics.render, title="Signal statistics", url_path="signals"),
    ]
)
navigation.run()
