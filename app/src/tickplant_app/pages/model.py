import polars as pl
import streamlit as st

from tickplant_app import charts, data
from tickplant_app.display import BASIS_POINT, number


def render() -> None:
    st.title("Model")
    symbols = data.model_symbols()
    if not symbols:
        st.info("No models yet: materialize the Dagster ridge_model asset first.")
        return
    controls = st.columns(2)
    symbol = controls[0].selectbox("Symbol", symbols)
    dates = data.model_dates([symbol])
    day = controls[1].selectbox("Trained on", dates)
    if day is None:
        st.info(f"No model.json for {symbol} yet.")
        return
    model = data.symbol_model(symbol, day)

    metrics = model.metrics
    headline = st.columns(4)
    headline[0].metric("R² in-sample", number(metrics.get("r2_in_sample"), ".4f"))
    headline[1].metric("R² out-of-sample", number(metrics.get("r2_out_of_sample"), ".4f"))
    headline[2].metric("IC out-of-sample", number(metrics.get("ic_out_of_sample"), ".4f"))
    headline[3].metric("Rows", number(metrics.get("rows"), ",.0f"))
    transforms = []
    for name, transform in model.transforms.items():
        transforms.append(f"{transform}({name})")
    st.caption(
        f"Trained on the UTC day {model.trained_on}, target {model.target}, ridge alpha "
        f"{model.alpha}, transforms {', '.join(transforms) or 'none'}. Out-of-sample scores "
        "are on the day's last 20%, from a fit on the earlier rows whose labels end before it."
    )

    st.subheader("Standardized coefficients")
    names = []
    for name in model.features:
        transform = model.transforms.get(name)
        names.append(f"{transform}({name})" if transform else name)
    coefficients = pl.DataFrame({"feature": names, "coefficient": model.coefficients})
    coefficients = coefficients.with_columns(coefficient_bps=pl.col("coefficient") / BASIS_POINT)
    charts.signed_bar_chart(
        coefficients.sort("coefficient", descending=True),
        "feature",
        "coefficient_bps",
        "Predicted 60 s return per standard deviation of the feature (bps)",
        horizontal=True,
    )

    st.subheader("Across dates")
    st.dataframe(data.model_history(symbol, data.models_version(symbol)), hide_index=True)
