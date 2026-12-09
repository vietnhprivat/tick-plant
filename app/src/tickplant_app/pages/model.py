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
    model = data.symbol_model(symbol, day)

    metrics = model.metrics
    headline = st.columns(4)
    headline[0].metric("R² in-sample", number(metrics.get("r2_in_sample"), ".4f"))
    headline[1].metric("R² out-of-sample", number(metrics.get("r2_out_of_sample"), ".4f"))
    headline[2].metric("IC out-of-sample", number(metrics.get("ic_out_of_sample"), ".4f"))
    headline[3].metric("Rows", number(metrics.get("rows"), ",d"))
    transforms = []
    for name, transform in model.transforms.items():
        transforms.append(f"{transform}({name})")
    st.caption(
        f"Trained on the UTC day {model.trained_on}, target {model.target}, ridge alpha "
        f"{model.alpha}, transforms {', '.join(transforms) or 'none'}. Out-of-sample scores "
        "are on the day's last 20%, from a fit on the rows before it less the final 60 s."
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
    rows = []
    for trained_on in dates:
        history = data.symbol_model(symbol, trained_on).metrics
        rows.append(
            {
                "trained_on": trained_on.isoformat(),
                "rows": history.get("rows"),
                "r2_in_sample": history.get("r2_in_sample"),
                "r2_out_of_sample": history.get("r2_out_of_sample"),
                "ic_out_of_sample": history.get("ic_out_of_sample"),
            }
        )
    st.dataframe(pl.DataFrame(rows), hide_index=True)
