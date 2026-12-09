import altair as alt
import polars as pl
import streamlit as st

SERIES_COLORS = ["#338ced", "#e76624", "#00a888"]
TOTAL_COLOR = "#ccccdc"
POSITIVE_COLOR = "#338ced"
NEGATIVE_COLOR = "#eb6263"
GRID_COLOR = "#2c3235"
TEXT_COLOR = "#ccccdc"
MUTED_COLOR = "#8e8e9e"
HEIGHT = 320
PADDING = {"left": 12, "top": 12, "right": 4, "bottom": 4}


def show(chart: alt.Chart | alt.LayerChart | alt.FacetChart) -> None:
    configured = (
        chart.properties(height=HEIGHT, padding=PADDING)
        .configure(background="transparent", font="Inter, Helvetica, Arial, sans-serif")
        .configure_view(strokeWidth=0)
        .configure_axis(
            gridColor=GRID_COLOR,
            domainColor=GRID_COLOR,
            tickColor=GRID_COLOR,
            labelColor=MUTED_COLOR,
            titleColor=MUTED_COLOR,
            titleFontWeight="normal",
        )
        .configure_legend(orient="top", labelColor=TEXT_COLOR, title=None)
    )
    st.altair_chart(configured, theme=None, width="stretch")


def series_scale(names: list[str]) -> alt.Scale:
    colors = []
    for index, name in enumerate(names):
        colors.append(TOTAL_COLOR if name == "Total" else SERIES_COLORS[index % len(SERIES_COLORS)])
    return alt.Scale(domain=names, range=colors)


def line_chart(frame: pl.DataFrame, x: str, y: str, series: str, y_title: str) -> None:
    """Lines per series with a nearest-x crosshair and a tooltip."""
    names = frame[series].unique(maintain_order=True).to_list()
    hover = alt.selection_point(fields=[x], nearest=True, on="pointerover", empty=False)
    time = alt.X(
        f"{x}:T",
        title="UTC",
        scale=alt.Scale(type="utc"),
        axis=alt.Axis(format="%b %d %H:%M"),
    )
    base = alt.Chart(frame).encode(
        x=time,
        y=alt.Y(f"{y}:Q", title=y_title),
        color=alt.Color(f"{series}:N", scale=series_scale(names), title=None),
    )
    lines = base.mark_line(strokeWidth=2, interpolate="step-after")
    points = (
        base.mark_point(size=60, filled=True)
        .encode(
            opacity=alt.condition(hover, alt.value(1), alt.value(0)),
            tooltip=[
                alt.Tooltip(f"{x}:T", format="%Y-%m-%d %H:%M:%S", formatType="utc"),
                series,
                alt.Tooltip(y, format=",.4f"),
            ],
        )
        .add_params(hover)
    )
    rule = (
        alt.Chart(frame)
        .mark_rule(color=MUTED_COLOR, strokeWidth=1)
        .encode(x=time)
        .transform_filter(hover)
    )
    show(lines + points + rule)


def signed_bar_chart(
    frame: pl.DataFrame,
    category: str,
    value: str,
    value_title: str,
    horizontal: bool,
    value_format: str = ",.2f",
) -> None:
    """Bars colored by sign: blue above zero, red below."""
    color = alt.condition(
        alt.datum[value] >= 0, alt.value(POSITIVE_COLOR), alt.value(NEGATIVE_COLOR)
    )
    category_encoding = alt.X(f"{category}:O", title=None, sort=None, axis=alt.Axis(labelAngle=0))
    value_encoding = alt.Y(f"{value}:Q", title=value_title)
    if horizontal:
        category_encoding = alt.Y(f"{category}:O", title=None, sort=None)
        value_encoding = alt.X(f"{value}:Q", title=value_title)
    bars = (
        alt.Chart(frame)
        .mark_bar(cornerRadiusEnd=4)
        .encode(
            category_encoding,
            value_encoding,
            color=color,
            tooltip=[category, alt.Tooltip(value, format=value_format)],
        )
    )
    show(bars)


def scatter_chart(frame: pl.DataFrame, x: str, y: str, x_title: str, y_title: str) -> None:
    points = (
        alt.Chart(frame)
        .mark_circle(size=12, opacity=0.35, color=SERIES_COLORS[0])
        .encode(
            x=alt.X(f"{x}:Q", title=x_title),
            y=alt.Y(f"{y}:Q", title=y_title),
            tooltip=[alt.Tooltip(x, format=",.2f"), alt.Tooltip(y, format=",.2f")],
        )
    )
    zero = alt.Chart(pl.DataFrame({"zero": [0.0]}))
    horizontal = zero.mark_rule(color=MUTED_COLOR).encode(y="zero:Q")
    vertical = zero.mark_rule(color=MUTED_COLOR).encode(x="zero:Q")
    show(points + horizontal + vertical)
