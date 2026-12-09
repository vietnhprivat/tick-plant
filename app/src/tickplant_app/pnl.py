import math

import polars as pl

COINBASE_TAKER_FEE = 0.006
LEDGER_SCHEMA = {
    "fill_ts": pl.Datetime("ns", "UTC"),
    "symbol": pl.String,
    "position": pl.Float64,
    "average_price": pl.Float64,
    "realized_pnl": pl.Float64,
    "fees": pl.Float64,
}


def apply_fill(
    position: float, average_price: float, signed_quantity: float, price: float
) -> tuple[float, float, float]:
    """Return the position, average entry price and realized PnL after one fill.

    Average cost: adding to a position blends the entry price, reducing it realizes the
    difference to the average, and a fill that flips the side opens the rest at its own price.
    """
    new_position = position + signed_quantity
    if position == 0 or (position > 0) == (signed_quantity > 0):
        blended = average_price * abs(position) + price * abs(signed_quantity)
        return new_position, blended / abs(new_position), 0.0
    closed = min(abs(signed_quantity), abs(position))
    realized = closed * (price - average_price) * math.copysign(1, position)
    if math.isclose(new_position, 0, abs_tol=1e-12):
        return 0.0, 0.0, realized
    if (new_position > 0) == (position > 0):
        return new_position, average_price, realized
    return new_position, price, realized


def position_ledger(fills: pl.DataFrame, fee_rate: float) -> pl.DataFrame:
    """Position, average price, cumulative realized PnL and fees per symbol after each fill."""
    states: dict[str, tuple[float, float, float, float]] = {}
    rows = []
    for fill in fills.sort("fill_ts").iter_rows(named=True):
        position, average_price, realized_pnl, fees = states.get(fill["symbol"], (0, 0, 0, 0))
        signed_quantity = fill["quantity"] if fill["side"] == "buy" else -fill["quantity"]
        position, average_price, realized = apply_fill(
            position, average_price, signed_quantity, fill["price"]
        )
        realized_pnl += realized
        fees += fill["notional"] * fee_rate
        states[fill["symbol"]] = (position, average_price, realized_pnl, fees)
        rows.append((fill["fill_ts"], fill["symbol"], position, average_price, realized_pnl, fees))
    return pl.DataFrame(rows, schema=LEDGER_SCHEMA, orient="row")


def equity_curve(ledger: pl.DataFrame, marks: pl.DataFrame) -> pl.DataFrame:
    """Mark each symbol's ledger to its mids (ts, symbol, mid) from the first fill on."""
    marks = marks.with_columns(pl.col("ts").cast(LEDGER_SCHEMA["fill_ts"]))
    joined = marks.sort("ts").join_asof(
        ledger.sort("fill_ts"),
        left_on="ts",
        right_on="fill_ts",
        by="symbol",
        strategy="backward",
        check_sortedness=False,
    )
    joined = joined.filter(pl.col("fill_ts").is_not_null())
    unrealized = pl.col("position") * (pl.col("mid") - pl.col("average_price"))
    return joined.select(
        "ts",
        "symbol",
        "mid",
        "position",
        "average_price",
        "realized_pnl",
        "fees",
        unrealized_pnl=unrealized,
        pnl=pl.col("realized_pnl") + unrealized - pl.col("fees"),
    )


def with_total(curve: pl.DataFrame, key: str, value: str) -> pl.DataFrame:
    """Append a "Total" series: the sum over keys, each carried forward between its points."""
    if curve.is_empty():
        return curve.select("ts", key, value)
    wide = curve.pivot(on=key, index="ts", values=value, aggregate_function="last").sort("ts")
    names = wide.columns[1:]
    total = wide.select(
        "ts",
        pl.lit("Total").alias(key),
        pl.sum_horizontal(pl.col(names).forward_fill().fill_null(0)).alias(value),
    )
    return pl.concat([curve.select("ts", key, value), total])
