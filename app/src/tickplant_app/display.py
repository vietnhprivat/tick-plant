import datetime
import math

BASIS_POINT = 1e-4
NEWEST = "Newest before each day"


def to_float(value: float | int | None) -> float:
    return math.nan if value is None else float(value)


def number(value: float | int | None, pattern: str) -> str:
    amount = to_float(value)
    if math.isnan(amount):
        return "n/a"
    return format(amount, pattern)


def bps(value: float | int | None) -> str:
    amount = to_float(value) / BASIS_POINT
    if math.isnan(amount):
        return "n/a"
    return f"{amount:,.2f} bps"


def interval(low: float | int | None, high: float | int | None) -> str:
    lower = to_float(low) / BASIS_POINT
    upper = to_float(high) / BASIS_POINT
    if math.isnan(lower) or math.isnan(upper):
        return "n/a"
    return f"{lower:,.1f} to {upper:,.1f}"


def model_label(day: datetime.date | None) -> str:
    return NEWEST if day is None else day.isoformat()
