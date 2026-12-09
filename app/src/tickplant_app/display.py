import datetime
import math

BASIS_POINT = 1e-4
NEWEST = "Newest before each day"


def missing(value: float | int | None) -> bool:
    return value is None or (isinstance(value, float) and math.isnan(value))


def number(value: float | int | None, pattern: str) -> str:
    if value is None or missing(value):
        return "n/a"
    return format(value, pattern)


def bps(value: float | int | None) -> str:
    if value is None or missing(value):
        return "n/a"
    return f"{value / BASIS_POINT:,.2f} bps"


def interval(low: float | int | None, high: float | int | None) -> str:
    if low is None or high is None or missing(low) or missing(high):
        return "n/a"
    return f"{low / BASIS_POINT:,.1f} to {high / BASIS_POINT:,.1f}"


def model_label(day: datetime.date | None) -> str:
    return NEWEST if day is None else day.isoformat()
