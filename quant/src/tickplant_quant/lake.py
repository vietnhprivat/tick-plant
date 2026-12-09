import datetime
import os
from pathlib import Path

import polars as pl

VENUE = "coinbase"


def lake_root() -> Path:
    return Path(os.environ.get("LAKE_ROOT", "data/lake"))


def days(start_date: datetime.date, end_date: datetime.date) -> list[datetime.date]:
    result = []
    day = start_date
    while day <= end_date:
        result.append(day)
        day += datetime.timedelta(days=1)
    return result


def lake_path(table: str, symbol: str, day: datetime.date) -> Path:
    return (
        lake_root()
        / table
        / f"venue={VENUE}"
        / f"symbol={symbol}"
        / f"date={day.isoformat()}"
        / "data.parquet"
    )


def read_days(
    table: str, symbol: str, start_date: datetime.date, end_date: datetime.date
) -> pl.DataFrame | None:
    frames = []
    for day in days(start_date, end_date):
        path = lake_path(table, symbol, day)
        if not path.exists():
            continue
        frames.append(pl.read_parquet(path))
    if not frames:
        return None
    return pl.concat(frames)
