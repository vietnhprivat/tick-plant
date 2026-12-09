import datetime
import os
from pathlib import Path

import polars as pl

VENUE = "coinbase"
REPOSITORY_ROOT = Path(__file__).resolve().parents[3]


def data_directory(variable: str, default: str) -> Path:
    return (REPOSITORY_ROOT / os.environ.get(variable, default)).resolve()


def lake_root() -> Path:
    return data_directory("LAKE_ROOT", "data/lake")


def models_root() -> Path:
    return data_directory("MODELS_ROOT", "data/models")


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


def existing_paths(
    table: str, symbol: str, start_date: datetime.date, end_date: datetime.date
) -> list[Path]:
    paths = []
    for day in days(start_date, end_date):
        path = lake_path(table, symbol, day)
        if path.exists():
            paths.append(path)
    return paths


def read_days(
    table: str, symbol: str, start_date: datetime.date, end_date: datetime.date
) -> pl.DataFrame | None:
    paths = existing_paths(table, symbol, start_date, end_date)
    if not paths:
        return None
    return pl.read_parquet(paths)
