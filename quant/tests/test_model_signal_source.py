import datetime
import json
from pathlib import Path

import polars as pl
import pytest
from tickplant_quant.lake import lake_path
from tickplant_quant.signals import model_signal_source

DAY = datetime.date(2026, 12, 9)


def write_model(models_root: Path, trained_on: str, intercept: float) -> None:
    directory = models_root / "symbol=BTC-USD" / f"date={trained_on}"
    directory.mkdir(parents=True)
    model = {
        "venue": "coinbase",
        "symbol": "BTC-USD",
        "trained_on": trained_on,
        "target": "mid_return_60s",
        "features": ["return_1m"],
        "means": [0.0],
        "scales": [1.0],
        "coefficients": [2.0],
        "intercept": intercept,
        "alpha": 1.0,
        "metrics": {},
        "created_at": "2026-12-09T00:05:00+00:00",
    }
    (directory / "model.json").write_text(json.dumps(model))


def write_features(day: datetime.date, rows: list[tuple[datetime.time, float | None]]) -> None:
    window_starts = []
    returns = []
    for time, return_1m in rows:
        window_starts.append(datetime.datetime.combine(day, time, datetime.UTC))
        returns.append(return_1m)
    frame = pl.DataFrame(
        {"window_start": window_starts, "return_1m": returns},
        schema={"window_start": pl.Datetime("ns", "UTC"), "return_1m": pl.Float64},
    )
    path = lake_path("features_10s", "BTC-USD", day)
    path.parent.mkdir(parents=True)
    frame.write_parquet(path)


@pytest.fixture
def lake(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setenv("LAKE_ROOT", str(tmp_path / "lake"))
    monkeypatch.setenv("MODELS_ROOT", str(tmp_path / "models"))
    write_model(tmp_path / "models", "2026-12-07", 1.0)
    write_model(tmp_path / "models", "2026-12-08", 2.0)
    write_model(tmp_path / "models", "2026-12-09", 3.0)
    previous = DAY - datetime.timedelta(days=1)
    write_features(previous, [(datetime.time(23, 59, 30), 0.1), (datetime.time(23, 59, 50), 0.2)])
    write_features(
        DAY,
        [
            (datetime.time(0, 0), 0.3),
            (datetime.time(0, 0, 10), None),
            (datetime.time(0, 59, 30), 0.5),
            (datetime.time(0, 59, 40), 0.5),
            (datetime.time(23, 59, 50), 0.4),
        ],
    )
    return tmp_path


def stamps(frame: pl.DataFrame) -> list[datetime.datetime]:
    return frame["ts"].to_list()


def test_signals_are_stamped_20_seconds_after_window_start_within_the_requested_days(
    lake: Path,
) -> None:
    signals = model_signal_source(None)("BTC-USD", DAY, DAY)

    assert stamps(signals) == [
        datetime.datetime(2026, 12, 9, 0, 0, 10, tzinfo=datetime.UTC),
        datetime.datetime(2026, 12, 9, 0, 0, 20, tzinfo=datetime.UTC),
        datetime.datetime(2026, 12, 9, 0, 59, 50, tzinfo=datetime.UTC),
        datetime.datetime(2026, 12, 9, 1, 0, tzinfo=datetime.UTC),
    ]


def test_model_d_minus_1_takes_over_from_d_minus_2_at_one_in_the_morning(lake: Path) -> None:
    signals = model_signal_source(None)("BTC-USD", DAY, DAY)

    assert signals["predicted_return"].to_list() == pytest.approx(
        [1.0 + 0.4, 1.0 + 0.6, 1.0 + 1.0, 2.0 + 1.0]
    )


def test_a_chosen_model_date_predicts_every_row(lake: Path) -> None:
    signals = model_signal_source(datetime.date(2026, 12, 9))("BTC-USD", DAY, DAY)

    assert signals["predicted_return"].to_list() == pytest.approx(
        [3.0 + 0.4, 3.0 + 0.6, 3.0 + 1.0, 3.0 + 1.0]
    )


def test_a_missing_model_date_raises(lake: Path) -> None:
    with pytest.raises(LookupError):
        model_signal_source(datetime.date(2026, 12, 1))("BTC-USD", DAY, DAY)


def test_no_features_gives_an_empty_frame(lake: Path) -> None:
    later = DAY + datetime.timedelta(days=5)

    signals = model_signal_source(None)("BTC-USD", later, later)

    assert signals.is_empty()
    assert signals.columns == ["ts", "predicted_return"]
