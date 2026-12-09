import json
import math
from datetime import UTC, date, datetime
from pathlib import Path

import pytest
from tickplant.model import Model, load_model, model_cutoff, model_in_effect, predict


def model_json(symbol: str, trained_on: str) -> dict:
    return {
        "venue": "coinbase",
        "symbol": symbol,
        "trained_on": trained_on,
        "target": "mid_return_60s",
        "features": ["return_1m", "spread_bps"],
        "means": [0.001, 2.0],
        "scales": [0.002, 4.0],
        "coefficients": [0.5, -0.25],
        "intercept": 0.0001,
        "alpha": 1.0,
        "metrics": {"r2": 0.01},
        "created_at": "2026-12-09T00:05:00+00:00",
        "extra": "ignored",
    }


def write_model(models_root: Path, symbol: str, trained_on: str) -> None:
    directory = models_root / f"symbol={symbol}" / f"date={trained_on}"
    directory.mkdir(parents=True)
    (directory / "model.json").write_text(json.dumps(model_json(symbol, trained_on)))


def test_predict_standardizes_features_and_returns_none_on_nulls(tmp_path: Path) -> None:
    write_model(tmp_path, "BTC-USD", "2026-12-08")
    model = load_model(tmp_path / "symbol=BTC-USD" / "date=2026-12-08" / "model.json")

    prediction = predict(model, {"return_1m": 0.005, "spread_bps": 6.0, "mid": 1.0})

    assert prediction == pytest.approx(0.0001 + 0.5 * 2.0 - 0.25 * 1.0)
    assert predict(model, {"return_1m": None, "spread_bps": 6.0}) is None
    assert predict(model, {"spread_bps": 6.0}) is None


def test_predict_applies_transforms_before_standardizing(tmp_path: Path) -> None:
    data = model_json("BTC-USD", "2026-12-08")
    data["features"] = ["volume", "spread_bps"]
    data["transforms"] = {"volume": "log1p"}
    path = tmp_path / "model.json"
    path.write_text(json.dumps(data))
    model = load_model(path)

    prediction = predict(model, {"volume": math.e - 1, "spread_bps": 6.0})

    assert prediction == pytest.approx(0.0001 + 0.5 * (1.0 - 0.001) / 0.002 - 0.25 * 1.0)
    assert predict(model, {"volume": math.inf, "spread_bps": 6.0}) is None
    assert predict(model, {"volume": 1.0, "spread_bps": math.nan}) is None


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        ({"transforms": {"volume": "sqrt"}}, "unknown transform 'sqrt' for volume"),
        ({"features": ["return_1m", "microprice"]}, "unknown feature 'microprice'"),
        ({"scales": [0.002]}, "differ in length"),
        ({"coefficients": [0.5, -0.25, 1.0]}, "differ in length"),
    ],
)
def test_load_model_rejects_invalid_models(tmp_path: Path, changes: dict, message: str) -> None:
    path = tmp_path / "model.json"
    path.write_text(json.dumps({**model_json("BTC-USD", "2026-12-08"), **changes}))

    with pytest.raises(ValueError, match=message):
        load_model(path)


@pytest.mark.parametrize(
    ("at", "trained_on"),
    [
        (datetime(2026, 12, 9, 0, 59, 59, tzinfo=UTC), date(2026, 12, 7)),
        (datetime(2026, 12, 9, 1, 0, tzinfo=UTC), date(2026, 12, 8)),
        (datetime(2026, 12, 10, 0, 30, tzinfo=UTC), date(2026, 12, 8)),
        (datetime(2026, 12, 12, 9, 0, tzinfo=UTC), date(2026, 12, 8)),
    ],
)
def test_model_d_minus_1_is_in_effect_from_one_in_the_morning(
    tmp_path: Path, at: datetime, trained_on: date
) -> None:
    for day in ["2026-12-06", "2026-12-07", "2026-12-08"]:
        write_model(tmp_path, "BTC-USD", day)
    write_model(tmp_path, "ETH-USD", "2026-12-09")

    model = model_in_effect(tmp_path, "BTC-USD", at)

    assert isinstance(model, Model)
    assert model.symbol == "BTC-USD"
    assert model.trained_on == trained_on


def test_no_model_in_effect_before_the_first_one_or_for_another_symbol(tmp_path: Path) -> None:
    write_model(tmp_path, "BTC-USD", "2026-12-08")

    assert model_in_effect(tmp_path, "BTC-USD", datetime(2026, 12, 9, 0, 30, tzinfo=UTC)) is None
    assert model_in_effect(tmp_path, "SOL-USD", datetime(2026, 12, 12, tzinfo=UTC)) is None
    assert model_cutoff(datetime(2026, 12, 9, 2, tzinfo=UTC)) == date(2026, 12, 8)


def test_model_cutoff_rejects_a_naive_time() -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        model_cutoff(datetime.fromisoformat("2026-12-09T02:00"))
