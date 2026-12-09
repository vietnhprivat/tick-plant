import json
from dataclasses import asdict, replace
from datetime import date
from pathlib import Path

import pytest
from tickplant.model import Model
from tickplant.models import Feature, Signal
from tickplant.signals.main import ModelCache, SkippedRow, to_signal, utc_date

MODEL = Model(
    venue="coinbase",
    symbol="BTC-USD",
    trained_on=date(2026, 12, 8),
    target="mid_return_60s",
    features=["return_1m", "volatility_1m"],
    means=[0.0, 0.001],
    scales=[0.001, 0.001],
    coefficients=[0.0002, 0.0001],
    intercept=0.00005,
    alpha=1.0,
    metrics={},
    created_at="2026-12-09T00:05:00+00:00",
)

FEATURE = Feature(
    venue="coinbase",
    symbol="BTC-USD",
    window_start=1796774400000000000,
    mid=46000.0,
    return_10s=0.0001,
    return_1m=0.002,
    return_5m=0.003,
    volatility_1m=0.002,
    spread_bps=0.5,
    size_imbalance=0.1,
    quote_count=40,
    trade_count=10,
    volume=1.5,
    trade_imbalance=0.2,
    vwap_distance=0.0,
)


def write_model(models_root: Path, trained_on: str) -> None:
    directory = models_root / "symbol=BTC-USD" / f"date={trained_on}"
    directory.mkdir(parents=True)
    data = asdict(MODEL)
    data["trained_on"] = trained_on
    (directory / "model.json").write_text(json.dumps(data))


def test_to_signal_is_available_one_window_after_start() -> None:
    signal = to_signal(FEATURE, MODEL, emitted_ts=1796774412000000000)

    assert signal is not None
    assert signal.predicted_return == pytest.approx(0.00005 + 0.0002 * 2 + 0.0001 * 1)
    assert replace(signal, predicted_return=0.0) == Signal(
        venue="coinbase",
        symbol="BTC-USD",
        signal="ridge_1m",
        window_start=1796774400000000000,
        available_ts=1796774410000000000,
        predicted_return=0.0,
        model_date="2026-12-08",
        emitted_ts=1796774412000000000,
    )


@pytest.mark.parametrize(
    ("feature", "model", "reason"),
    [
        (replace(FEATURE, volatility_1m=None), MODEL, "null_features"),
        (FEATURE, replace(MODEL, scales=[0.0, 0.001]), "predict_error"),
        (FEATURE, replace(MODEL, coefficients=[1e308, 1e308]), "non_finite"),
    ],
)
def test_to_signal_skips_rows_without_a_usable_prediction(
    feature: Feature, model: Model, reason: str
) -> None:
    with pytest.raises(SkippedRow, match=reason):
        to_signal(feature, model, emitted_ts=0)


def test_model_cache_keeps_the_previous_model_when_a_new_file_is_broken(tmp_path: Path) -> None:
    write_model(tmp_path, "2026-12-07")
    cache = ModelCache(tmp_path)
    assert cache.get("BTC-USD", date(2026, 12, 9)) is not None

    broken = tmp_path / "symbol=BTC-USD" / "date=2026-12-08"
    broken.mkdir()
    (broken / "model.json").write_text("{")
    cache.entries[("BTC-USD", date(2026, 12, 9))].expires = 0

    model = cache.get("BTC-USD", date(2026, 12, 9))

    assert model is not None
    assert model.trained_on == date(2026, 12, 7)


def test_utc_date_uses_the_window_start_day() -> None:
    assert utc_date(1796774400000000000) == date(2026, 12, 9)
    assert utc_date(1796774399999999999) == date(2026, 12, 8)
