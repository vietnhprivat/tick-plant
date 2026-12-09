import json
import math
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field, fields
from datetime import date
from pathlib import Path
from typing import Any

from tickplant.models import Feature

FEATURE_NAMES = {feature_field.name for feature_field in fields(Feature)}
TRANSFORMS: dict[str, Callable[[float], float]] = {"log1p": math.log1p}


@dataclass(frozen=True, slots=True)
class Model:
    venue: str
    symbol: str
    trained_on: date
    target: str
    features: list[str]
    means: list[float]
    scales: list[float]
    coefficients: list[float]
    intercept: float
    alpha: float
    metrics: dict[str, Any]
    created_at: str
    transforms: dict[str, str] = field(default_factory=dict)


def load_model(path: Path) -> Model:
    data = json.loads(path.read_text())
    data["trained_on"] = date.fromisoformat(data["trained_on"])
    data.setdefault("transforms", {})
    model = Model(**{model_field.name: data[model_field.name] for model_field in fields(Model)})
    lengths = {len(model.features), len(model.means), len(model.scales), len(model.coefficients)}
    if len(lengths) != 1:
        raise ValueError(f"{path}: features, means, scales and coefficients differ in length")
    for name in model.features:
        if name not in FEATURE_NAMES:
            raise ValueError(f"{path}: unknown feature {name!r}")
    for name, transform in model.transforms.items():
        if transform not in TRANSFORMS:
            raise ValueError(f"{path}: unknown transform {transform!r} for {name}")
    return model


def latest_model(models_root: Path, symbol: str, before: date) -> Model | None:
    symbol_root = models_root / f"symbol={symbol}"
    newest: date | None = None
    for path in symbol_root.glob("date=*/model.json"):
        trained_on = date.fromisoformat(path.parent.name.removeprefix("date="))
        if trained_on >= before:
            continue
        if newest is None or trained_on > newest:
            newest = trained_on
    if newest is None:
        return None
    return load_model(symbol_root / f"date={newest.isoformat()}" / "model.json")


def predict(model: Model, values: Mapping[str, Any]) -> float | None:
    prediction = model.intercept
    for name, mean, scale, coefficient in zip(
        model.features, model.means, model.scales, model.coefficients, strict=True
    ):
        value = values.get(name)
        if value is None or not math.isfinite(value):
            return None
        transform = model.transforms.get(name)
        if transform is not None:
            value = TRANSFORMS[transform](value)
        prediction += coefficient * (value - mean) / scale
    return prediction
