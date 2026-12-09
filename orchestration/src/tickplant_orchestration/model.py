import datetime
import json
import math
import os
from pathlib import Path
from typing import Any

import dagster as dg
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from scipy.stats import spearmanr
from sklearn.linear_model import Ridge
from sklearn.metrics import r2_score
from tickplant.timing import LABEL_END_OFFSET_NS, WINDOW_NS, tradable_returns
from tickplant.venues.coinbase import VENUE

from tickplant_orchestration.backfill import daily_partitions
from tickplant_orchestration.lake import lake_features, lake_root

FEATURES = [
    "return_10s",
    "return_1m",
    "return_5m",
    "volatility_1m",
    "spread_bps",
    "size_imbalance",
    "trade_count",
    "volume",
    "trade_imbalance",
    "vwap_distance",
]
TRANSFORMS = {"trade_count": "log1p", "volume": "log1p"}
TARGET = "mid_return_60s"
PURGE_ROWS = LABEL_END_OFFSET_NS // WINDOW_NS
TRAIN_FRACTION = 0.8
MINIMUM_ROWS = 500


class RidgeConfig(dg.Config):
    alpha: float = 1.0


def models_root() -> Path:
    return Path(os.environ.get("MODELS_ROOT", "data/models"))


def column_values(table: pa.Table, name: str) -> np.ndarray:
    return table.column(name).to_numpy().astype(float)


def with_labels(table: pa.Table) -> pa.Table:
    """Label each 10 s window with the mid return over the 60 s after its signal is tradable.

    The label is tickplant.timing.tradable_returns: from the mid at window_start +
    SIGNAL_DELAY to the mid 60 s later, by exact joins on later rows, so it covers what a fill
    at window_start + SIGNAL_DELAY could earn. Rows whose label rows are missing are dropped,
    as are rows with a non-finite feature.
    """
    window_start = table.column("window_start").cast(pa.int64())
    mids = column_values(table, "mid").tolist()
    label = np.array(tradable_returns(window_start.to_pylist(), mids))
    labeled = table.select(FEATURES).add_column(0, "window_start", window_start)
    labeled = labeled.append_column(TARGET, pa.array(label))
    finite = np.isfinite(label)
    for name in FEATURES:
        finite &= np.isfinite(column_values(labeled, name))
    return labeled.filter(pa.array(finite)).sort_by("window_start")


def to_arrays(labeled: pa.Table) -> tuple[np.ndarray, np.ndarray]:
    columns = []
    for name in FEATURES:
        values = column_values(labeled, name)
        if TRANSFORMS.get(name) == "log1p":
            values = np.log1p(values)
        columns.append(values)
    return np.column_stack(columns), column_values(labeled, TARGET)


def fit(features: np.ndarray, labels: np.ndarray, alpha: float) -> dict[str, Any]:
    means = features.mean(axis=0)
    scales = features.std(axis=0)
    scales[scales == 0] = 1.0
    ridge = Ridge(alpha=alpha).fit((features - means) / scales, labels)
    return {
        "means": means.tolist(),
        "scales": scales.tolist(),
        "coefficients": ridge.coef_.tolist(),
        "intercept": float(ridge.intercept_),
    }


def predict(parameters: dict[str, Any], features: np.ndarray) -> np.ndarray:
    standardized = (features - np.array(parameters["means"])) / np.array(parameters["scales"])
    return parameters["intercept"] + standardized @ np.array(parameters["coefficients"])


def finite_or_none(value: Any) -> float | None:
    value = float(value)
    if not math.isfinite(value):
        return None
    return value


def train(features: np.ndarray, labels: np.ndarray, alpha: float) -> dict[str, Any]:
    """Fit on all rows; score a time-ordered holdout.

    The holdout model trains on rows before the last 20%, minus the PURGE_ROWS just before it,
    whose labels would reach into the holdout period.
    """
    split = int(len(labels) * TRAIN_FRACTION)
    purged = split - PURGE_ROWS
    holdout = predict(fit(features[:purged], labels[:purged], alpha), features[split:])
    parameters = fit(features, labels, alpha)
    correlation: Any = spearmanr(holdout, labels[split:])
    return {
        "target": TARGET,
        "features": FEATURES,
        "transforms": TRANSFORMS,
        **parameters,
        "alpha": alpha,
        "metrics": {
            "rows": len(labels),
            "r2_in_sample": finite_or_none(r2_score(labels, predict(parameters, features))),
            "r2_out_of_sample": finite_or_none(r2_score(labels[split:], holdout)),
            "ic_out_of_sample": finite_or_none(correlation.statistic),
        },
    }


def write_model(model: dict[str, Any], directory: Path) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / "model.json"
    temporary = directory / ".model.json.tmp"
    temporary.write_text(json.dumps(model, indent=2, allow_nan=False))
    os.replace(temporary, path)
    return path


def coefficients_markdown(models: dict[str, dict[str, Any]]) -> str:
    symbols = list(models)
    lines = [
        "| feature | " + " | ".join(symbols) + " |",
        "|---|" + "---|" * len(symbols),
    ]
    for index, name in enumerate(FEATURES):
        values = []
        for symbol in symbols:
            values.append(f"{models[symbol]['coefficients'][index]:.3e}")
        lines.append(f"| {name} | " + " | ".join(values) + " |")
    return "\n".join(lines)


@dg.asset(group_name="models", partitions_def=daily_partitions, deps=[lake_features])
def ridge_model(context: dg.AssetExecutionContext, config: RidgeConfig) -> dg.MaterializeResult:
    day = context.partition_key
    venue_directory = lake_root() / "features_10s" / f"venue={VENUE}"
    paths = sorted(venue_directory.glob(f"symbol=*/date={day}/data.parquet"))
    if not paths:
        raise dg.Failure(
            f"No features_10s lake files for {day} under {venue_directory}", allow_retries=False
        )
    models = {}
    metadata = {}
    for path in paths:
        symbol = path.parent.parent.name.removeprefix("symbol=")
        features, labels = to_arrays(with_labels(pq.read_table(path)))
        if len(labels) < MINIMUM_ROWS:
            context.log.warning(f"{symbol}: {len(labels)} training rows, skipping")
            continue
        model = {
            "venue": VENUE,
            "symbol": symbol,
            "trained_on": day,
            **train(features, labels, config.alpha),
            "created_at": datetime.datetime.now(datetime.UTC).isoformat(),
        }
        model_path = write_model(model, models_root() / f"symbol={symbol}" / f"date={day}")
        models[symbol] = model
        for key, value in model["metrics"].items():
            if value is None:
                continue
            metadata[f"{symbol}/{key}"] = value
        metadata[f"{symbol}/path"] = str(model_path)
    if not models:
        raise dg.Failure(
            f"No symbol had {MINIMUM_ROWS} training rows for {day}", allow_retries=False
        )
    metadata["coefficients"] = dg.MetadataValue.md(coefficients_markdown(models))
    return dg.MaterializeResult(metadata=metadata)
