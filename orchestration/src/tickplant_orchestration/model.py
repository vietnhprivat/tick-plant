import datetime
import json
import os
from pathlib import Path
from typing import Any

import dagster as dg
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from scipy.stats import rankdata
from sklearn.linear_model import Ridge
from sklearn.metrics import r2_score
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
TARGET = "mid_return_60s"
HORIZON_NS = 60 * 1_000_000_000
TRAIN_FRACTION = 0.8
MINIMUM_ROWS = 500


class RidgeConfig(dg.Config):
    alpha: float = 1.0


def models_root() -> Path:
    return Path(os.environ.get("MODELS_ROOT", "data/models"))


def with_labels(table: pa.Table) -> pa.Table:
    """Label each 10 s window with the mid return over the next 60 s.

    `mid` is the last mid inside [window_start, window_start + 10 s), so a row is known at
    window_start + 10 s. The label is mid(window_start + 60 s) / mid(window_start) - 1: from the
    moment the features are known to the end of the window exactly 60 s later, with no overlap.
    The future row is found by an exact join on window_start + 60 s, so rows whose future window
    is missing are dropped, as are rows with any null feature.
    """
    window_start = table.column("window_start").cast(pa.int64())
    current = table.select(["mid", *FEATURES]).append_column("window_start", window_start)
    future = pa.table(
        {
            "window_start": pa.array(window_start.to_numpy() - HORIZON_NS),
            "future_mid": table.column("mid"),
        }
    )
    joined = current.join(future, "window_start", join_type="inner")
    label = joined.column("future_mid").to_numpy() / joined.column("mid").to_numpy() - 1
    labeled = joined.append_column(TARGET, pa.array(label)).select(
        ["window_start", *FEATURES, TARGET]
    )
    return labeled.drop_null().sort_by("window_start")


def to_arrays(labeled: pa.Table) -> tuple[np.ndarray, np.ndarray]:
    columns = []
    for name in FEATURES:
        columns.append(labeled.column(name).to_numpy().astype(float))
    return np.column_stack(columns), labeled.column(TARGET).to_numpy().astype(float)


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


def train(features: np.ndarray, labels: np.ndarray, alpha: float) -> dict[str, Any]:
    split = int(len(labels) * TRAIN_FRACTION)
    holdout = predict(fit(features[:split], labels[:split], alpha), features[split:])
    parameters = fit(features, labels, alpha)
    ranks = np.corrcoef(rankdata(holdout), rankdata(labels[split:]))
    return {
        "target": TARGET,
        "features": FEATURES,
        **parameters,
        "alpha": alpha,
        "metrics": {
            "rows": len(labels),
            "r2_in_sample": float(r2_score(labels, predict(parameters, features))),
            "r2_out_of_sample": float(r2_score(labels[split:], holdout)),
            "ic_out_of_sample": float(ranks[0, 1]),
        },
    }


def write_model(model: dict[str, Any], directory: Path) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / "model.json"
    temporary = directory / ".model.json.tmp"
    temporary.write_text(json.dumps(model, indent=2))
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
    models = {}
    metadata = {}
    venue_directory = lake_root() / "features_10s" / f"venue={VENUE}"
    for path in sorted(venue_directory.glob(f"symbol=*/date={day}/data.parquet")):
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
            metadata[f"{symbol}/{key}"] = value
        metadata[f"{symbol}/path"] = str(model_path)
    metadata["coefficients"] = dg.MetadataValue.md(coefficients_markdown(models))
    return dg.MaterializeResult(metadata=metadata)
