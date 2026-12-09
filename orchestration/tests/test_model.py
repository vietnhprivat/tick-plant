import json

import numpy as np
import pyarrow as pa
import pytest
from sklearn.compose import ColumnTransformer
from sklearn.linear_model import Ridge
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import FunctionTransformer, StandardScaler
from tickplant_orchestration import model as model_module
from tickplant_orchestration.model import (
    FEATURES,
    PURGE_ROWS,
    TARGET,
    to_arrays,
    train,
    with_labels,
    write_model,
)

SECOND = 1_000_000_000
START = 1_796_688_000 * SECOND


def feature_table(offsets: list[int], mids: list[float]) -> pa.Table:
    columns = {
        "venue": ["coinbase"] * len(offsets),
        "symbol": ["BTC-USD"] * len(offsets),
        "window_start": pa.array(
            [START + offset * SECOND for offset in offsets], pa.timestamp("ns")
        ),
        "mid": mids,
    }
    for name in FEATURES:
        columns[name] = [1.0] * len(offsets)
    return pa.table(columns)


def test_labels_run_from_the_row_10_seconds_on_to_the_row_70_seconds_on() -> None:
    offsets = [0, 10, 20, 30, 70, 80, 90]
    mids = [1.0, 100.0, 200.0, 200.0, 110.0, 0.0, 50.0]
    labeled = with_labels(feature_table(offsets, mids))
    assert labeled.column("window_start").to_pylist() == [START, START + 20 * SECOND]
    assert labeled.column(TARGET).to_pylist() == pytest.approx([0.1, -0.75])


def test_labels_drop_null_infinite_and_nonpositive_mid_rows() -> None:
    mids = [100.0, 100.0, 100.0, 100.0, 100.0, 101.0, 0.0, 102.0, 103.0]
    table = feature_table([0, 10, 20, 30, 40, 70, 80, 90, 100], mids)
    index = table.schema.get_field_index("return_5m")
    values = [None, 1.0, float("inf"), 1.0, 1.0, 1.0, 1.0, 1.0, 1.0]
    labeled = with_labels(table.set_column(index, "return_5m", pa.array(values, pa.float64())))
    assert labeled.column("window_start").to_pylist() == [START + 30 * SECOND]
    assert labeled.column(TARGET).to_pylist() == pytest.approx([103.0 / 100.0 - 1])


def labeled_table(rows: int) -> pa.Table:
    generator = np.random.default_rng(7)
    columns = {}
    for name in FEATURES:
        columns[name] = generator.normal(size=rows)
    columns["trade_count"] = generator.poisson(5, size=rows).astype(float)
    columns["volume"] = generator.exponential(2.0, size=rows)
    columns["vwap_distance"] = np.zeros(rows)
    signal = columns["return_1m"] + np.log1p(columns["volume"])
    columns[TARGET] = signal * 1e-4 + generator.normal(size=rows) * 1e-4
    return pa.table(columns)


def test_saved_model_with_transforms_reproduces_sklearn_predictions(tmp_path) -> None:
    labeled = labeled_table(1000)
    features, labels = to_arrays(labeled)
    path = write_model(train(features, labels, 1.0), tmp_path)
    model = json.loads(path.read_text())
    raw_columns = []
    for name in FEATURES:
        raw_columns.append(labeled.column(name).to_numpy())
    raw = np.column_stack(raw_columns)
    log_columns = [FEATURES.index("trade_count"), FEATURES.index("volume")]
    transformer = ColumnTransformer(
        [("log1p", FunctionTransformer(np.log1p), log_columns)], remainder="passthrough"
    )
    pipeline = make_pipeline(transformer, StandardScaler(), Ridge(alpha=1.0)).fit(raw, labels)
    predictions = []
    for row in raw:
        prediction = model["intercept"]
        for index, name in enumerate(model["features"]):
            value = row[index]
            if model["transforms"].get(name) == "log1p":
                value = np.log1p(value)
            standardized = (value - model["means"][index]) / model["scales"][index]
            prediction += model["coefficients"][index] * standardized
        predictions.append(prediction)
    assert predictions == pytest.approx(pipeline.predict(raw).tolist())
    assert model["transforms"] == {"trade_count": "log1p", "volume": "log1p"}
    assert model["scales"][FEATURES.index("vwap_distance")] == 1.0
    assert model["metrics"]["rows"] == 1000
    assert model["metrics"]["r2_in_sample"] > 0


def test_holdout_model_is_purged_before_the_split(monkeypatch) -> None:
    fitted_rows = []
    original_fit = model_module.fit

    def recording_fit(features, labels, alpha):
        fitted_rows.append(len(labels))
        return original_fit(features, labels, alpha)

    monkeypatch.setattr(model_module, "fit", recording_fit)
    features, labels = to_arrays(labeled_table(1000))
    train(features, labels, 1.0)
    assert PURGE_ROWS == 7
    assert fitted_rows == [800 - PURGE_ROWS, 1000]


@pytest.mark.filterwarnings("ignore::scipy.stats.ConstantInputWarning")
def test_constant_holdout_predictions_store_no_ic(tmp_path) -> None:
    features = np.ones((1000, len(FEATURES)))
    labels = np.random.default_rng(7).normal(size=1000)
    path = write_model(train(features, labels, 1.0), tmp_path)
    model = json.loads(path.read_text())
    assert model["metrics"]["ic_out_of_sample"] is None
