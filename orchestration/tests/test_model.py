import json

import numpy as np
import pyarrow as pa
import pytest
from sklearn.linear_model import Ridge
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler
from tickplant_orchestration.model import FEATURES, TARGET, train, with_labels, write_model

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


def test_labels_join_exactly_sixty_seconds_ahead_and_drop_missing_windows() -> None:
    offsets = [0, 10, 20, 60, 80, 140]
    mids = [100.0, 200.0, 50.0, 110.0, 40.0, 60.0]
    labeled = with_labels(feature_table(offsets, mids))
    assert labeled.column("window_start").to_pylist() == [
        START,
        START + 20 * SECOND,
        START + 80 * SECOND,
    ]
    assert labeled.column(TARGET).to_pylist() == pytest.approx([0.1, -0.2, 0.5])


def test_labels_drop_rows_with_null_features() -> None:
    table = feature_table([0, 10, 60, 70], [100.0, 100.0, 101.0, 102.0])
    index = table.schema.get_field_index("return_5m")
    table = table.set_column(index, "return_5m", pa.array([None, 1.0, 1.0, 1.0], pa.float64()))
    labeled = with_labels(table)
    assert labeled.column("window_start").to_pylist() == [START + 10 * SECOND]


def test_saved_model_reproduces_sklearn_predictions(tmp_path) -> None:
    generator = np.random.default_rng(7)
    features = generator.normal(size=(1000, len(FEATURES))) * np.arange(1, len(FEATURES) + 1)
    features[:, 6] = 3.0
    labels = features @ generator.normal(size=len(FEATURES)) * 1e-4 + generator.normal(size=1000)
    path = write_model(train(features, labels, 1.0), tmp_path)
    model = json.loads(path.read_text())
    pipeline = make_pipeline(StandardScaler(), Ridge(alpha=1.0)).fit(features, labels)
    expected = pipeline.predict(features)
    predictions = []
    for row in features:
        prediction = model["intercept"]
        for index, value in enumerate(row):
            standardized = (value - model["means"][index]) / model["scales"][index]
            prediction += model["coefficients"][index] * standardized
        predictions.append(prediction)
    assert predictions == pytest.approx(expected.tolist())
    assert model["features"] == FEATURES
    assert model["scales"][6] == 1.0
    assert model["metrics"]["rows"] == 1000
    assert model["metrics"]["r2_in_sample"] > 0
