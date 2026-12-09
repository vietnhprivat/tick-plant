import datetime
from typing import Protocol

import polars as pl
from nautilus_trader.core.data import Data
from nautilus_trader.model.custom import customdataclass
from nautilus_trader.model.data import CustomData, DataType
from nautilus_trader.model.identifiers import ClientId, InstrumentId
from tickplant.model import Model, latest_model, load_model, predict

from tickplant_quant.lake import models_root, read_days

SIGNAL_CLIENT_ID = ClientId("SIGNALS")
SIGNAL_INTERVAL = "10s"
LOOKBACK = "-1m"
SIGNAL_DELAY = "15s"
SIGNAL_SCHEMA = {"ts": pl.Datetime("ns", "UTC"), "predicted_return": pl.Float64}
PREDICTION_SCHEMA = {"window_start": pl.Datetime("ns", "UTC"), "predicted_return": pl.Float64}


class SignalSource(Protocol):
    def __call__(
        self, symbol: str, start_date: datetime.date, end_date: datetime.date, /
    ) -> pl.DataFrame:
        """Return predicted returns for symbol over the UTC dates start_date..end_date.

        Columns: ts (datetime[ns, UTC]) and predicted_return (float). Each ts is when the
        signal becomes available and must be >= the recv_ts of every input it used. Flink
        features are stamped by exchange-time windows, so a model source stamps its signal at
        window_start + 10 s plus a safety lag, or at the feature row's arrival time.
        """
        ...


@customdataclass
class Signal(Data):
    instrument_id: InstrumentId
    predicted_return: float


def placeholder_mean_reversion_signal(
    symbol: str, start_date: datetime.date, end_date: datetime.date
) -> pl.DataFrame:
    quotes = read_days("quotes", symbol, start_date - datetime.timedelta(days=1), end_date)
    if quotes is None:
        return pl.DataFrame(schema=SIGNAL_SCHEMA)
    mids = quotes.select(
        ts=pl.col("recv_ts"),
        mid=(pl.col("bid").cast(pl.Float64) + pl.col("ask").cast(pl.Float64)) / 2,
    ).sort("ts")
    start = datetime.datetime.combine(start_date, datetime.time(), datetime.UTC)
    end = datetime.datetime.combine(
        end_date + datetime.timedelta(days=1), datetime.time(), datetime.UTC
    )
    grid = pl.datetime_range(
        start, end, SIGNAL_INTERVAL, closed="left", time_unit="ns", time_zone="UTC", eager=True
    )
    frame = grid.alias("ts").to_frame()
    frame = frame.join_asof(mids, on="ts", strategy="backward", tolerance=SIGNAL_INTERVAL)
    frame = frame.with_columns(lookback_ts=pl.col("ts").dt.offset_by(LOOKBACK)).sort("lookback_ts")
    previous = mids.rename({"ts": "previous_ts", "mid": "previous_mid"})
    frame = frame.join_asof(
        previous,
        left_on="lookback_ts",
        right_on="previous_ts",
        strategy="backward",
        tolerance=SIGNAL_INTERVAL,
    )
    frame = frame.select("ts", predicted_return=1 - pl.col("mid") / pl.col("previous_mid"))
    return frame.drop_nulls().sort("ts")


def model_for(symbol: str, day: datetime.date, model_date: datetime.date | None) -> Model | None:
    if model_date is None:
        return latest_model(models_root(), symbol, day)
    path = models_root() / f"symbol={symbol}" / f"date={model_date.isoformat()}" / "model.json"
    if not path.exists():
        raise LookupError(f"No {symbol} model trained on {model_date} under {models_root()}")
    return load_model(path)


def model_predictions(
    features: pl.DataFrame, symbol: str, model_date: datetime.date | None
) -> pl.DataFrame:
    """Predict each features_10s row with model_date's model, or when None with the newest
    model trained before the row's UTC date, the rule the live signal service uses. Rows the
    model cannot predict (a null or non-finite feature) are dropped."""
    models: dict[datetime.date, Model | None] = {}
    rows = []
    for values in features.sort("window_start").iter_rows(named=True):
        day = values["window_start"].date()
        if day not in models:
            models[day] = model_for(symbol, day, model_date)
        model = models[day]
        if model is None:
            continue
        predicted_return = predict(model, values)
        if predicted_return is None:
            continue
        rows.append((values["window_start"], predicted_return))
    return pl.DataFrame(rows, schema=PREDICTION_SCHEMA, orient="row")


def model_signal_source(model_date: datetime.date | None) -> SignalSource:
    """Ridge model signals from the lake's features_10s, stamped at window_start + 15 s.

    A feature row covers [window_start, window_start + 10 s), and live the Flink watermark
    holds the window until 5 s after its end before the row reaches the signal service. The
    extra 5 s gives the backtest the same timing as the live path, and keeps every signal at or
    after the recv_ts of the quotes and trades behind it. Day D's first signals come from
    windows that started on D - 1, so that day is read too.
    """

    def source(symbol: str, start_date: datetime.date, end_date: datetime.date) -> pl.DataFrame:
        features = read_days(
            "features_10s", symbol, start_date - datetime.timedelta(days=1), end_date
        )
        if features is None:
            return pl.DataFrame(schema=SIGNAL_SCHEMA)
        start = datetime.datetime.combine(start_date, datetime.time(), datetime.UTC)
        end = datetime.datetime.combine(
            end_date + datetime.timedelta(days=1), datetime.time(), datetime.UTC
        )
        predictions = model_predictions(features, symbol, model_date)
        signals = predictions.select(
            ts=pl.col("window_start").dt.offset_by(SIGNAL_DELAY),
            predicted_return="predicted_return",
        )
        return signals.filter(pl.col("ts") >= start, pl.col("ts") < end)

    return source


def to_signals(
    frame: pl.DataFrame, instrument_id: InstrumentId, latency_ns: int = 0
) -> list[CustomData]:
    data_type = DataType(Signal)
    signals = []
    rows = frame.select(pl.col("ts").dt.epoch("ns"), "predicted_return").iter_rows()
    for timestamp, predicted_return in rows:
        signal = Signal(
            ts_event=timestamp,
            ts_init=timestamp + latency_ns,
            instrument_id=instrument_id,
            predicted_return=predicted_return,
        )
        signals.append(CustomData(data_type, signal))
    return signals
