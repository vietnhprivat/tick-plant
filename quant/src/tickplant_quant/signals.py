import datetime
from typing import Protocol

import polars as pl
from nautilus_trader.core.data import Data
from nautilus_trader.model.custom import customdataclass
from nautilus_trader.model.data import CustomData, DataType
from nautilus_trader.model.identifiers import ClientId, InstrumentId

from tickplant_quant.lake import read_days

SIGNAL_CLIENT_ID = ClientId("SIGNALS")
SIGNAL_INTERVAL = "10s"
LOOKBACK = "-1m"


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
        return pl.DataFrame(schema={"ts": pl.Datetime("ns", "UTC"), "predicted_return": pl.Float64})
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
