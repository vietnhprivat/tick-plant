import datetime
import json
from dataclasses import asdict
from pathlib import Path

import polars as pl
import pytest
from tickplant.models import Feature, Signal, Trade
from tickplant.paper.main import PaperTrader
from tickplant.signals.main import SIGNAL_NAME, ModelCache, signal_time, to_signal
from tickplant.timing import DEFAULT_THRESHOLD, SECOND_NS
from tickplant_quant.backtest import run_backtest
from tickplant_quant.lake import lake_path, lake_root
from tickplant_quant.signals import model_signal_source

SYMBOL = "BTC-USD"
DAY = datetime.date(2026, 12, 9)
FIRST_WINDOW = datetime.datetime(2026, 12, 9, 0, 58, tzinfo=datetime.UTC)
WINDOWS = 25
EMISSION_LAG_NS = 16 * SECOND_NS
RETURNS = [0.001, 0.001, -0.001, 0.0, -0.001, 0.001, 0.0001]
METADATA = {
    "product_id": SYMBOL,
    "base_currency_id": "BTC",
    "quote_currency_id": "USD",
    "price_increment": "0.01",
    "base_increment": "0.00000001",
    "base_min_size": "0.00000001",
    "base_max_size": "3400",
    "quote_min_size": "1",
}


def epoch_ns(moment: datetime.datetime) -> int:
    return int(moment.timestamp()) * SECOND_NS


def to_datetime(timestamp: int) -> datetime.datetime:
    return datetime.datetime.fromtimestamp(timestamp // SECOND_NS, datetime.UTC)


def write_model(models_root: Path, trained_on: str, coefficient: float) -> None:
    directory = models_root / f"symbol={SYMBOL}" / f"date={trained_on}"
    directory.mkdir(parents=True)
    model = {
        "venue": "coinbase",
        "symbol": SYMBOL,
        "trained_on": trained_on,
        "target": "mid_return_60s",
        "features": ["return_1m"],
        "means": [0.0],
        "scales": [1.0],
        "coefficients": [coefficient],
        "intercept": 0.0,
        "alpha": 1.0,
        "metrics": {},
        "created_at": f"{trained_on}T00:30:00+00:00",
    }
    (directory / "model.json").write_text(json.dumps(model))


def write_lake(table: str, frame: pl.DataFrame) -> None:
    path = lake_path(table, SYMBOL, DAY)
    path.parent.mkdir(parents=True)
    frame.write_parquet(path)


def build_features() -> list[Feature]:
    features = []
    for index in range(WINDOWS):
        window_start = FIRST_WINDOW + datetime.timedelta(seconds=10 * index)
        features.append(
            Feature(
                venue="coinbase",
                symbol=SYMBOL,
                window_start=epoch_ns(window_start),
                mid=100.0,
                return_10s=0.0,
                return_1m=RETURNS[index % len(RETURNS)],
                return_5m=0.0,
                volatility_1m=0.0,
                spread_bps=2.0,
                size_imbalance=0.0,
                quote_count=10,
                trade_count=10,
                volume=1.0,
                trade_imbalance=0.0,
                vwap_distance=0.0,
            )
        )
    return features


def build_trades() -> list[Trade]:
    trades = []
    start = epoch_ns(FIRST_WINDOW)
    for second in range(10 * WINDOWS + 30):
        timestamp = start + second * SECOND_NS
        trades.append(Trade("coinbase", SYMBOL, str(second), "100", "0.1", "buy", timestamp, 0))
    return trades


def write_market(features: list[Feature], trades: list[Trade]) -> None:
    rows = []
    for feature in features:
        row = asdict(feature)
        row["window_start"] = to_datetime(feature.window_start)
        rows.append(row)
    write_lake("features_10s", pl.DataFrame(rows))
    times = []
    for trade in trades:
        times.append(to_datetime(trade.exchange_ts))
    quotes = pl.DataFrame(
        {
            "bid": [99.99] * len(times),
            "ask": [100.01] * len(times),
            "bid_size": [1.0] * len(times),
            "ask_size": [1.0] * len(times),
            "exchange_ts": times,
            "recv_ts": times,
        }
    )
    write_lake("quotes", quotes)
    instruments = lake_root() / "instruments" / "venue=coinbase" / f"date={DAY}"
    instruments.mkdir(parents=True)
    pl.DataFrame([METADATA]).write_parquet(instruments / "data.parquet")


def live_run(
    models_root: Path, features: list[Feature], trades: list[Trade]
) -> tuple[list[Signal], list[tuple[int, str]]]:
    models = ModelCache(models_root)
    events: list[tuple[int, Signal | Trade]] = []
    signals = []
    for feature in features:
        model = models.get(SYMBOL, signal_time(feature.window_start))
        assert model is not None
        emitted_ts = feature.window_start + EMISSION_LAG_NS
        signal = to_signal(feature, model, emitted_ts)
        signals.append(signal)
        events.append((emitted_ts, signal))
    for trade in trades:
        events.append((trade.exchange_ts, trade))
    events.sort(key=lambda event: event[0])
    paper = PaperTrader(SIGNAL_NAME, DEFAULT_THRESHOLD, {})
    fills = []
    for _, item in events:
        new_fills = paper.on_signal(item) if isinstance(item, Signal) else paper.on_trade(item)
        for fill in new_fills:
            fills.append((fill.fill_ts, fill.side))
    return signals, fills


def test_paper_trader_and_backtest_choose_the_same_models_fill_times_and_sides(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    models_root = tmp_path / "models"
    monkeypatch.setenv("LAKE_ROOT", str(tmp_path / "lake"))
    monkeypatch.setenv("MODELS_ROOT", str(models_root))
    write_model(models_root, "2026-12-07", 1.0)
    write_model(models_root, "2026-12-08", -1.0)
    features = build_features()
    trades = build_trades()
    write_market(features, trades)

    signals, paper_fills = live_run(models_root, features, trades)
    backtest_signals = model_signal_source(None)(SYMBOL, DAY, DAY)
    result = run_backtest(
        DAY,
        DAY,
        [SYMBOL],
        signal_source=model_signal_source(None),
        catalog_directory=tmp_path / "catalog",
    )

    model_dates = []
    expected = []
    for signal in signals:
        model_dates.append(signal.model_date)
        expected.append((signal_time(signal.window_start), signal.predicted_return))
    assert model_dates == ["2026-12-07"] * 10 + ["2026-12-08"] * 15
    assert backtest_signals.rows() == expected
    backtest_fills = []
    for timestamp, side in result.fills.select("ts", "side").iter_rows():
        backtest_fills.append((epoch_ns(timestamp), side))
    assert len(paper_fills) > 5
    assert backtest_fills == paper_fills
