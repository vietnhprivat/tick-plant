import argparse
import datetime
import math
import time
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path

import numpy as np
import polars as pl
from nautilus_trader.backtest.engine import BacktestEngine
from nautilus_trader.backtest.models import MakerTakerFeeModel
from nautilus_trader.config import BacktestEngineConfig, LoggingConfig
from nautilus_trader.model.data import QuoteTick, TradeTick
from nautilus_trader.model.enums import (
    AccountType,
    BookType,
    CurrencyType,
    OmsType,
    OrderSide,
    OrderStatus,
)
from nautilus_trader.model.events import OrderFilled
from nautilus_trader.model.objects import Currency, Money
from nautilus_trader.model.position import Position

from tickplant_quant.catalog import (
    DAY_NANOSECONDS,
    DEFAULT_CATALOG_DIRECTORY,
    VENUE,
    build_catalog,
    day_start_nanoseconds,
    instrument_id,
    with_taker_fee,
)
from tickplant_quant.signals import (
    SIGNAL_CLIENT_ID,
    SignalSource,
    placeholder_mean_reversion_signal,
    to_signals,
)
from tickplant_quant.strategy import ThresholdStrategy, ThresholdStrategyConfig

COINBASE_TAKER_FEE = Decimal("0.006")
STARTING_BALANCE = 1_000
MINUTES_PER_YEAR = 365 * 24 * 60
PRECISE_USD = Currency("USD", 8, 840, "United States dollar", CurrencyType.FIAT)


@dataclass
class BacktestResult:
    fills: pl.DataFrame
    positions: pl.DataFrame
    equity: pl.DataFrame
    stats: dict[str, float | int]


def to_datetime(column: str) -> pl.Expr:
    return pl.from_epoch(column, time_unit="ns").dt.replace_time_zone("UTC")


def fill_rows(engine: BacktestEngine) -> pl.DataFrame:
    rows = []
    for order in engine.cache.orders():
        for event in order.events:
            if not isinstance(event, OrderFilled):
                continue
            rows.append(
                {
                    "ts": event.ts_event,
                    "instrument_id": event.instrument_id.value,
                    "side": "buy" if event.order_side == OrderSide.BUY else "sell",
                    "quantity": event.last_qty.as_double(),
                    "price": event.last_px.as_double(),
                    "notional": event.last_qty.as_double() * event.last_px.as_double(),
                    "commission": event.commission.as_double(),
                }
            )
    schema = {
        "ts": pl.Int64,
        "instrument_id": pl.String,
        "side": pl.String,
        "quantity": pl.Float64,
        "price": pl.Float64,
        "notional": pl.Float64,
        "commission": pl.Float64,
    }
    frame = pl.DataFrame(rows, schema=schema, orient="row")
    return frame.sort("ts").with_columns(ts=to_datetime("ts"))


def position_row(position: Position) -> dict:
    entry_notional = position.peak_qty.as_double() * position.avg_px_open
    realized_pnl = position.realized_pnl.as_double() if position.realized_pnl else 0.0
    return {
        "instrument_id": position.instrument_id.value,
        "direction": "long" if position.entry == OrderSide.BUY else "short",
        "quantity": position.peak_qty.as_double(),
        "entry_price": position.avg_px_open,
        "exit_price": position.avg_px_close,
        "opened": position.ts_opened,
        "closed": position.ts_closed if position.is_closed else None,
        "realized_pnl": realized_pnl,
        "return": realized_pnl / entry_notional,
        "is_open": position.is_open,
    }


def position_rows(engine: BacktestEngine) -> pl.DataFrame:
    rows = []
    for position in engine.cache.position_snapshots():
        rows.append(position_row(position))
    for position in engine.cache.positions():
        if position.peak_qty.as_double() == 0:
            continue
        rows.append(position_row(position))
    schema = {
        "instrument_id": pl.String,
        "direction": pl.String,
        "quantity": pl.Float64,
        "entry_price": pl.Float64,
        "exit_price": pl.Float64,
        "opened": pl.Int64,
        "closed": pl.Int64,
        "realized_pnl": pl.Float64,
        "return": pl.Float64,
        "is_open": pl.Boolean,
    }
    frame = pl.DataFrame(rows, schema=schema, orient="row")
    return frame.sort("opened").with_columns(
        opened=to_datetime("opened"), closed=to_datetime("closed")
    )


def summary(
    fills: pl.DataFrame, positions: pl.DataFrame, equity: pl.DataFrame
) -> dict[str, float | int]:
    closed = positions.filter(~pl.col("is_open"))
    returns = closed["return"].to_numpy()
    count = len(returns)
    mean = float(returns.mean()) if count else math.nan
    deviation = float(returns.std(ddof=1)) if count > 1 else math.nan
    margin = 1.96 * deviation / math.sqrt(count) if count > 1 else math.nan
    total = equity.group_by("ts").agg(pl.col("pnl").sum()).sort("ts")["pnl"].to_numpy()
    changes = np.diff(total)
    sharpe = math.nan
    if len(changes) > 1 and changes.std(ddof=1) > 0:
        sharpe = float(changes.mean() / changes.std(ddof=1) * math.sqrt(MINUTES_PER_YEAR))
    return {
        "total_pnl": float(total[-1]) if len(total) else 0.0,
        "realized_pnl": float(closed["realized_pnl"].sum()),
        "commissions": float(fills["commission"].sum()),
        "fills": fills.height,
        "traded_notional": float(fills["notional"].sum()),
        "round_trips": count,
        "mean_trade_return": mean,
        "std_trade_return": deviation,
        "mean_trade_return_ci_low": mean - margin,
        "mean_trade_return_ci_high": mean + margin,
        "hit_rate": float((returns > 0).mean()) if count else math.nan,
        "sharpe_annualized": sharpe,
    }


def run_backtest(
    start_date: datetime.date,
    end_date: datetime.date,
    symbols: list[str],
    signal_source: SignalSource = placeholder_mean_reversion_signal,
    threshold: float = 0.0005,
    fees: bool = False,
    trades: bool = False,
    catalog_directory: Path = DEFAULT_CATALOG_DIRECTORY,
) -> BacktestResult:
    started = time.monotonic()
    Currency.register(PRECISE_USD, overwrite=True)
    catalog = build_catalog(start_date, end_date, symbols, catalog_directory)
    start = day_start_nanoseconds(start_date)
    end = day_start_nanoseconds(end_date) + DAY_NANOSECONDS - 1
    taker_fee = COINBASE_TAKER_FEE if fees else Decimal(0)
    engine = BacktestEngine(config=BacktestEngineConfig(logging=LoggingConfig(log_level="ERROR")))
    engine.add_venue(
        venue=VENUE,
        oms_type=OmsType.NETTING,
        account_type=AccountType.MARGIN,
        base_currency=PRECISE_USD,
        starting_balances=[Money(STARTING_BALANCE, PRECISE_USD)],
        fee_model=MakerTakerFeeModel(),
        book_type=BookType.L1_MBP,
    )
    instrument_ids = []
    data_classes = [QuoteTick, TradeTick] if trades else [QuoteTick]
    for symbol in symbols:
        identifier = instrument_id(symbol)
        instrument = catalog.instruments(instrument_ids=[identifier.value])[0]
        engine.add_instrument(with_taker_fee(instrument, taker_fee))
        for data_class in data_classes:
            data = catalog.query(data_class, identifiers=[identifier.value], start=start, end=end)
            if data:
                engine.add_data(data, sort=False)
        signals = to_signals(signal_source(symbol, start_date, end_date), identifier)
        if signals:
            engine.add_data(signals, client_id=SIGNAL_CLIENT_ID, sort=False)
        instrument_ids.append(identifier)
    engine.sort_data()
    strategy = ThresholdStrategy(
        ThresholdStrategyConfig(instrument_ids=instrument_ids, threshold=threshold)
    )
    engine.add_strategy(strategy)
    engine.run(start=start, end=end)
    fills = fill_rows(engine)
    positions = position_rows(engine)
    equity_schema = {
        "ts": pl.Int64,
        "instrument_id": pl.String,
        "position": pl.Float64,
        "pnl": pl.Float64,
    }
    equity = pl.DataFrame(strategy.equity_rows, schema=equity_schema)
    equity = equity.with_columns(ts=to_datetime("ts"))
    orders = engine.cache.orders()
    orders_filled = 0
    for order in orders:
        if order.status == OrderStatus.FILLED:
            orders_filled += 1
    engine.dispose()
    stats = summary(fills, positions, equity)
    stats["orders"] = len(orders)
    stats["orders_filled"] = orders_filled
    stats["minimum_size_instruments"] = len(strategy.minimum_size_instruments)
    stats["runtime_seconds"] = time.monotonic() - started
    return BacktestResult(fills=fills, positions=positions, equity=equity, stats=stats)


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the threshold strategy backtest")
    parser.add_argument("--start", type=datetime.date.fromisoformat, required=True)
    parser.add_argument("--end", type=datetime.date.fromisoformat, required=True)
    parser.add_argument("--symbols", nargs="+", default=["BTC-USD", "ETH-USD"])
    parser.add_argument("--threshold", type=float, default=0.0005)
    parser.add_argument("--fees", action="store_true")
    parser.add_argument("--trades", action="store_true")
    parser.add_argument("--catalog", type=Path, default=DEFAULT_CATALOG_DIRECTORY)
    arguments = parser.parse_args()
    result = run_backtest(
        arguments.start,
        arguments.end,
        arguments.symbols,
        threshold=arguments.threshold,
        fees=arguments.fees,
        trades=arguments.trades,
        catalog_directory=arguments.catalog,
    )
    print(result.fills)
    print(result.positions)
    for name, value in result.stats.items():
        print(f"{name}: {value}")


if __name__ == "__main__":
    main()
