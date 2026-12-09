import argparse
import datetime
import math
import time
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path

import polars as pl
from nautilus_trader.backtest.engine import BacktestEngine
from nautilus_trader.backtest.models import FillModel, MakerTakerFeeModel
from nautilus_trader.cache.cache import Cache
from nautilus_trader.config import BacktestEngineConfig, LoggingConfig
from nautilus_trader.model.book import OrderBook
from nautilus_trader.model.data import BookOrder, QuoteTick, TradeTick
from nautilus_trader.model.enums import (
    AccountType,
    BookType,
    CurrencyType,
    OmsType,
    OrderSide,
    OrderStatus,
)
from nautilus_trader.model.events import OrderFilled
from nautilus_trader.model.identifiers import ClientOrderId
from nautilus_trader.model.instruments import Instrument
from nautilus_trader.model.objects import Currency, Money, Price, Quantity
from nautilus_trader.model.orders import Order
from nautilus_trader.model.position import Position
from tickplant.timing import COINBASE_TAKER_FEE, DEFAULT_THRESHOLD

from tickplant_quant.catalog import (
    DAY_NANOSECONDS,
    VENUE,
    build_catalog,
    catalog_root,
    day_start_nanoseconds,
    instrument_id,
    with_taker_fee,
)
from tickplant_quant.signals import (
    SIGNAL_CLIENT_ID,
    SignalSource,
    model_signal_source,
    placeholder_mean_reversion_signal,
    to_signals,
)
from tickplant_quant.strategy import ThresholdStrategy, ThresholdStrategyConfig

STARTING_BALANCE = 1_000
UNLIMITED_SIZE = 1_000_000
MINUTES_PER_YEAR = 365 * 24 * 60
MINIMUM_TRADES_FOR_CI = 30
PRECISE_USD = Currency("USD", 8, 840, "United States dollar", CurrencyType.FIAT)
EQUITY_SCHEMA = {
    "ts": pl.Int64,
    "instrument_id": pl.String,
    "position": pl.Float64,
    "pnl": pl.Float64,
    "active": pl.Boolean,
}

Currency.register(PRECISE_USD, overwrite=True)


class LastTradeFillModel(FillModel):
    """Fills every order in full at the instrument's last trade price, as the paper trader
    does, instead of against the quotes or the trade's size."""

    def __init__(self, cache: Cache) -> None:
        super().__init__()
        self.cache = cache

    def get_orderbook_for_fill_simulation(
        self, instrument: Instrument, order: Order, best_bid: Price, best_ask: Price
    ) -> OrderBook | None:
        trade = self.cache.trade_tick(instrument.id)
        if trade is None:
            return None
        book = OrderBook(instrument.id, BookType.L2_MBP)
        size = Quantity(UNLIMITED_SIZE, instrument.size_precision)
        book.add(BookOrder(OrderSide.BUY, trade.price, size, 1), 0, 0)
        book.add(BookOrder(OrderSide.SELL, trade.price, size, 2), 0, 0)
        return book


@dataclass
class BacktestResult:
    fills: pl.DataFrame
    positions: pl.DataFrame
    equity: pl.DataFrame
    stats: dict[str, float | int | None]


def to_datetime(column: str) -> pl.Expr:
    return pl.from_epoch(column, time_unit="ns").dt.replace_time_zone("UTC")


def fill_rows(engine: BacktestEngine, trade_times: dict[ClientOrderId, int]) -> pl.DataFrame:
    """Fills stamped with the exchange time of the trade each order was placed on."""
    rows = []
    for order in engine.cache.orders():
        for event in order.events:
            if not isinstance(event, OrderFilled):
                continue
            rows.append(
                {
                    "ts": trade_times[order.client_order_id],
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
    commission = 0.0
    for money in position.commissions():
        commission += money.as_double()
    return {
        "instrument_id": position.instrument_id.value,
        "direction": "long" if position.entry == OrderSide.BUY else "short",
        "quantity": position.peak_qty.as_double(),
        "entry_price": position.avg_px_open,
        "exit_price": position.avg_px_close,
        "opened": position.ts_opened,
        "closed": position.ts_closed if position.is_closed else None,
        "realized_pnl": realized_pnl,
        "commission": commission,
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
        "commission": pl.Float64,
        "return": pl.Float64,
        "is_open": pl.Boolean,
    }
    frame = pl.DataFrame(rows, schema=schema, orient="row")
    return frame.sort("opened").with_columns(
        opened=to_datetime("opened"), closed=to_datetime("closed")
    )


def sharpe_ratio(equity: pl.DataFrame) -> float:
    """Annualised Sharpe of 1-minute changes in total PnL.

    Only changes between two consecutive active minutes count (a quote arrived in the
    preceding minute), so idle time before the data, gaps and days without data are left
    out, as is the partial final row recorded on stop. Annualised over a 24/7 year of
    525,600 minutes.
    """
    total = equity.group_by("ts").agg(pl.col("pnl").sum(), pl.col("active").any()).sort("ts")
    total = total.with_columns(change=pl.col("pnl").diff())
    changes = total.filter(pl.col("active") & pl.col("active").shift(1))["change"].to_numpy()
    if len(changes) < 2:
        return math.nan
    deviation = changes.std(ddof=1)
    if deviation == 0:
        return math.nan
    return float(changes.mean() / deviation * math.sqrt(MINUTES_PER_YEAR))


def summary(
    fills: pl.DataFrame, positions: pl.DataFrame, equity: pl.DataFrame
) -> dict[str, float | int | None]:
    closed = positions.filter(~pl.col("is_open"))
    returns = closed["return"].to_numpy()
    count = len(returns)
    mean = float(returns.mean()) if count else math.nan
    deviation = float(returns.std(ddof=1)) if count > 1 else math.nan
    ci_low = None
    ci_high = None
    if count >= MINIMUM_TRADES_FOR_CI:
        margin = 1.96 * deviation / math.sqrt(count)
        ci_low = mean - margin
        ci_high = mean + margin
    wins = int((returns > 0).sum())
    losses = int((returns < 0).sum())
    total = equity.group_by("ts").agg(pl.col("pnl").sum()).sort("ts")["pnl"]
    return {
        "total_pnl": float(total[-1]) if total.len() else 0.0,
        "realized_pnl": float(closed["realized_pnl"].sum()),
        "commissions": float(fills["commission"].sum()),
        "fills": fills.height,
        "traded_notional": float(fills["notional"].sum()),
        "round_trips": count,
        "mean_trade_return": mean,
        "std_trade_return": deviation,
        "mean_trade_return_ci_low": ci_low,
        "mean_trade_return_ci_high": ci_high,
        "hit_rate": wins / (wins + losses) if wins + losses else math.nan,
        "active_minutes": equity.filter(pl.col("active"))["ts"].n_unique(),
        "sharpe_annualized": sharpe_ratio(equity),
    }


def collect_results(engine: BacktestEngine, strategy: ThresholdStrategy) -> BacktestResult:
    fills = fill_rows(engine, strategy.trade_times)
    positions = position_rows(engine)
    equity = pl.DataFrame(strategy.equity_rows, schema=EQUITY_SCHEMA)
    equity = equity.with_columns(ts=to_datetime("ts"))
    orders = engine.cache.orders()
    orders_filled = 0
    for order in orders:
        if order.status == OrderStatus.FILLED:
            orders_filled += 1
    stats = summary(fills, positions, equity)
    stats["orders"] = len(orders)
    stats["orders_filled"] = orders_filled
    stats["sub_minimum_orders"] = strategy.sub_minimum_orders
    stats["minimum_size_instruments"] = len(strategy.minimum_size_instruments)
    return BacktestResult(fills=fills, positions=positions, equity=equity, stats=stats)


def run_backtest(
    start_date: datetime.date,
    end_date: datetime.date,
    symbols: list[str],
    signal_source: SignalSource = placeholder_mean_reversion_signal,
    threshold: float = DEFAULT_THRESHOLD,
    fees: bool = False,
    catalog_directory: Path | None = None,
) -> BacktestResult:
    """Run ThresholdStrategy over the lake's quotes and trades for start_date..end_date.

    Orders fill at the first trade at or after each signal's ts, as in the paper trader. The
    backtest assumes the signal was emitted on time, while live also waits for a late emission
    or skips it.
    """
    started = time.monotonic()
    directory = catalog_root() if catalog_directory is None else catalog_directory.resolve()
    catalog = build_catalog(start_date, end_date, symbols, directory)
    start = day_start_nanoseconds(start_date)
    end = day_start_nanoseconds(end_date) + DAY_NANOSECONDS - 1
    taker_fee = COINBASE_TAKER_FEE if fees else Decimal(0)
    engine = BacktestEngine(config=BacktestEngineConfig(logging=LoggingConfig(log_level="ERROR")))
    try:
        engine.add_venue(
            venue=VENUE,
            oms_type=OmsType.NETTING,
            account_type=AccountType.MARGIN,
            base_currency=PRECISE_USD,
            starting_balances=[Money(STARTING_BALANCE, PRECISE_USD)],
            fee_model=MakerTakerFeeModel(),
            fill_model=LastTradeFillModel(engine.cache),
            book_type=BookType.L1_MBP,
        )
        instrument_ids = []
        for symbol in symbols:
            identifier = instrument_id(symbol)
            instrument_ids.append(identifier)
            instrument = catalog.instruments(instrument_ids=[identifier.value])[0]
            engine.add_instrument(with_taker_fee(instrument, taker_fee))
            for data_class in [QuoteTick, TradeTick]:
                data = catalog.query(
                    data_class, identifiers=[identifier.value], start=start, end=end
                )
                if not data:
                    continue
                engine.add_data(data, sort=False)
            frame = signal_source(symbol, start_date, end_date)
            signals = to_signals(frame, identifier)
            if not signals:
                continue
            engine.add_data(signals, client_id=SIGNAL_CLIENT_ID, sort=False)
        engine.sort_data()
        strategy = ThresholdStrategy(
            ThresholdStrategyConfig(instrument_ids=instrument_ids, threshold=threshold)
        )
        engine.add_strategy(strategy)
        engine.run(start=start, end=end)
        result = collect_results(engine, strategy)
    finally:
        engine.dispose()
    result.stats["runtime_seconds"] = time.monotonic() - started
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the threshold strategy backtest")
    parser.add_argument("--start", type=datetime.date.fromisoformat, required=True)
    parser.add_argument("--end", type=datetime.date.fromisoformat, required=True)
    parser.add_argument("--symbols", nargs="+", default=["BTC-USD", "ETH-USD"])
    parser.add_argument("--threshold", type=float, default=DEFAULT_THRESHOLD)
    parser.add_argument("--fees", action="store_true")
    parser.add_argument("--catalog", type=Path)
    parser.add_argument("--model-date", type=datetime.date.fromisoformat)
    parser.add_argument("--placeholder", action="store_true")
    arguments = parser.parse_args()
    if arguments.placeholder and arguments.model_date:
        parser.error("--model-date does not apply to --placeholder")
    signal_source = model_signal_source(arguments.model_date)
    if arguments.placeholder:
        signal_source = placeholder_mean_reversion_signal
    result = run_backtest(
        arguments.start,
        arguments.end,
        arguments.symbols,
        signal_source=signal_source,
        threshold=arguments.threshold,
        fees=arguments.fees,
        catalog_directory=arguments.catalog,
    )
    print(result.fills)
    print(result.positions)
    for name, value in result.stats.items():
        print(f"{name}: {value}")


if __name__ == "__main__":
    main()
