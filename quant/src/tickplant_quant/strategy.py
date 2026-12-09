import datetime
from collections import deque
from decimal import ROUND_CEILING, Decimal
from typing import NamedTuple

from nautilus_trader.common.events import TimeEvent
from nautilus_trader.config import StrategyConfig
from nautilus_trader.core.data import Data
from nautilus_trader.model.data import DataType, TradeTick
from nautilus_trader.model.enums import OrderSide
from nautilus_trader.model.identifiers import ClientOrderId, InstrumentId
from nautilus_trader.trading.strategy import Strategy
from tickplant.timing import target_direction

from tickplant_quant.signals import SIGNAL_CLIENT_ID, Signal


class PendingSignal(NamedTuple):
    ts: int
    direction: int


class ThresholdStrategyConfig(StrategyConfig, frozen=True):
    instrument_ids: list[InstrumentId]
    threshold: float
    notional: Decimal = Decimal(1)
    equity_interval_seconds: int = 60


def position_direction(quantity: Decimal) -> int:
    if quantity > 0:
        return 1
    if quantity < 0:
        return -1
    return 0


def target_quantity(
    notional: Decimal, price: Decimal, size_increment: Decimal, minimum_quantity: Decimal
) -> Decimal:
    steps = (notional / price / size_increment).to_integral_value(rounding=ROUND_CEILING)
    return max(steps * size_increment, minimum_quantity)


class ThresholdStrategy(Strategy):
    """Trades towards each signal's target direction at the first trade at or after the signal's
    ts, at that trade's price, as the paper trader does. When several signals are ready at one
    trade, only the latest counts."""

    def __init__(self, config: ThresholdStrategyConfig) -> None:
        super().__init__(config)
        self.threshold = config.threshold
        self.notional = config.notional
        self.instrument_ids = config.instrument_ids
        self.equity_interval_seconds = config.equity_interval_seconds
        self.equity_rows: list[dict] = []
        self.minimum_size_instruments: set[InstrumentId] = set()
        self.sub_minimum_orders = 0
        self.pending: dict[InstrumentId, deque[PendingSignal]] = {}
        self.trade_times: dict[ClientOrderId, int] = {}

    def on_start(self) -> None:
        for instrument_id in self.instrument_ids:
            self.pending[instrument_id] = deque()
            self.subscribe_data(
                DataType(Signal), client_id=SIGNAL_CLIENT_ID, instrument_id=instrument_id
            )
            self.subscribe_trade_ticks(instrument_id)
        interval = datetime.timedelta(seconds=self.equity_interval_seconds)
        self.clock.set_timer("equity", interval, callback=self.record_equity)

    def on_stop(self) -> None:
        self.record_equity(None)

    def on_data(self, data: Data) -> None:
        if not isinstance(data, Signal):
            return
        direction = target_direction(data.predicted_return, self.threshold)
        self.pending[data.instrument_id].append(PendingSignal(data.ts_event, direction))

    def on_trade_tick(self, tick: TradeTick) -> None:
        pending = self.pending[tick.instrument_id]
        signal = None
        while pending and pending[0].ts <= tick.ts_event:
            signal = pending.popleft()
        if signal is None:
            return
        self.trade_towards(tick, signal.direction)

    def trade_towards(self, tick: TradeTick, direction: int) -> None:
        """Order towards direction at the trade; trade_times keeps its exchange time per order."""
        instrument_id = tick.instrument_id
        price = tick.price.as_decimal()
        current = self.portfolio.net_position(instrument_id)
        current_direction = position_direction(current)
        if direction == current_direction:
            return
        if self.cache.orders_inflight_count(instrument_id=instrument_id) > 0:
            return
        instrument = self.cache.instrument(instrument_id)
        if instrument is None:
            return
        buying = direction > current_direction
        quantity = abs(current)
        if direction != 0:
            minimum = (
                instrument.min_quantity.as_decimal() if instrument.min_quantity else Decimal(0)
            )
            entry = target_quantity(
                self.notional, price, instrument.size_increment.as_decimal(), minimum
            )
            if entry == minimum:
                self.minimum_size_instruments.add(instrument_id)
            quantity += entry
        if instrument.min_notional and quantity * price < instrument.min_notional.as_decimal():
            self.sub_minimum_orders += 1
        order = self.order_factory.market(
            instrument_id=instrument_id,
            order_side=OrderSide.BUY if buying else OrderSide.SELL,
            quantity=instrument.make_qty(quantity),
        )
        self.trade_times[order.client_order_id] = tick.ts_event
        self.submit_order(order)

    def record_equity(self, event: TimeEvent | None) -> None:
        timestamp = self.clock.timestamp_ns() if event is None else event.ts_event
        for instrument_id in self.instrument_ids:
            pnl = self.portfolio.total_pnl(instrument_id)
            quote = self.cache.quote_tick(instrument_id)
            interval_ns = self.equity_interval_seconds * 1_000_000_000
            fresh = quote is not None and timestamp - quote.ts_init < interval_ns
            self.equity_rows.append(
                {
                    "ts": timestamp,
                    "instrument_id": instrument_id.value,
                    "position": float(self.portfolio.net_position(instrument_id)),
                    "pnl": 0.0 if pnl is None else pnl.as_double(),
                    "active": event is not None and fresh,
                }
            )
