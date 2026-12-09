import datetime
from decimal import ROUND_CEILING, Decimal

from nautilus_trader.common.events import TimeEvent
from nautilus_trader.config import StrategyConfig
from nautilus_trader.core.data import Data
from nautilus_trader.model.data import DataType
from nautilus_trader.model.enums import OrderSide
from nautilus_trader.model.identifiers import InstrumentId
from nautilus_trader.trading.strategy import Strategy

from tickplant_quant.signals import SIGNAL_CLIENT_ID, Signal


class ThresholdStrategyConfig(StrategyConfig, frozen=True):
    instrument_ids: list[InstrumentId]
    threshold: float
    notional: Decimal = Decimal(1)
    equity_interval_seconds: int = 60


def target_direction(predicted_return: float, threshold: float) -> int:
    if predicted_return > threshold:
        return 1
    if predicted_return < -threshold:
        return -1
    return 0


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
    def __init__(self, config: ThresholdStrategyConfig) -> None:
        super().__init__(config)
        self.threshold = config.threshold
        self.notional = config.notional
        self.instrument_ids = config.instrument_ids
        self.equity_interval_seconds = config.equity_interval_seconds
        self.equity_rows: list[dict] = []
        self.minimum_size_instruments: set[InstrumentId] = set()
        self.sub_minimum_orders = 0

    def on_start(self) -> None:
        for instrument_id in self.instrument_ids:
            self.subscribe_data(
                DataType(Signal), client_id=SIGNAL_CLIENT_ID, instrument_id=instrument_id
            )
        interval = datetime.timedelta(seconds=self.equity_interval_seconds)
        self.clock.set_timer("equity", interval, callback=self.record_equity)

    def on_stop(self) -> None:
        self.record_equity(None)

    def on_data(self, data: Data) -> None:
        if not isinstance(data, Signal):
            return
        self.trade_towards(
            data.instrument_id, target_direction(data.predicted_return, self.threshold)
        )

    def trade_towards(self, instrument_id: InstrumentId, direction: int) -> None:
        current = self.portfolio.net_position(instrument_id)
        current_direction = position_direction(current)
        if direction == current_direction:
            return
        if self.cache.orders_inflight_count(instrument_id=instrument_id) > 0:
            return
        quote = self.cache.quote_tick(instrument_id)
        instrument = self.cache.instrument(instrument_id)
        if quote is None or instrument is None:
            return
        buying = direction > current_direction
        price = quote.ask_price.as_decimal() if buying else quote.bid_price.as_decimal()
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
