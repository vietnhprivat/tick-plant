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


def target_quantity(
    notional: Decimal, mid: Decimal, size_increment: Decimal, minimum_quantity: Decimal
) -> Decimal:
    steps = (notional / mid / size_increment).to_integral_value(rounding=ROUND_CEILING)
    return max(steps * size_increment, minimum_quantity)


class ThresholdStrategy(Strategy):
    def __init__(self, config: ThresholdStrategyConfig) -> None:
        super().__init__(config)
        self.threshold = config.threshold
        self.notional = config.notional
        self.instrument_ids = config.instrument_ids
        self.equity_interval = datetime.timedelta(seconds=config.equity_interval_seconds)
        self.equity_rows: list[dict] = []
        self.minimum_size_instruments: set[InstrumentId] = set()

    def on_start(self) -> None:
        for instrument_id in self.instrument_ids:
            self.subscribe_data(
                DataType(Signal), client_id=SIGNAL_CLIENT_ID, instrument_id=instrument_id
            )
        self.clock.set_timer("equity", self.equity_interval, callback=self.record_equity)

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
        if direction == (current > 0) - (current < 0):
            return
        if self.cache.orders_inflight_count(instrument_id=instrument_id) > 0:
            return
        quote = self.cache.quote_tick(instrument_id)
        instrument = self.cache.instrument(instrument_id)
        if quote is None or instrument is None:
            return
        mid = (quote.bid_price.as_decimal() + quote.ask_price.as_decimal()) / 2
        minimum = instrument.min_quantity.as_decimal() if instrument.min_quantity else Decimal(0)
        quantity = target_quantity(
            self.notional, mid, instrument.size_increment.as_decimal(), minimum
        )
        if quantity == minimum:
            self.minimum_size_instruments.add(instrument_id)
        delta = direction * quantity - current
        order = self.order_factory.market(
            instrument_id=instrument_id,
            order_side=OrderSide.BUY if delta > 0 else OrderSide.SELL,
            quantity=instrument.make_qty(abs(delta)),
        )
        self.submit_order(order)

    def record_equity(self, event: TimeEvent | None) -> None:
        timestamp = self.clock.timestamp_ns() if event is None else event.ts_event
        for instrument_id in self.instrument_ids:
            pnl = self.portfolio.total_pnl(instrument_id)
            self.equity_rows.append(
                {
                    "ts": timestamp,
                    "instrument_id": instrument_id.value,
                    "position": float(self.portfolio.net_position(instrument_id)),
                    "pnl": 0.0 if pnl is None else pnl.as_double(),
                }
            )
