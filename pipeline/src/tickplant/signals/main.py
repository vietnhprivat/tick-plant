import json
import logging
import math
import os
import time
from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime
from pathlib import Path

from confluent_kafka import Consumer, Producer
from prometheus_client import Counter, Gauge, start_http_server

from tickplant.kafka import commit, raise_on_error, stop_event
from tickplant.model import Model, model_cutoff, model_in_effect, predict
from tickplant.models import Feature, Signal, from_json
from tickplant.timing import SECOND_NS, SIGNAL_DELAY_NS, WINDOW_NS

logger = logging.getLogger(__name__)

SIGNAL_NAME = "ridge_1m"
RESCAN_SECONDS = 60
SKIP_REASONS = ["unparseable", "no_model", "null_features", "predict_error", "non_finite"]

SIGNALS_PRODUCED = Counter(
    "tickplant_signals_produced_total", "Signals produced", ["signal", "symbol"]
)
ROWS_SKIPPED = Counter(
    "tickplant_signals_rows_skipped_total", "Feature rows without a signal", ["reason"]
)
MODEL_DATE = Gauge(
    "tickplant_signals_model_date_seconds",
    "trained_on date of the model behind the latest signal, as a Unix time",
    ["symbol"],
)


class SkippedRow(Exception):
    pass


@dataclass(slots=True)
class CacheEntry:
    model: Model | None
    expires: float


class ModelCache:
    def __init__(self, models_root: Path) -> None:
        self.models_root = models_root
        self.entries: dict[tuple[str, date], CacheEntry] = {}

    def get(self, symbol: str, at: datetime) -> Model | None:
        cutoff = model_cutoff(at)
        entry = self.entries.get((symbol, cutoff))
        if entry is not None and time.monotonic() < entry.expires:
            return entry.model
        previous = entry.model if entry is not None else None
        try:
            model = model_in_effect(self.models_root, symbol, at)
        except (OSError, ValueError, KeyError, TypeError) as error:
            logger.error("keeping the previous %s model for %s: %r", symbol, cutoff, error)
            model = previous
        if model is not None and (previous is None or previous.trained_on != model.trained_on):
            logger.info("%s from %s uses the model trained on %s", symbol, at, model.trained_on)
        self.entries[(symbol, cutoff)] = CacheEntry(model, time.monotonic() + RESCAN_SECONDS)
        return model


def signal_time(window_start: int) -> datetime:
    """When a row's signal counts as tradable, the time its model is chosen at."""
    return datetime.fromtimestamp((window_start + SIGNAL_DELAY_NS) // SECOND_NS, UTC)


def to_signal(feature: Feature, model: Model, emitted_ts: int) -> Signal:
    """available_ts is when the features became available; the tradable time is fill_after."""
    try:
        predicted_return = predict(model, asdict(feature))
    except (ValueError, ZeroDivisionError) as error:
        raise SkippedRow("predict_error") from error
    if predicted_return is None:
        raise SkippedRow("null_features")
    if not math.isfinite(predicted_return):
        raise SkippedRow("non_finite")
    return Signal(
        venue=feature.venue,
        symbol=feature.symbol,
        signal=SIGNAL_NAME,
        window_start=feature.window_start,
        available_ts=feature.window_start + WINDOW_NS,
        predicted_return=predicted_return,
        model_date=model.trained_on.isoformat(),
        emitted_ts=emitted_ts,
    )


def main() -> None:
    stopping = stop_event()
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    start_http_server(int(os.environ.get("METRICS_PORT", "8000")))
    for reason in SKIP_REASONS:
        ROWS_SKIPPED.labels(reason)
    bootstrap_servers = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    signals_topic = os.environ.get("KAFKA_TOPIC_SIGNALS", "derived.signals.10s")
    models = ModelCache(Path(os.environ.get("MODELS_ROOT", "data/models")))
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": os.environ.get("KAFKA_GROUP_ID", "signal-service"),
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    consumer.subscribe(["derived.features.10s"])
    producer = Producer(
        {
            "bootstrap.servers": bootstrap_servers,
            "enable.idempotence": True,
            "compression.type": "zstd",
            "linger.ms": 20,
        }
    )

    failing_models: set[tuple[str, date]] = set()
    newest_model_dates: dict[str, date] = {}
    consumed = 0
    next_commit = time.monotonic() + 1
    try:
        while not stopping.is_set():
            if time.monotonic() >= next_commit:
                if consumed:
                    commit(producer, consumer)
                    logger.info("committed %d features", consumed)
                consumed = 0
                next_commit = time.monotonic() + 1

            message = consumer.poll(0.1)
            if message is None:
                continue
            if message.error():
                logger.error("kafka error: %s", message.error())
                continue
            value = message.value()
            if value is None:
                continue
            consumed += 1

            try:
                feature = from_json(Feature, value)
            except (ValueError, KeyError, TypeError) as error:
                ROWS_SKIPPED.labels("unparseable").inc()
                logger.error("skipping feature at offset %s: %r %r", message.offset(), error, value)
                continue
            model = models.get(feature.symbol, signal_time(feature.window_start))
            if model is None:
                ROWS_SKIPPED.labels("no_model").inc()
                continue
            try:
                trading_signal = to_signal(feature, model, time.time_ns())
            except SkippedRow as skipped:
                ROWS_SKIPPED.labels(str(skipped)).inc()
                key = (model.symbol, model.trained_on)
                if str(skipped) == "predict_error" and key not in failing_models:
                    failing_models.add(key)
                    logger.error("%s model %s fails: %r", *key, skipped.__cause__)
                continue

            producer.produce(
                signals_topic,
                key=trading_signal.symbol,
                value=json.dumps(asdict(trading_signal)),
                timestamp=trading_signal.available_ts // 1_000_000,
                on_delivery=raise_on_error,
            )
            producer.poll(0)
            SIGNALS_PRODUCED.labels(trading_signal.signal, trading_signal.symbol).inc()
            if model.trained_on < newest_model_dates.get(model.symbol, date.min):
                continue
            newest_model_dates[model.symbol] = model.trained_on
            model_day = datetime.combine(model.trained_on, datetime.min.time(), UTC)
            MODEL_DATE.labels(trading_signal.symbol).set(model_day.timestamp())
        if consumed:
            commit(producer, consumer)
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
