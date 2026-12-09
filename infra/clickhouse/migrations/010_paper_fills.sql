CREATE TABLE IF NOT EXISTS tickplant.paper_fills
(
    venue                LowCardinality(String),
    symbol               LowCardinality(String),
    strategy             LowCardinality(String),
    signal               LowCardinality(String),
    fill_ts              DateTime64(9, 'UTC'),
    trade_id             String,
    side                 LowCardinality(String),
    quantity             Float64,
    price                Float64,
    notional             Float64,
    position_after       Float64,
    signal_window_start  DateTime64(9, 'UTC')
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(signal_window_start)
ORDER BY (venue, symbol, strategy, signal, signal_window_start)
COMMENT 'One row per order: the signal window it executes. Replayed fills replace it.';
