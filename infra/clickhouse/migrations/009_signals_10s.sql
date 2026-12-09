CREATE TABLE IF NOT EXISTS tickplant.signals_10s
(
    venue             LowCardinality(String),
    symbol            LowCardinality(String),
    signal            LowCardinality(String),
    window_start      DateTime64(9, 'UTC'),
    available_ts      DateTime64(9, 'UTC'),
    predicted_return  Float64,
    model_date        LowCardinality(String),
    emitted_ts        DateTime64(9, 'UTC')
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(window_start)
ORDER BY (venue, symbol, signal, window_start)
COMMENT 'One row per signal window. A replayed window replaces the earlier row, so the last replayed prediction wins.';
