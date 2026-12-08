WITH clickhouse AS (
    SELECT
        venue,
        symbol,
        toStartOfMinute(exchange_ts) AS window_start,
        argMin(price, toUInt64(trade_id)) AS open,
        max(price) AS high,
        min(price) AS low,
        argMax(price, toUInt64(trade_id)) AS close,
        sum(size) AS volume,
        count() AS trade_count
    FROM tickplant.trades FINAL
    GROUP BY venue, symbol, window_start
)
SELECT
    flink.symbol AS symbol,
    flink.window_start AS window_start,
    flink.trade_count AS flink_trades,
    clickhouse.trade_count AS clickhouse_trades,
    flink.volume - clickhouse.volume AS volume_difference,
    (flink.open, flink.high, flink.low, flink.close)
        = (clickhouse.open, clickhouse.high, clickhouse.low, clickhouse.close) AS prices_match
FROM tickplant.bars_1m AS flink FINAL
INNER JOIN clickhouse
    ON flink.venue = clickhouse.venue
    AND flink.symbol = clickhouse.symbol
    AND flink.window_start = clickhouse.window_start
WHERE flink.trade_count != clickhouse.trade_count
    OR flink.volume != clickhouse.volume
    OR NOT prices_match
ORDER BY window_start, symbol;
