SELECT
    venue,
    symbol,
    previous_trade_id,
    trade_id,
    trade_id - previous_trade_id - 1 AS missing_trades,
    previous_exchange_ts,
    exchange_ts
FROM (
    SELECT
        venue,
        symbol,
        toUInt64(trade_id) AS trade_id,
        exchange_ts,
        lagInFrame(toUInt64(trade_id)) OVER symbol_trades AS previous_trade_id,
        lagInFrame(exchange_ts) OVER symbol_trades AS previous_exchange_ts
    FROM tickplant.trades FINAL
    WINDOW symbol_trades AS (
        PARTITION BY venue, symbol
        ORDER BY toUInt64(trade_id)
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    )
)
WHERE previous_trade_id > 0 AND trade_id > previous_trade_id + 1
ORDER BY exchange_ts;
