SELECT
    t.symbol,
    t.exchange_ts AS trade_time,
    t.trade_id,
    t.price,
    t.size,
    t.taker_side,
    q.bid,
    q.ask,
    q.exchange_ts AS quote_time,
    multiIf(t.price >= q.ask, 'at ask', t.price <= q.bid, 'at bid', 'inside') AS location
FROM tickplant.trades AS t FINAL
ASOF JOIN tickplant.quotes AS q FINAL
    ON t.venue = q.venue
    AND t.symbol = q.symbol
    AND t.exchange_ts >= q.exchange_ts
ORDER BY t.symbol, t.exchange_ts;
