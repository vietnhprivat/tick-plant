ALTER TABLE tickplant.trades
    ADD COLUMN IF NOT EXISTS source LowCardinality(String) DEFAULT 'websocket';
