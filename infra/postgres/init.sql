-- Runs once, when the database volume is first created (docker-entrypoint-initdb.d).
-- To re-run it: docker compose down -v (deletes all stored data), then docker compose up -d.

CREATE EXTENSION IF NOT EXISTS timescaledb;

-- One row per candle window. The Candles service upserts every version it sees; the WHERE
-- clause in its upsert keeps only the most complete one (see CandleEvent.Supersedes).
CREATE TABLE IF NOT EXISTS candles (
    exchange     text        NOT NULL,
    symbol       text        NOT NULL,
    interval     text        NOT NULL,          -- '1s', '1m', '5m', '1h'
    open_time    timestamptz NOT NULL,          -- window start, event time
    close_time   timestamptz NOT NULL,          -- window end (exclusive)
    open         numeric     NOT NULL,
    high         numeric     NOT NULL,
    low          numeric     NOT NULL,
    close        numeric     NOT NULL,
    volume       numeric     NOT NULL,
    buy_volume   numeric     NOT NULL,
    trade_count  integer     NOT NULL,
    is_final     boolean     NOT NULL,
    updated_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (exchange, symbol, interval, open_time)
);

-- TimescaleDB splits the table into one-day chunks by open_time ("hypertable"). Queries for a
-- recent time range only touch recent chunks, and old chunks can be compressed or dropped cheaply.
SELECT create_hypertable('candles', by_range('open_time', INTERVAL '1 day'), if_not_exists => TRUE);

-- The dashboard asks for "the latest N candles of one symbol and interval".
CREATE INDEX IF NOT EXISTS candles_latest ON candles (exchange, symbol, interval, open_time DESC);
