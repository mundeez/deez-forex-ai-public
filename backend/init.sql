-- init.sql runs automatically on first container startup
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";


-- ============================================================
-- TimescaleDB Extension + Tick Pipeline Schema (v0.8.0 M0)
-- ============================================================

CREATE EXTENSION IF NOT EXISTS timescaledb;

-- Raw tick store: one row per tick from Dukascopy / MT5
CREATE TABLE ticks (
    symbol      VARCHAR(10)  NOT NULL,
    timestamp   TIMESTAMPTZ  NOT NULL,
    bid         DOUBLE PRECISION NOT NULL,
    ask         DOUBLE PRECISION NOT NULL,
    bid_vol     REAL,
    ask_vol     REAL,
    spread_pips DOUBLE PRECISION GENERATED ALWAYS AS (
        (ask - bid) * CASE symbol
            WHEN 'USDJPY' THEN 100.0
            WHEN 'GBPJPY' THEN 100.0
            WHEN 'XAUUSD' THEN 10.0
            WHEN 'US30'   THEN 1.0
            WHEN 'NAS100' THEN 1.0
            WHEN 'SPX500' THEN 1.0
            ELSE 10000.0
        END
    ) STORED,
    source      VARCHAR(20)  DEFAULT 'dukascopy',
    created_at  TIMESTAMPTZ  DEFAULT NOW(),
    PRIMARY KEY (symbol, timestamp)
);

-- Convert to hypertable (chunk by 7 days)
SELECT create_hypertable('ticks', 'timestamp', chunk_time_interval => INTERVAL '7 days', if_not_exists => TRUE);

-- Index on symbol + timestamp for fast symbol-specific queries
CREATE INDEX idx_ticks_symbol_timestamp ON ticks (symbol, timestamp DESC);

-- Ingestion checkpoint / state tracking
CREATE TABLE ingestion_state (
    id              SERIAL PRIMARY KEY,
    symbol          VARCHAR(10)  NOT NULL,
    source          VARCHAR(20)  NOT NULL DEFAULT 'dukascopy',
    last_ingested_at TIMESTAMPTZ,
    last_ingested_hour TIMESTAMPTZ,
    status          VARCHAR(20)  NOT NULL DEFAULT 'idle',
    total_ticks     BIGINT       DEFAULT 0,
    created_at      TIMESTAMPTZ  DEFAULT NOW(),
    updated_at      TIMESTAMPTZ  DEFAULT NOW(),
    UNIQUE(symbol, source)
);

-- Bars hypertable (will eventually replace market_data)
CREATE TABLE bars (
    symbol      VARCHAR(10)  NOT NULL,
    timeframe   VARCHAR(10)  NOT NULL,
    timestamp   TIMESTAMPTZ  NOT NULL,
    open        DOUBLE PRECISION NOT NULL,
    high        DOUBLE PRECISION NOT NULL,
    low         DOUBLE PRECISION NOT NULL,
    close       DOUBLE PRECISION NOT NULL,
    volume      BIGINT       DEFAULT 0,
    avg_spread  DOUBLE PRECISION,
    source      VARCHAR(20)  DEFAULT 'dukascopy',
    created_at  TIMESTAMPTZ  DEFAULT NOW()
);

SELECT create_hypertable('bars', 'timestamp', chunk_time_interval => INTERVAL '1 day', if_not_exists => TRUE);
CREATE INDEX idx_bars_symbol_tf_ts ON bars (symbol, timeframe, timestamp DESC);

-- Compression policy: compress tick chunks older than 7 days
SELECT add_compression_policy('ticks', INTERVAL '7 days', if_not_exists => TRUE);

-- =============================================================================
-- M3: Continuous Aggregates for Bar Generation (auto-created on fresh deploys)
-- =============================================================================

CREATE MATERIALIZED VIEW bars_1m
WITH (timescaledb.continuous) AS
SELECT
    symbol,
    time_bucket('1 minute', timestamp) AS bucket,
    first(bid, timestamp) AS open,
    max(ask) AS high,
    min(bid) AS low,
    last(ask, timestamp) AS close,
    avg(ask - bid) AS avg_spread,
    count(*) AS tick_count
FROM ticks
GROUP BY symbol, bucket
WITH NO DATA;

CREATE MATERIALIZED VIEW bars_5m
WITH (timescaledb.continuous) AS
SELECT
    symbol,
    time_bucket('5 minutes', timestamp) AS bucket,
    first(bid, timestamp) AS open,
    max(ask) AS high,
    min(bid) AS low,
    last(ask, timestamp) AS close,
    avg(ask - bid) AS avg_spread,
    count(*) AS tick_count
FROM ticks
GROUP BY symbol, bucket
WITH NO DATA;

CREATE MATERIALIZED VIEW bars_15m
WITH (timescaledb.continuous) AS
SELECT
    symbol,
    time_bucket('15 minutes', timestamp) AS bucket,
    first(bid, timestamp) AS open,
    max(ask) AS high,
    min(bid) AS low,
    last(ask, timestamp) AS close,
    avg(ask - bid) AS avg_spread,
    count(*) AS tick_count
FROM ticks
GROUP BY symbol, bucket
WITH NO DATA;

CREATE MATERIALIZED VIEW bars_1h
WITH (timescaledb.continuous) AS
SELECT
    symbol,
    time_bucket('1 hour', timestamp) AS bucket,
    first(bid, timestamp) AS open,
    max(ask) AS high,
    min(bid) AS low,
    last(ask, timestamp) AS close,
    avg(ask - bid) AS avg_spread,
    count(*) AS tick_count
FROM ticks
GROUP BY symbol, bucket
WITH NO DATA;

CREATE MATERIALIZED VIEW bars_4h
WITH (timescaledb.continuous) AS
SELECT
    symbol,
    time_bucket('4 hours', timestamp) AS bucket,
    first(bid, timestamp) AS open,
    max(ask) AS high,
    min(bid) AS low,
    last(ask, timestamp) AS close,
    avg(ask - bid) AS avg_spread,
    count(*) AS tick_count
FROM ticks
GROUP BY symbol, bucket
WITH NO DATA;

CREATE MATERIALIZED VIEW bars_1d
WITH (timescaledb.continuous) AS
SELECT
    symbol,
    time_bucket('1 day', timestamp) AS bucket,
    first(bid, timestamp) AS open,
    max(ask) AS high,
    min(bid) AS low,
    last(ask, timestamp) AS close,
    avg(ask - bid) AS avg_spread,
    count(*) AS tick_count
FROM ticks
GROUP BY symbol, bucket
WITH NO DATA;

CREATE MATERIALIZED VIEW bars_1w
WITH (timescaledb.continuous) AS
SELECT
    symbol,
    time_bucket('1 week', timestamp) AS bucket,
    first(bid, timestamp) AS open,
    max(ask) AS high,
    min(bid) AS low,
    last(ask, timestamp) AS close,
    avg(ask - bid) AS avg_spread,
    count(*) AS tick_count
FROM ticks
GROUP BY symbol, bucket
WITH NO DATA;

-- Refresh policies
SELECT add_continuous_aggregate_policy('bars_1m',
    start_offset => INTERVAL '1 month',
    end_offset => INTERVAL '1 minute',
    schedule_interval => INTERVAL '1 minute'
);
SELECT add_continuous_aggregate_policy('bars_5m',
    start_offset => INTERVAL '3 months',
    end_offset => INTERVAL '5 minutes',
    schedule_interval => INTERVAL '5 minutes'
);
SELECT add_continuous_aggregate_policy('bars_15m',
    start_offset => INTERVAL '6 months',
    end_offset => INTERVAL '15 minutes',
    schedule_interval => INTERVAL '15 minutes'
);
SELECT add_continuous_aggregate_policy('bars_1h',
    start_offset => INTERVAL '1 year',
    end_offset => INTERVAL '1 hour',
    schedule_interval => INTERVAL '1 hour'
);
SELECT add_continuous_aggregate_policy('bars_4h',
    start_offset => INTERVAL '1 year',
    end_offset => INTERVAL '4 hours',
    schedule_interval => INTERVAL '4 hours'
);
SELECT add_continuous_aggregate_policy('bars_1d',
    start_offset => INTERVAL '2 years',
    end_offset => INTERVAL '1 day',
    schedule_interval => INTERVAL '1 day'
);
SELECT add_continuous_aggregate_policy('bars_1w',
    start_offset => INTERVAL '5 years',
    end_offset => INTERVAL '1 week',
    schedule_interval => INTERVAL '1 week'
);

-- Retention on raw ticks (90 days)
SELECT add_retention_policy('ticks', INTERVAL '90 days');
