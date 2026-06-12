-- ════════════════════════════════════════════════════════
--  Yemen Wallet Platform — ClickHouse Star Schema
--  Database : wallet_analytics
-- ════════════════════════════════════════════════════════

CREATE DATABASE IF NOT EXISTS wallet_analytics;

-- ── Dimension: Users ──────────────────────────────────────
CREATE TABLE IF NOT EXISTS wallet_analytics.dim_user (
    user_id    UInt32,
    name       String,
    city       String,
    created_at Date
) ENGINE = ReplacingMergeTree()
ORDER BY user_id;

-- ── Dimension: Agents ─────────────────────────────────────
CREATE TABLE IF NOT EXISTS wallet_analytics.dim_agent (
    agent_id     UInt32,
    name         String,
    city         String,
    cash_balance Int64
) ENGINE = ReplacingMergeTree()
ORDER BY agent_id;

-- ── Dimension: City ───────────────────────────────────────
CREATE TABLE IF NOT EXISTS wallet_analytics.dim_city (
    city_id   UInt16,
    city_name String,
    region    String
) ENGINE = MergeTree()
ORDER BY city_id;

INSERT INTO wallet_analytics.dim_city VALUES
(1,  'Sanaa',    'North'),
(2,  'Aden',     'South'),
(3,  'Taiz',     'Central'),
(4,  'Hudaydah', 'West'),
(5,  'Mukalla',  'East'),
(6,  'Ibb',      'Central'),
(7,  'Dhamar',   'Central'),
(8,  'Sayun',    'East'),
(9,  'Zinjibar', 'South'),
(10, 'Al-Bayda', 'Central'),
(11, 'Marib',    'East'),
(12, 'Sadah',    'North'),
(13, 'Hajjah',   'Northwest'),
(14, 'Lahij',    'South'),
(15, 'Abyan',    'South');

-- ── Dimension: Date ───────────────────────────────────────
CREATE TABLE IF NOT EXISTS wallet_analytics.dim_date (
    date_id        UInt32,
    date_value     Date,
    day_of_week    UInt8,
    day_name       String,
    month          UInt8,
    month_name     String,
    quarter        UInt8,
    year           UInt16,
    is_weekend     UInt8,
    is_peak_season UInt8
) ENGINE = MergeTree()
ORDER BY date_id;

-- ── Fact Table: Transactions ──────────────────────────────
CREATE TABLE IF NOT EXISTS wallet_analytics.fact_transactions (
    transaction_id            String,
    sender_id                 UInt32,
    receiver_id               UInt32,
    agent_id                  Nullable(UInt32),
    city                      LowCardinality(String),
    date_id                   UInt32,
    amount                    Int64,
    transaction_type          LowCardinality(String),
    event_time                DateTime,
    peak_season_flag          UInt8,
    status                    LowCardinality(String),
    transaction_hour          UInt8,
    amount_band               LowCardinality(String),
    processing_delay_minutes  UInt16
) ENGINE = MergeTree()
PARTITION BY toYYYYMM(event_time)
ORDER BY (event_time, city, transaction_type)
SETTINGS index_granularity = 8192;

-- ── Materialized View: Hourly City Summary ────────────────
CREATE MATERIALIZED VIEW IF NOT EXISTS wallet_analytics.mv_hourly_city_summary
ENGINE = SummingMergeTree()
ORDER BY (window_hour, city)
AS SELECT
    toStartOfHour(event_time) AS window_hour,
    city,
    count()                   AS tx_count,
    sum(amount)               AS total_amount
FROM wallet_analytics.fact_transactions
GROUP BY window_hour, city;

-- ── Verification ──────────────────────────────────────────
SHOW TABLES FROM wallet_analytics;
