-- ============================================================================
-- XAUUSD Silver layer (Spark Declarative Pipeline source code)
--
-- Architecture: Dukascopy m5 ask CSVs land in
-- workspace.market_data.xauusd_m5_bronze (append-only, ingested_at audit).
-- This file owns everything downstream of bronze: it deduplicates into a
-- validated m5 silver table with session tags, rolls m5 bars up to hourly
-- (h1) and daily (d1) grains, and derives a gold layer of backtest-ready
-- indicator columns (MAs, VWAP, ATR, RSI, Bollinger) at m5 and h1 grain.
--
-- Expected tables (in the pipeline's target schema, workspace.market_data):
--   xauusd_m5_silver  - one cleaned, session-tagged row per ts
--   xauusd_h1_silver  - hourly OHLCV bars
--   xauusd_d1_silver  - daily OHLCV bars
--   xauusd_m5_gold    - m5 indicator columns for strategy backtests
--   xauusd_h1_gold    - h1 indicators for multi-timeframe backtests
-- ============================================================================

-- ----------------------------------------------------------------------------
-- Silver (m5): deduplicate the append-only bronze table to one row per ts,
-- keeping the most recently ingested version of each bar, and drop bad bars
-- via expectations. Session tagging: FX trades ~24/5, so hour-of-day, weekday
-- and a named session (asia / london / overlap / new_york / late) support
-- session-level analytics in the gold layer later.
-- ----------------------------------------------------------------------------
CREATE OR REFRESH MATERIALIZED VIEW xauusd_m5_silver (
  CONSTRAINT valid_ts   EXPECT (ts IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT valid_ohlc EXPECT (open > 0 AND high > 0 AND low > 0 AND close > 0
                                 AND high >= low) ON VIOLATION DROP ROW
)
COMMENT 'One row per ts: latest ingested XAUUSD m5 ask bar, session-tagged'
CLUSTER BY (ts)
AS
SELECT
    ts,
    open,
    high,
    low,
    close,
    volume,
    spread,
    close - open AS bar_change,
    high - low   AS bar_range,
    CASE
        WHEN HOUR(ts) <  7 THEN 'asia'
        WHEN HOUR(ts) < 12 THEN 'london'
        WHEN HOUR(ts) < 16 THEN 'london_ny_overlap'
        WHEN HOUR(ts) < 21 THEN 'new_york'
        ELSE 'late'
    END          AS session,
    HOUR(ts)     AS hour_utc,
    DAYOFWEEK(ts) AS dow,
    DATE(ts)     AS bar_date
FROM (
    SELECT
        ts,
        open,
        high,
        low,
        close,
        volume,
        spread,
        ROW_NUMBER() OVER (PARTITION BY ts ORDER BY ingested_at DESC) AS rn
    FROM workspace.market_data.xauusd_m5_bronze
)
WHERE rn = 1;

-- ----------------------------------------------------------------------------
-- Silver (h1): m5 bars rolled up to hourly OHLCV. MIN_BY/MAX_BY pick the
-- open/close of the earliest/latest bar inside the hour deterministically.
-- ----------------------------------------------------------------------------
CREATE OR REFRESH MATERIALIZED VIEW xauusd_h1_silver
COMMENT 'One row per hour: XAUUSD OHLCV aggregated from m5 silver bars'
CLUSTER BY (hour_start)
AS
SELECT
    date_trunc('hour', ts) AS hour_start,
    MIN_BY(open, ts)   AS open,
    MAX(high)          AS high,
    MIN(low)           AS low,
    MAX_BY(close, ts)  AS close,
    SUM(volume)        AS volume,
    AVG(spread)        AS avg_spread,
    COUNT(*)           AS bar_count
FROM xauusd_m5_silver
GROUP BY date_trunc('hour', ts);

-- ----------------------------------------------------------------------------
-- Silver (d1): daily OHLCV bars; bar_count supports gap/quality detection
-- (a normal FX day has 288 m5 bars).
-- ----------------------------------------------------------------------------
CREATE OR REFRESH MATERIALIZED VIEW xauusd_d1_silver
COMMENT 'One row per day: XAUUSD OHLCV aggregated from m5 silver bars'
CLUSTER BY (bar_date)
AS
SELECT
    bar_date,
    MIN_BY(open, ts)  AS open,
    MAX(high)         AS high,
    MIN(low)          AS low,
    MAX_BY(close, ts) AS close,
    SUM(volume)       AS volume,
    AVG(spread)       AS avg_spread,
    COUNT(*)          AS bar_count
FROM xauusd_m5_silver
GROUP BY bar_date;