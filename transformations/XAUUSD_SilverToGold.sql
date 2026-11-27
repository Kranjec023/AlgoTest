-- ============================================================================
-- GOLD LAYER
--
-- Backtest-ready indicator columns for strategy research: MAs, VWAP, ATR,
-- RSI and Bollinger Bands, plus ready-made cross flags. Indicator values
-- are NULL over each indicator's warm-up window (sma_200 needs 200 bars
-- etc.) — filter NULLs when backtesting.
--
-- Smoothing notes: ATR and RSI here use simple (arithmetic) smoothing
-- instead of Wilder's recursive EMA, because a set-based materialized view
-- cannot express recursive smoothing. rsi_14 is therefore Cutler's RSI
-- (SMA of gains/losses) — close to Wilder's RSI in practice, but not
-- identical; recompute externally if you need exact Wilder values.
-- ============================================================================

-- ----------------------------------------------------------------------------
-- Gold (m5): one indicator row per m5 bar. VWAP is anchored to each UTC day
-- (resets at 00:00 UTC). Cross flags are true only on the bar where the
-- cross happens.
-- ----------------------------------------------------------------------------
CREATE OR REFRESH MATERIALIZED VIEW xauusd_m5_gold
COMMENT 'Backtest-ready m5 indicators: MAs, VWAP, ATR, RSI, Bollinger, cross flags'
CLUSTER BY (ts)
AS
WITH tr AS (
    SELECT
        ts,
        session,
        hour_utc,
        bar_date,
        open,
        high,
        low,
        close,
        volume,
        spread,
        GREATEST(
            high - low,
            ABS(high - LAG(close) OVER (ORDER BY ts)),
            ABS(low  - LAG(close) OVER (ORDER BY ts))
        ) AS true_range,
        GREATEST(close  - LAG(close) OVER (ORDER BY ts), 0.0) AS gain,
        GREATEST(LAG(close) OVER (ORDER BY ts) - close, 0.0)  AS loss
    FROM xauusd_m5_silver
),
ind AS (
    SELECT
        ts,
        session,
        hour_utc,
        bar_date,
        open,
        high,
        low,
        close,
        volume,
        spread,
        AVG(close) OVER (ORDER BY ts ROWS BETWEEN 19 PRECEDING AND CURRENT ROW)  AS sma_20,
        AVG(close) OVER (ORDER BY ts ROWS BETWEEN 49 PRECEDING AND CURRENT ROW)  AS sma_50,
        AVG(close) OVER (ORDER BY ts ROWS BETWEEN 199 PRECEDING AND CURRENT ROW) AS sma_200,
        STDDEV(close) OVER (ORDER BY ts ROWS BETWEEN 19 PRECEDING AND CURRENT ROW) AS std_20,
        AVG(true_range) OVER (ORDER BY ts ROWS BETWEEN 13 PRECEDING AND CURRENT ROW) AS atr_14,
        AVG(gain) OVER (ORDER BY ts ROWS BETWEEN 13 PRECEDING AND CURRENT ROW) AS avg_gain_14,
        AVG(loss) OVER (ORDER BY ts ROWS BETWEEN 13 PRECEDING AND CURRENT ROW) AS avg_loss_14,
        SUM((high + low + close) / 3 * volume)
            OVER (PARTITION BY bar_date ORDER BY ts
                  ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)      AS vwap_num,
        SUM(volume)
            OVER (PARTITION BY bar_date ORDER BY ts
                  ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)      AS vwap_den
    FROM tr
)
SELECT
    ts,
    session,
    hour_utc,
    bar_date,
    open,
    high,
    low,
    close,
    volume,
    spread,
    ROUND(sma_20, 2)  AS sma_20,
    ROUND(sma_50, 2)  AS sma_50,
    ROUND(sma_200, 2) AS sma_200,
    ROUND(vwap_num / NULLIF(vwap_den, 0), 2) AS vwap_daily,
    ROUND(atr_14, 2) AS atr_14,
    ROUND(atr_14 / close, 4) AS atr_pct,
    CASE
        WHEN avg_gain_14 IS NULL OR avg_loss_14 IS NULL THEN NULL
        WHEN avg_loss_14 = 0 THEN 100.0
        WHEN avg_gain_14 = 0 THEN 0.0
        ELSE ROUND(100.0 - 100.0 / (1.0 + avg_gain_14 / avg_loss_14), 2)
    END AS rsi_14,
    ROUND(sma_20 + 2 * std_20, 2) AS bb_upper,
    ROUND(sma_20 - 2 * std_20, 2) AS bb_lower,
    CASE WHEN std_20 IS NULL OR std_20 = 0 THEN NULL
         ELSE ROUND((close - (sma_20 - 2 * std_20)) / (4 * std_20), 4)
    END AS pct_b,
    CASE WHEN sma_20 IS NULL OR sma_20 = 0 THEN NULL
         ELSE ROUND(4 * std_20 / sma_20, 4)
    END AS bb_bandwidth,
    sma_20 > sma_50
        AND LAG(sma_20) OVER (ORDER BY ts) <= LAG(sma_50) OVER (ORDER BY ts)
        AS ma_20_50_cross_up,
    sma_20 < sma_50
        AND LAG(sma_20) OVER (ORDER BY ts) >= LAG(sma_50) OVER (ORDER BY ts)
        AS ma_20_50_cross_down,
    close > vwap_num / NULLIF(vwap_den, 0) AS above_vwap
FROM ind;

-- ----------------------------------------------------------------------------
-- Gold (h1): the same indicator set at hourly grain, for multi-timeframe
-- strategies (e.g. h1 trend filter + m5 entries). VWAP anchored to each
-- UTC day, same as the m5 view.
-- ----------------------------------------------------------------------------
CREATE OR REFRESH MATERIALIZED VIEW xauusd_h1_gold
COMMENT 'Backtest-ready h1 indicators: MAs, VWAP, ATR, RSI, Bollinger, cross flags'
CLUSTER BY (hour_start)
AS
WITH tr AS (
    SELECT
        hour_start,
        DATE(hour_start) AS bar_date,
        open,
        high,
        low,
        close,
        volume,
        avg_spread,
        GREATEST(
            high - low,
            ABS(high - LAG(close) OVER (ORDER BY hour_start)),
            ABS(low  - LAG(close) OVER (ORDER BY hour_start))
        ) AS true_range,
        GREATEST(close  - LAG(close) OVER (ORDER BY hour_start), 0.0) AS gain,
        GREATEST(LAG(close) OVER (ORDER BY hour_start) - close, 0.0)  AS loss
    FROM xauusd_h1_silver
),
ind AS (
    SELECT
        hour_start,
        bar_date,
        open,
        high,
        low,
        close,
        volume,
        avg_spread,
        AVG(close) OVER (ORDER BY hour_start ROWS BETWEEN 19 PRECEDING AND CURRENT ROW)  AS sma_20,
        AVG(close) OVER (ORDER BY hour_start ROWS BETWEEN 49 PRECEDING AND CURRENT ROW)  AS sma_50,
        AVG(close) OVER (ORDER BY hour_start ROWS BETWEEN 199 PRECEDING AND CURRENT ROW) AS sma_200,
        STDDEV(close) OVER (ORDER BY hour_start ROWS BETWEEN 19 PRECEDING AND CURRENT ROW) AS std_20,
        AVG(true_range) OVER (ORDER BY hour_start ROWS BETWEEN 13 PRECEDING AND CURRENT ROW) AS atr_14,
        AVG(gain) OVER (ORDER BY hour_start ROWS BETWEEN 13 PRECEDING AND CURRENT ROW) AS avg_gain_14,
        AVG(loss) OVER (ORDER BY hour_start ROWS BETWEEN 13 PRECEDING AND CURRENT ROW) AS avg_loss_14,
        SUM((high + low + close) / 3 * volume)
            OVER (PARTITION BY bar_date ORDER BY hour_start
                  ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)      AS vwap_num,
        SUM(volume)
            OVER (PARTITION BY bar_date ORDER BY hour_start
                  ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)      AS vwap_den
    FROM tr
)
SELECT
    hour_start,
    bar_date,
    open,
    high,
    low,
    close,
    volume,
    avg_spread,
    ROUND(sma_20, 2)  AS sma_20,
    ROUND(sma_50, 2)  AS sma_50,
    ROUND(sma_200, 2) AS sma_200,
    ROUND(vwap_num / NULLIF(vwap_den, 0), 2) AS vwap_daily,
    ROUND(atr_14, 2) AS atr_14,
    ROUND(atr_14 / close, 4) AS atr_pct,
    CASE
        WHEN avg_gain_14 IS NULL OR avg_loss_14 IS NULL THEN NULL
        WHEN avg_loss_14 = 0 THEN 100.0
        WHEN avg_gain_14 = 0 THEN 0.0
        ELSE ROUND(100.0 - 100.0 / (1.0 + avg_gain_14 / avg_loss_14), 2)
    END AS rsi_14,
    ROUND(sma_20 + 2 * std_20, 2) AS bb_upper,
    ROUND(sma_20 - 2 * std_20, 2) AS bb_lower,
    CASE WHEN std_20 IS NULL OR std_20 = 0 THEN NULL
         ELSE ROUND((close - (sma_20 - 2 * std_20)) / (4 * std_20), 4)
    END AS pct_b,
    CASE WHEN sma_20 IS NULL OR sma_20 = 0 THEN NULL
         ELSE ROUND(4 * std_20 / sma_20, 4)
    END AS bb_bandwidth,
    sma_20 > sma_50
        AND LAG(sma_20) OVER (ORDER BY hour_start) <= LAG(sma_50) OVER (ORDER BY hour_start)
        AS ma_20_50_cross_up,
    sma_20 < sma_50
        AND LAG(sma_20) OVER (ORDER BY hour_start) >= LAG(sma_50) OVER (ORDER BY hour_start)
        AS ma_20_50_cross_down,
    close > vwap_num / NULLIF(vwap_den, 0) AS above_vwap
FROM ind;
