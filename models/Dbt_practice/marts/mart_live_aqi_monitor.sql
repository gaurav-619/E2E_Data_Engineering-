-- ============================================================
-- MART: mart_live_aqi_monitor
-- ============================================================
-- PURPOSE:
--   Compares the REAL-TIME API air quality data against the
--   historical baseline (averages) from our scorecard mart.
--   This lets us see if pollution right now is worse or better
--   than the historical average for that state.
--
-- WHAT IS ROW_NUMBER() OVER (PARTITION BY...)?
--   This is a window function. Since the API might be polled
--   multiple times, we only want the absolute LATEST reading
--   per state. PARTITION BY groups it by state, ORDER BY sorts
--   by timestamp descending. rn = 1 means "give me the newest".
--
-- READS FROM: stg_live_aqi, mart_state_scorecard
-- ============================================================

WITH live AS (
    SELECT
        state_name,
        reading_timestamp,
        pm2_5 AS live_pm2_5,
        pm10 AS live_pm10,
        no2 AS live_no2,
        so2 AS live_so2,
        ROW_NUMBER() OVER (PARTITION BY state_name ORDER BY reading_timestamp DESC) AS rn
    FROM {{ ref('stg_live_aqi') }}
),

latest_live AS (
    -- Filter to only keep the most recent row per state
    SELECT * FROM live WHERE rn = 1
),

baseline AS (
    SELECT
        state_name,
        historical_avg_pm2_5
    FROM {{ ref('mart_state_scorecard') }}
)

SELECT
    l.state_name,
    l.reading_timestamp AS latest_live_reading_at,
    l.live_pm2_5,
    l.live_pm10,
    l.live_no2,
    l.live_so2,
    b.historical_avg_pm2_5,

    -- Calculate the percentage variance between now and historical average
    ROUND(
        ((l.live_pm2_5 - b.historical_avg_pm2_5) / NULLIF(b.historical_avg_pm2_5, 0) * 100)::NUMERIC,
        1
    ) AS pm2_5_variance_from_baseline,

    -- Label it so it matches the Streamlit dashboard anomaly thresholds (> +25%)
    CASE
        WHEN b.historical_avg_pm2_5 IS NULL OR b.historical_avg_pm2_5 = 0 THEN 'No Historical Baseline'
        WHEN (l.live_pm2_5 - b.historical_avg_pm2_5) / b.historical_avg_pm2_5 > 0.25 THEN 'Warning: High Anomaly'
        WHEN l.live_pm2_5 > b.historical_avg_pm2_5 THEN 'Above Baseline'
        ELSE 'Below Baseline'
    END AS live_pollution_status

FROM latest_live l
LEFT JOIN baseline b ON l.state_name = b.state_name
