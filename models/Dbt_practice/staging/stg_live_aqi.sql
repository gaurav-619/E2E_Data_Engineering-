-- ============================================================
-- STAGING MODEL: stg_live_aqi
-- ============================================================
-- PURPOSE:
--   Cleans the real-time API data from OpenWeatherMap.
--   Filters out bad rows and sets up columns.
--
-- READS FROM: live_aqi_data (loaded by fetch_aqi_data.py)
-- ============================================================

{{
    config(
        materialized='incremental',
        unique_key=['state_name', 'reading_timestamp']
    )
}}

WITH source AS (
    SELECT * FROM {{ source('raw_data', 'live_aqi_data') }}
    WHERE "State" IS NOT NULL
    {% if is_incremental() %}
      AND CAST("Timestamp" AS TIMESTAMP) > (SELECT COALESCE(MAX(reading_timestamp), '1970-01-01'::TIMESTAMP) FROM {{ this }})
    {% endif %}
)

SELECT
    TRIM("State") AS state_name,
    CAST("Latitude" AS DOUBLE PRECISION) AS latitude,
    CAST("Longitude" AS DOUBLE PRECISION) AS longitude,
    CAST("Timestamp" AS TIMESTAMP) AS reading_timestamp,
    CAST("PM2_5" AS DOUBLE PRECISION) AS pm2_5,
    CAST("PM10" AS DOUBLE PRECISION) AS pm10,
    CAST("NO2" AS DOUBLE PRECISION) AS no2,
    CAST("CO" AS DOUBLE PRECISION) AS co,
    CAST("O3" AS DOUBLE PRECISION) AS o3,
    CAST("SO2" AS DOUBLE PRECISION) AS so2
FROM source
