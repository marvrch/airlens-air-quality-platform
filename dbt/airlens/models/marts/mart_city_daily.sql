{{
  config(
    materialized = 'incremental',
    unique_key = 'city_source_date',
    incremental_strategy = 'merge'
    )
}}

WITH hourly AS (
    SELECT
        *
    FROM {{ ref('mart_city_air_quality') }}
    {% if is_incremental() %}
    where measured_at_utc >= (
        SELECT COALESCE(MAX(measurement_date), CAST('1900-01-01' AS DATE)) 
        FROM {{ this }}
    )
    {% endif %}
)
SELECT 
    CONCAT(city, '|', source, '|', CAST(CAST(measured_at_utc AS DATE) AS STRING)) AS city_source_date,
    city,
    country,
    timezone,
    lat,
    lon,
    source,
    aqi_scale,
    CAST(measured_at_utc AS DATE) AS measurement_date,
    AVG(aqi_value) AS average_aqi_value,
    AVG(pm25_ugm3) AS average_pm25_ugm3,
    AVG(pm10_ugm3) AS average_pm10_ugm3,
    AVG(o3_ugm3) AS average_o3_ugm3,
    AVG(no2_ugm3) AS average_no2_ugm3,
    AVG(temp_c) AS average_temp_c,
    COUNT(*) AS measurement_hours
FROM hourly
GROUP BY city, country, timezone, lat, lon, source, aqi_scale, CAST(measured_at_utc AS DATE)
