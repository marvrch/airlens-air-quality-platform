WITH hourly_air AS (
    SELECT
        city,
        source,
        aqi_scale,
        DATE_TRUNC('hour', measured_at_utc) AS measured_at_utc,
        AVG(aqi_value) AS aqi_value,
        AVG(pm25_ugm3) AS pm25_ugm3,
        MAX(station_name) AS station_name,
        MAX(fetched_at_utc) AS latest_fetch_at_utc
    FROM {{ ref('stg_air_quality') }}
    GROUP BY
        city, source, aqi_scale, DATE_TRUNC('hour', measured_at_utc)
),
hourly_weather AS (
    SELECT
        city,
        DATE_TRUNC('hour', measured_at_utc) AS measured_at_utc,
        AVG(temp_c) AS temp_c,
        MAX(conditions) AS conditions
    FROM {{ ref('stg_weather') }}
    GROUP BY 
        city, DATE_TRUNC('hour', measured_at_utc)
)
SELECT
    CONCAT(a.city, '|', a.source, '|', CAST(a.measured_at_utc AS STRING)) AS city_source_measurement_hour,
    a.city,
    a.source,
    a.aqi_scale,
    a.measured_at_utc,
    a.aqi_value,
    a.pm25_ugm3,
    a.station_name,
    a.latest_fetch_at_utc,
    w.temp_c,
    w.conditions,
    -- EPA 2024 PM2.5 breakpoints. A single snapshot is a descriptive band,
    -- not a regulatory 24-hour AQI.
    CASE
        WHEN a.pm25_ugm3 IS NULL THEN 'not_available'
        WHEN a.pm25_ugm3 <= 9.0 THEN 'good'
        WHEN a.pm25_ugm3 <= 35.4 THEN 'moderate'
        WHEN a.pm25_ugm3 <= 55.4 THEN 'unhealthy_for_sensitive_groups'
        WHEN a.pm25_ugm3 <= 125.4 THEN 'unhealthy'
        WHEN a.pm25_ugm3 <= 225.4 THEN 'very_unhealthy'
        ELSE 'hazardous'
    END AS pm25_category
FROM hourly_air a
LEFT JOIN hourly_weather w
    ON a.city = w.city
    AND a.measured_at_utc = w.measured_at_utc