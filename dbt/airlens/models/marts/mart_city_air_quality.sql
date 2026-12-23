WITH hourly_air AS (
    SELECT
        city,
        source,
        aqi_scale,
        DATE_TRUNC('hour', measured_at_utc) AS measured_at_utc,
        AVG(aqi_value) as aqi_value,
        AVG(pm25_ugm3) as pm25_ugm3,
        AVG(pm10_ugm3) as pm10_ugm3,
        AVG(o3_ugm3) as o3_ugm3,
        AVG(no2_ugm3) as no2_ugm3,
        MAX(station_name) as station_name,
        MAX(fetched_at_utc) as latest_fetch_at_utc
    FROM {{ ref('stg_air_quality') }}
    GROUP BY
        city, source, aqi_scale, DATE_TRUNC('hour', measured_at_utc)
),
hourly_weather AS (
    SELECT
        city,
        DATE_TRUNC('hour', measured_at_utc) AS measured_at_utc,
        AVG(temp_c) AS temp_c,
        AVG(humidity_pct) AS humidity_pct,
        AVG(wind_ms) AS wind_ms,
        MAX(conditions) AS conditions
    FROM {{ ref('stg_weather') }}
    GROUP BY 
        city, DATE_TRUNC('hour', measured_at_utc)
)
SELECT
    CONCAT(a.city, '|', a.source, '|', CAST(a.measured_at_utc AS STRING)) AS city_source_measurement_hour,
    a.city,
    c.country,
    c.timezone,
    c.lat,
    c.lon,
    a.source,
    a.aqi_scale,
    a.measured_at_utc,
    a.aqi_value,
    a.pm25_ugm3,
    a.pm10_ugm3,
    a.o3_ugm3,
    a.no2_ugm3,
    a.station_name,
    a.latest_fetch_at_utc,
    w.temp_c,
    w.humidity_pct,
    w.wind_ms,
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
    END AS pm25_category,
    CASE
        WHEN a.pm25_ugm3 IS NULL THEN NULL
        ELSE a.pm25_ugm3 <= 15.0 
    END AS within_who_24h_guideline

FROM hourly_air a
JOIN {{ ref('cities') }} c
    ON a.city = c.city
LEFT JOIN hourly_weather w
    ON a.city = w.city
    AND a.measured_at_utc = w.measured_at_utc