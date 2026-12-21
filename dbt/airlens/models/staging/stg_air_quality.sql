WITH source AS (
    SELECT
        *
    FROM {{ source('airlens_core', 'silver_aq_readings') }}
)

SELECT
    CAST(city AS string) AS city,
    CAST(source AS string) AS source,
    CAST(measured_at_utc AS TIMESTAMP) AS measured_at_utc,
    CAST(fetched_at_utc AS TIMESTAMP) AS fetched_at_utc,
    CAST(pm25_ugm3 AS DOUBLE) AS pm25_ugm3,
    CAST(pm10_ugm3 AS DOUBLE) AS pm10_ugm3,
    CAST(o3_ugm3 AS DOUBLE) AS o3_ugm3,
    CAST(no2_ugm3 AS DOUBLE) AS no2_ugm3,
    CAST(aqi_value AS INT) AS aqi_value,
    CAST(aqi_scale AS STRING) AS aqi_scale,
    CAST(station_name AS STRING) AS station_name
FROM source