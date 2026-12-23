WITH source AS (
    SELECT
        *
    FROM {{ source('airlens_core', 'silver_stations') }}
)
SELECT
    CAST(query_city AS STRING) AS query_city,
    CAST(fetched_at_utc AS TIMESTAMP) AS fetched_at_utc,
    CAST(station_id AS BIGINT) AS station_id,
    CAST(station_name AS STRING) AS station_name,
    CAST(country_code AS STRING) AS country_code,
    CAST(station_timezone AS STRING) AS station_timezone,
    CAST(provider AS STRING) AS provider,
    CAST(is_reference_monitor AS BOOLEAN) AS is_reference_monitor,
    CAST(lat AS DOUBLE) AS lat,
    CAST(lon AS DOUBLE) AS lon
FROM source