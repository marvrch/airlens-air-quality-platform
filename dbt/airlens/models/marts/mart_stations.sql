WITH source AS (
    SELECT
        *
    FROM {{ ref('stg_stations') }}
)
SELECT
    CONCAT(query_city, '|', CAST(station_id AS STRING)) AS station_key,
    query_city,
    station_id,
    station_name,
    country_code,
    station_timezone,
    provider,
    is_reference_monitor,
    lat,
    lon

FROM source
QUALIFY ROW_NUMBER() OVER(PARTITION BY query_city, station_id ORDER BY fetched_at_utc DESC) = 1
ORDER BY query_city, station_id