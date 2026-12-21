WITH source AS (
    SELECT
        *
    FROM {{ ref('stg_stations') }}
)

SELECT
    query_city AS city,
    COUNT(DISTINCT station_id) AS station_count,
    COUNT(DISTINCT CASE WHEN is_reference_monitor THEN station_id END) AS reference_monitor_count,
    COUNT(DISTINCT provider) AS provider_count,
    COUNT(DISTINCT CASE WHEN lat IS NOT NULL AND lon IS NOT NULL THEN station_id END) AS geocoded_station_count
FROM source
GROUP BY query_city
