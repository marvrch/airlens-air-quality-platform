WITH source AS (
    SELECT
        *
    FROM {{ source('airlens_core', 'silver_weather') }}
)
SELECT
    CAST(city AS STRING) AS city,
    CAST(measured_at_utc AS TIMESTAMP) AS measured_at_utc,
    CAST(temp_c AS double) AS temp_c,
    CAST(humidity_pct AS DOUBLE) AS humidity_pct,
    CAST(wind_ms AS DOUBLE) AS wind_ms,
    CAST(conditions AS STRING) AS conditions
FROM source