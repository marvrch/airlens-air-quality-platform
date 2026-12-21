-- Fails when a source is assigned another provider's AQI scale.

SELECT *
FROM {{ ref('mart_city_air_quality') }}
WHERE (source = 'openweather' AND aqi_scale <> 'openweather-1-5')
OR (source = 'waqi' AND aqi_scale <> 'us-epa-0-500')
OR source NOT IN ('openweather', 'waqi')