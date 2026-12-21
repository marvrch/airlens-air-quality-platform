-- Fails when a populated PM2.5 concentration is outside the defensible
-- 0 to 1000 ug/m3 teaching range.

SELECT *
FROM {{ ref('mart_city_air_quality') }}
WHERE pm25_ugm3 IS NOT NULL
AND (pm25_ugm3 < 0 OR pm25_ugm3 > 1000)