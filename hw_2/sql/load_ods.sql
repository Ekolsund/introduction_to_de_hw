WITH batch AS (
    SELECT data FROM stg.batches WHERE batch_id = %(batch_id)s
),
countries AS (
    SELECT
        country ->> 'id' AS id,
        country ->> 'name' AS name,
        country -> 'region' ->> 'id' AS region_code
    FROM batch,
         jsonb_array_elements(data -> 'countries') AS c(country)
),
observations AS (
    SELECT
        observation ->> 'REF_AREA' AS ref_area,
        (observation ->> 'TIME_PERIOD')::INT AS time_period,
        observation ->> 'INDICATOR' AS indicator,
        (observation ->> 'OBS_VALUE')::NUMERIC AS obs_value
    FROM batch,
         jsonb_array_elements(data -> 'observations') AS o(observation)
)
INSERT INTO ods.observations AS tbl (country_code, year, indicator, country_name, value, batch_id)
SELECT 
    c.id, 
    o.time_period, 
    o.indicator, 
    c.name, 
    o.obs_value, 
    %(batch_id)s
FROM observations AS o
    JOIN countries AS c 
        ON c.id = o.ref_area
WHERE c.region_code <> 'NA'
ON CONFLICT (country_code, year, indicator) DO UPDATE
SET country_name = EXCLUDED.country_name,
    value = EXCLUDED.value,
    batch_id = EXCLUDED.batch_id
WHERE tbl.batch_id < EXCLUDED.batch_id;
