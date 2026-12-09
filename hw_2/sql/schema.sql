CREATE SCHEMA IF NOT EXISTS stg;

CREATE TABLE IF NOT EXISTS stg.batches (
    batch_id INT PRIMARY KEY,
    data jsonb NOT NULL,
    processed_dttm TIMESTAMPTZ
);

CREATE SCHEMA IF NOT EXISTS ods;

CREATE TABLE IF NOT EXISTS ods.observations (
    country_code TEXT NOT NULL,
    year INT NOT NULL,
    indicator TEXT NOT NULL,
    country_name TEXT NOT NULL,
    value NUMERIC,
    batch_id INT NOT NULL,
    PRIMARY KEY (country_code, year, indicator)
);
