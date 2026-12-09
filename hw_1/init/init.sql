CREATE SCHEMA IF NOT EXISTS stg;

CREATE TABLE IF NOT EXISTS stg.country_stats (
    country_code TEXT NOT NULL,
    country_name TEXT NOT NULL,
    year INTEGER NOT NULL,
    population BIGINT,
    gdp_usd NUMERIC,
    gdp_per_capita_usd NUMERIC,
    unemployment_pct NUMERIC,
    loaded_at TIMESTAMP DEFAULT now(),
    PRIMARY KEY (country_code, year)
);