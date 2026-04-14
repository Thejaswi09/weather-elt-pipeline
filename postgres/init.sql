-- postgres/init.sql
-- Runs automatically on first Postgres container startup

-- Create Airflow's metadata database
CREATE DATABASE airflow_db;

-- Switch to our data warehouse
\c warehouse;

-- Create the 3 schema layers
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS marts;

-- Raw landing table
CREATE TABLE IF NOT EXISTS raw.weather_raw (
    id               SERIAL PRIMARY KEY,
    city             TEXT NOT NULL,
    latitude         NUMERIC,
    longitude        NUMERIC,
    timestamp_utc    TIMESTAMP NOT NULL,
    temperature_c    NUMERIC,
    humidity_pct     NUMERIC,
    windspeed_kmh    NUMERIC,
    precipitation_mm NUMERIC,
    weathercode      INTEGER,
    ingested_at      TIMESTAMP DEFAULT NOW()
);

-- Index for fast lookups
CREATE INDEX IF NOT EXISTS idx_weather_raw_ts_city
    ON raw.weather_raw(timestamp_utc, city);

-- Prevent duplicate loads (same city + hour = conflict)
CREATE UNIQUE INDEX IF NOT EXISTS idx_weather_raw_unique
    ON raw.weather_raw(city, timestamp_utc);
