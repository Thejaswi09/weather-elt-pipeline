-- dbt/models/staging/stg_weather.sql
-- Cleans and types raw weather data. One row per city per hour.

{{ config(materialized='view') }}

with source as (
    select * from {{ source('raw', 'weather_raw') }}
),

cleaned as (
    select
        id,
        city,
        latitude::float                             as latitude,
        longitude::float                            as longitude,
        timestamp_utc::timestamptz                  as timestamp_utc,
        date_trunc('day', timestamp_utc)::date       as date_day,
        extract(hour from timestamp_utc)::int        as hour_of_day,
        temperature_c::float                        as temperature_c,
        humidity_pct::float                         as humidity_pct,
        windspeed_kmh::float                        as windspeed_kmh,
        precipitation_mm::float                     as precipitation_mm,
        weathercode::int                            as weathercode,

        case
            when weathercode = 0             then 'Clear Sky'
            when weathercode in (1, 2, 3)    then 'Partly Cloudy'
            when weathercode in (45, 48)     then 'Fog'
            when weathercode between 51 and 55 then 'Drizzle'
            when weathercode between 61 and 67 then 'Rain'
            when weathercode between 71 and 77 then 'Snow'
            when weathercode between 80 and 82 then 'Rain Showers'
            when weathercode between 95 and 99 then 'Thunderstorm'
            else 'Unknown'
        end                                         as weather_condition,

        ingested_at
    from source
    where timestamp_utc is not null
      and city is not null
      and temperature_c is not null
)

select * from cleaned
