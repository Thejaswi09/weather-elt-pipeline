-- dbt/models/marts/weather_daily.sql
-- Daily weather summary per city. One row per (city, date).

{{ config(materialized='table') }}

with hourly as (
    select * from {{ ref('stg_weather') }}
),

daily as (
    select
        city,
        date_day,
        round(avg(temperature_c)::numeric, 2)             as avg_temp_c,
        round(min(temperature_c)::numeric, 2)             as min_temp_c,
        round(max(temperature_c)::numeric, 2)             as max_temp_c,
        round((max(temperature_c) - min(temperature_c))::numeric, 2) as temp_range_c,
        round(avg(humidity_pct)::numeric, 1)              as avg_humidity_pct,
        round(avg(windspeed_kmh)::numeric, 1)             as avg_windspeed_kmh,
        round(max(windspeed_kmh)::numeric, 1)             as max_windspeed_kmh,
        round(sum(precipitation_mm)::numeric, 2)          as total_precipitation_mm,
        count(case when precipitation_mm > 0 then 1 end)  as rainy_hours,
        mode() within group (order by weather_condition)  as dominant_condition,
        count(*)                                          as hours_of_data,
        min(ingested_at)                                  as first_ingested_at,
        max(ingested_at)                                  as last_ingested_at
    from hourly
    group by city, date_day
)

select
    md5(city || date_day::text)                               as daily_id,
    city,
    date_day,
    avg_temp_c,
    min_temp_c,
    max_temp_c,
    temp_range_c,
    avg_humidity_pct,
    avg_windspeed_kmh,
    max_windspeed_kmh,
    total_precipitation_mm,
    rainy_hours,
    dominant_condition,
    hours_of_data,
    case when hours_of_data < 24 then true else false end      as is_partial_day,
    first_ingested_at,
    last_ingested_at
from daily
order by date_day desc, city
