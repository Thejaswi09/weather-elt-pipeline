-- dbt/models/marts/weather_summary.sql
-- City-level summary across all days. One row per city.

{{ config(materialized='table') }}

with daily as (
    select * from {{ ref('weather_daily') }}
    where is_partial_day = false
),

summary as (
    select
        city,
        min(date_day)                                                    as data_from,
        max(date_day)                                                    as data_through,
        count(*)                                                         as total_days,
        round(avg(avg_temp_c)::numeric, 2)                               as overall_avg_temp_c,
        round(min(min_temp_c)::numeric, 2)                               as record_low_c,
        round(max(max_temp_c)::numeric, 2)                               as record_high_c,
        round(avg(total_precipitation_mm)::numeric, 2)                   as avg_daily_rain_mm,
        sum(case when total_precipitation_mm > 0 then 1 else 0 end)      as rainy_days,
        round(avg(avg_windspeed_kmh)::numeric, 1)                        as avg_wind_kmh,
        round(max(max_windspeed_kmh)::numeric, 1)                        as peak_wind_kmh,
        mode() within group (order by dominant_condition)                as most_common_condition
    from daily
    group by city
)

select
    city,
    data_from,
    data_through,
    total_days,
    overall_avg_temp_c,
    round((overall_avg_temp_c * 9.0/5.0 + 32)::numeric, 1)              as overall_avg_temp_f,
    record_low_c,
    record_high_c,
    avg_daily_rain_mm,
    rainy_days,
    round((rainy_days::float / nullif(total_days,0) * 100)::numeric, 1)  as rainy_day_pct,
    avg_wind_kmh,
    peak_wind_kmh,
    most_common_condition,
    rank() over (order by overall_avg_temp_c desc)                       as temp_rank
from summary
order by temp_rank
