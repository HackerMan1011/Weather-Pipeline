{{ config(materialized='table') }}

with latest as (
    select *, row_number() over (partition by date_key, hour_key order by run_key desc) as rn
    from {{ ref('fact_weather_hourly')}}
) 
select date_key,
    round(avg(temperature_2m), 2) as avg_temp,
    round(max(apparent_temperature),2) as max_feels_like,
    round(sum(rain),2) as total_rain 
    from latest where rn=1
    group by date_key