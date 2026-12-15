{{ config(materialized='table') }}

select to_date(from_utc_timestamp(time,'Asia/Kolkata')) as date_key,
hour(from_utc_timestamp(time,'Asia/Kolkata')) as hour_key,
fetched_at as run_key,
temperature_2m, 
apparent_temperature, 
precipitation_probability, 
rain,
showers
from {{ ref('stg_weather_all_runs')}}