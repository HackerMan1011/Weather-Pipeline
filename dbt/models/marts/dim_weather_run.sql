{{ config(materialized='table') }}

select distinct fetched_at as run_key,
       to_date(from_utc_timestamp(fetched_at,'Asia/Kolkata')) as run_date_key,
       hour(from_utc_timestamp(fetched_at,'Asia/Kolkata')) as run_hour_key
 from {{ ref('stg_weather_all_runs') }}      
