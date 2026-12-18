{{ config(materialized = 'table') }} 

with 
  all_rows as (
    select 
      fh.date_key, 
      fh.hour_key, 
      fh.run_key, 
      date_add(hour, fh.hour_key, fh.date_key) as forecast_ts, 
      date_add(
        hour, dw.run_hour_key, dw.run_date_key
      ) as run_ts, 
      date_diff(hour, run_ts, forecast_ts) as lead_time_hours, 
      fh.temperature_2m 
    from 
      {{ref('fact_weather_hourly') }} fh 
      join {{ref('dim_weather_run') }} dw on fh.run_key = dw.run_key 
    where 
      date_diff(
        hour, 
        date_add(
          hour, dw.run_hour_key, dw.run_date_key
        ), 
        date_add(hour, fh.hour_key, fh.date_key)
      ) > 0
  ), 
  latest as (
    select 
      * 
    except 
      (rn) 
    from 
      (
        select 
          date_key, 
          hour_key, 
          temperature_2m as latest_temp, 
          row_number() over (
            partition by date_key, 
            hour_key 
            order by 
              run_key desc
          ) as rn 
        from 
          {{ref('fact_weather_hourly') }}
      ) 
    where 
      rn = 1
  ), 
  final as (
    select 
      a.date_key, 
      a.hour_key, 
      a.run_key, 
      a.lead_time_hours, 
      a.temperature_2m, 
      l.latest_temp, 
      (l.latest_temp - a.temperature_2m) as temp_drift, 
      abs(temp_drift) as abs_temp_drift 
    from 
      all_rows a 
      join latest l on a.date_key = l.date_key 
      and a.hour_key = l.hour_key
  ) 
select 
  * 
from 
  final

