select date_key,
hour_key, 
run_key
from {{ ref('fact_weather_hourly') }}
group by date_key, hour_key, run_key
having count(*) > 1