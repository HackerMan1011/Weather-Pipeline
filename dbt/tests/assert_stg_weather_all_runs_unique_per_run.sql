select time, fetched_at
from {{ ref('stg_weather_all_runs') }}
group by time, fetched_at
having count(*) > 1