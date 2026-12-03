with ranked as (
select *, row_number() over (partition by time order by fetched_at desc) as rn
from {{ source('weather', 'weather_hourly_raw') }} )
select * except(rn) from ranked where rn=1