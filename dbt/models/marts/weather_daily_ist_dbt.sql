select
    to_date(from_utc_timestamp(time,'Asia/Kolkata')) as date,
    round(avg(temperature_2m), 2) as avg_temp,
    round(max(apparent_temperature),2) as max_feels_like,
    round(sum(rain),2) as total_rain
from {{ ref('stg_ranked_weather') }}
group by date;