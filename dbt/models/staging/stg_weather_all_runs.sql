select *
from {{ source('weather', 'weather_hourly_raw') }}