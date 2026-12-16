select * from
{{ ref('fact_weather_daily_aggregate')}}
where avg_temp < -50 or avg_temp > 50 
    or total_rain < 0
    or max_feels_like < -70 or max_feels_like > 70