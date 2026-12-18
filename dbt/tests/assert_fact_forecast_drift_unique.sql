select date_key,
hour_key, 
run_key
from {{ ref('fact_forecast_drift') }}
group by date_key, hour_key, run_key
having count(*) > 1