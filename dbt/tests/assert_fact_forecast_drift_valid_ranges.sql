select *
from {{ ref('fact_forecast_drift') }}
where lead_time_hours <= 0 or abs_temp_drift < 0