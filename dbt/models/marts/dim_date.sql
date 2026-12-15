{{ config(materialized='table') }}

with dates as (
    select explode(sequence(to_date('2026-01-01'),to_date('2027-12-31'),interval 1 day)) as date_key
)
select date_key,
case when dayofweek(date_key) in (1,7) then 'Y'
     else 'N'
end as is_weekend,
date_format(date_key,'EEEE') as day_name,
date_format(date_key,'MMMM') as month_name
from dates