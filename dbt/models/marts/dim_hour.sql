{{ config(materialized='table') }}

with hours as (
    select explode(sequence(0,23)) as hour_key
)
select hour_key,
case when hour_key between 5 and 11 then 'Morning'
     when hour_key between 12 and 15 then 'Afternoon'
     when hour_key between 16 and 19 then 'Evening'
     when (hour_key between 20 and 23 or hour_key between 0 and 4) then 'Night'
end as day_part
from hours