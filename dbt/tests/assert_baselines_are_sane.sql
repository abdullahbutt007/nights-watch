-- Baselines: non-negative statistics, max at least the average, and some history behind each one.
select *
from {{ ref('device_baselines') }}
where observed_hours < 1
   or avg_events < 0 or sd_events < 0
   or max_events < avg_events
   or active_hours > observed_hours
