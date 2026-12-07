{#-
  Every outside address our machines talked to in the training window, and how many machines did.
  Popular services (contacted by dozens of laptops) are not where data gets smuggled out; an address
  almost nobody uses is.
-#}
{{ config(materialized='table') }}

select
    dst_ip,
    count(distinct src_host) as hosts
from {{ source('silver', 'events') }}
where event_type = 'network'
  and not dst_internal
  and src_internal
  and dst_ip is not null
  and {{ in_training_window('cast(event_time as date)') }}
group by dst_ip
