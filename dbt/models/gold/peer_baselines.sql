{#-
  What's normal for a whole department at each hour: the fallback when one device has too little
  history of its own, and a second opinion ("unusual for FIN-L042" vs "unusual for anyone in Finance").
-#}
{{ config(materialized='table') }}

select
    dept,
    hour_of_day,
    is_weekend,
    count(distinct src_host)           as devices,
    sum(observed_hours)                as observed_device_hours,
    {%- for m in ['events', 'bytes_out', 'external_destinations', 'external_bytes_out',
                  'internal_destinations', 'admin_protocol_flows', 'auth_failures', 'file_reads',
                  'distinct_shares'] %}
    avg(avg_{{ m }})                   as avg_{{ m }},
    max(max_{{ m }})                   as max_{{ m }},
    {%- endfor %}
    {{ built_at() }}                  as built_at
from {{ ref('device_baselines') }}
where asset_type = 'laptop'
group by dept, hour_of_day, is_weekend
