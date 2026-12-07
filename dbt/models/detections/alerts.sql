{#-
  Every alert from every detector, in one table: what fired, how serious, who/what it's about,
  when the evidence starts and ends, when the detector could first have fired, and a one-line
  plain-English explanation an analyst can act on.

  Incremental MERGE on alert_id (detector + entity + day): re-running a day replaces its alerts.
-#}
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='alert_id',
    on_schema_change='append_new_columns',
    properties={'partitioning': "ARRAY['event_date']"}
) }}

{%- set detectors = ['det_password_spray', 'det_exfiltration', 'det_unusual_share_access',
                     'det_lateral_movement', 'det_dns_beaconing', 'det_behaviour_anomaly'] %}

with all_alerts as (
    {%- for d in detectors %}
    select * from {{ ref(d) }}
    {%- if not loop.last %}
    union all
    {%- endif %}
    {%- endfor %}
)

select  -- explicit types: string literals are fixed-length varchar(n) in Trino, which Iceberg won't store
    cast(alert_id as varchar)                                               as alert_id,
    cast(detector as varchar)                                               as detector,
    cast(severity as varchar)                                               as severity,
    case severity when 'critical' then 4 when 'high' then 3 when 'medium' then 2 else 1 end as severity_rank,
    event_date,
    cast(entity_type as varchar)                                            as entity_type,
    cast(entity as varchar)                                                 as entity,
    cast(device as varchar)                                                 as device,
    cast(username as varchar)                                               as username,
    cast(src_ip as varchar)                                                 as src_ip,
    cast(remote as varchar)                                                 as remote,
    first_seen,
    detected_at,
    last_seen,
    cast(observed as double)                                                as observed,
    cast(expected as double)                                                as expected,
    cast(summary as varchar)                                                as summary,
    {{ built_at() }}                                                        as built_at
from all_alerts
