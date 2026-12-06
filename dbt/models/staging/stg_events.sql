{#-
  Silver events, renamed and given the time attributes every gold model needs.
  With var('run_date') set (Airflow does this), only that day is read, so a daily build or a
  backfill touches one partition instead of the whole table.
-#}
select
    event_id,
    event_type,
    event_time,
    cast(event_time as date)                as event_date,
    date_trunc('hour', event_time)          as hour_start,
    hour(event_time)                        as hour_of_day,
    day_of_week(event_time) in (6, 7)       as is_weekend,
    log_source,
    src_ip,
    src_host,
    src_internal,
    src_asset_type,
    src_owner,
    src_dept,
    "user"                                  as username,
    user_known,
    user_dept,
    dst_ip,
    dst_host,
    dst_port,
    dst_internal,
    protocol,
    app_protocol,
    bytes_out,
    bytes_in,
    duration_ms,
    auth_method,
    auth_outcome,
    failure_reason,
    dns_query,
    dns_qtype,
    dns_rcode,
    dns_answer,
    file_share,
    file_path,
    file_action,
    file_bytes
from {{ source('silver', 'events') }}
{% if var('run_date') %}
where event_time >= timestamp '{{ var("run_date") }} 00:00:00'
  and event_time <  timestamp '{{ var("run_date") }} 00:00:00' + interval '1' day
{% endif %}
