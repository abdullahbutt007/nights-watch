{#-
  One row per Meridian device per hour it was active: the building block for behavioural baselines.

  Incremental MERGE on (src_host, hour_start): rebuilding a day replaces its rows rather than
  duplicating them, so an Airflow retry or a backfill is always safe to re-run.
-#}
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['src_host', 'hour_start'],
    on_schema_change='append_new_columns',
    properties={'partitioning': "ARRAY['day(hour_start)']"}
) }}

select
    src_host,
    max(src_asset_type)                                                     as asset_type,
    max(src_owner)                                                          as owner,
    max(src_dept)                                                           as dept,
    hour_start,
    max(event_date)                                                         as event_date,
    max(hour_of_day)                                                        as hour_of_day,
    bool_or(is_weekend)                                                     as is_weekend,

    count(*)                                                                as events,
    count_if(event_type = 'network')                                        as network_events,
    count_if(event_type = 'dns')                                            as dns_queries,
    count_if(event_type = 'auth')                                           as auth_events,
    count_if(event_type = 'file')                                           as file_events,

    coalesce(sum(bytes_out), 0)                                             as bytes_out,
    coalesce(sum(bytes_in), 0)                                              as bytes_in,
    count(distinct dst_ip)                                                  as distinct_destinations,
    count(distinct case when event_type = 'network' and dst_internal then dst_ip end)
                                                                            as internal_destinations,
    count(distinct case when event_type = 'network' and not dst_internal then dst_ip end)
                                                                            as external_destinations,
    coalesce(sum(case when event_type = 'network' and not dst_internal then bytes_out end), 0)
                                                                            as external_bytes_out,
    count(distinct dst_port)                                                as distinct_ports,
    count_if(app_protocol in ('smb', 'rdp', 'msrpc'))                       as admin_protocol_flows,

    count_if(event_type = 'auth' and auth_outcome = 'FAILURE')              as auth_failures,
    count_if(event_type = 'file' and file_action = 'READ')                  as file_reads,
    coalesce(sum(case when file_action = 'READ' then file_bytes end), 0)    as file_bytes_read,
    count(distinct file_share)                                              as distinct_shares,
    count_if(event_type = 'dns' and dns_rcode = 'NXDOMAIN')                 as dns_failures,
    count(distinct dns_query)                                               as distinct_domains,

    {{ built_at() }}                                                       as built_at
from {{ ref('stg_events') }}
where src_asset_type is not null          -- Meridian's own devices; outsiders are covered elsewhere
{% if is_incremental() and not var('run_date') %}
  -- no day given: pick up from the last loaded hour (re-merging it, in case it was partial)
  and event_time >= (select max(hour_start) from {{ this }})
{% endif %}
group by src_host, hour_start
