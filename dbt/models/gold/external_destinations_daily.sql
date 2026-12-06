{#-
  Every outside IP Meridian talked to, per day: how many of our machines, how much data out, and
  the domain name it was looked up as. A destination contacted by ONE machine that receives lots
  of data, or that's new today, is where exfiltration and command-and-control show up.
-#}
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['event_date', 'dst_ip'],
    on_schema_change='append_new_columns',
    properties={'partitioning': "ARRAY['event_date']"}
) }}

with flows as (
    select * from {{ ref('stg_events') }}
    where event_type = 'network' and not dst_internal and dst_ip is not null {{ since_last_load('event_date') }}
),

names as (  -- what our own DNS resolver answered for each IP that day
    select event_date, dns_answer as dst_ip, max(dns_query) as domain, count(*) as lookups
    from {{ ref('stg_events') }}
    where event_type = 'dns' and dns_answer is not null {{ since_last_load('event_date') }}
    group by event_date, dns_answer
),

daily as (
    select
        event_date,
        dst_ip,
        count(*)                              as flows,
        count(distinct src_host)              as internal_hosts,
        coalesce(sum(bytes_out), 0)           as bytes_out,
        coalesce(sum(bytes_in), 0)            as bytes_in,
        max(bytes_out)                        as max_flow_bytes_out,
        min(event_time)                       as first_seen,
        max(event_time)                       as last_seen,
        count(distinct hour_of_day)           as active_hours,
        count_if(hour_of_day < 7 or hour_of_day >= 20) as off_hours_flows,
        max(app_protocol)                     as app_protocol
    from flows
    group by event_date, dst_ip
)

{% if is_incremental() %}
, seen_before as (  -- first day each destination appears in what's already loaded
    select dst_ip, min(event_date) as first_date from {{ this }} group by dst_ip
)
{% endif %}

select
    d.*,
    n.domain,
    coalesce(n.lookups, 0)                                                   as dns_lookups,
    {% if is_incremental() -%}
    (p.first_date is null or d.event_date <= p.first_date)                   as first_day_seen,
    {%- else -%}
    d.event_date = min(d.event_date) over (partition by d.dst_ip)            as first_day_seen,
    {%- endif %}
    {{ built_at() }}                                                        as built_at
from daily d
left join names n on n.event_date = d.event_date and n.dst_ip = d.dst_ip
{% if is_incremental() %}left join seen_before p on p.dst_ip = d.dst_ip{% endif %}
