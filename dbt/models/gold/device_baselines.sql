{#-
  What's normal for each device, for each hour of the day, on weekdays vs weekends.

  Built on a DENSE grid (every device x every hour in the window), so the hours a device was
  silent count as zeros. Averaging only active hours would overstate "normal" activity.
-#}
{{ config(materialized='table') }}

with hourly as (
    select * from {{ ref('device_hourly_activity') }}
    {% if var('baseline_until') %}where event_date <= date '{{ var("baseline_until") }}'{% endif %}
),

hours as (
    -- Spark writes event times as instants (timestamp WITH time zone); Trino's sequence() only
    -- steps through plain timestamps. So: step in UTC wall-clock time, then turn each hour back
    -- into an instant so it joins to the hourly table.
    select with_timezone(h, 'UTC') as hour_start
    from unnest(sequence(
        cast((select min(hour_start) from hourly) at time zone 'UTC' as timestamp(6)),
        cast((select max(hour_start) from hourly) at time zone 'UTC' as timestamp(6)),
        interval '1' hour
    )) as t(h)
),

devices as (
    select hostname as src_host, max(asset_type) as asset_type, max(dept) as dept, max(owner) as owner
    from {{ ref('assets') }}
    group by hostname
),

grid as (
    select
        d.src_host, d.asset_type, d.dept, d.owner, h.hour_start,
        hour(h.hour_start)                     as hour_of_day,
        day_of_week(h.hour_start) in (6, 7)    as is_weekend,
        coalesce(a.events, 0)                  as events,
        coalesce(a.bytes_out, 0)               as bytes_out,
        coalesce(a.external_destinations, 0)   as external_destinations,
        coalesce(a.external_bytes_out, 0)      as external_bytes_out,
        coalesce(a.internal_destinations, 0)   as internal_destinations,
        coalesce(a.distinct_ports, 0)          as distinct_ports,
        coalesce(a.admin_protocol_flows, 0)    as admin_protocol_flows,
        coalesce(a.auth_failures, 0)           as auth_failures,
        coalesce(a.file_reads, 0)              as file_reads,
        coalesce(a.distinct_shares, 0)         as distinct_shares,
        coalesce(a.dns_failures, 0)            as dns_failures,
        coalesce(a.distinct_domains, 0)        as distinct_domains
    from devices d
    cross join hours h
    left join hourly a on a.src_host = d.src_host and a.hour_start = h.hour_start
)

select
    src_host,
    max(asset_type)                    as asset_type,
    max(dept)                          as dept,
    max(owner)                         as owner,
    hour_of_day,
    is_weekend,
    count(*)                           as observed_hours,
    count_if(events > 0)               as active_hours,
    {%- for m in ['events', 'bytes_out', 'external_destinations', 'external_bytes_out',
                  'internal_destinations', 'distinct_ports', 'admin_protocol_flows', 'auth_failures',
                  'file_reads', 'distinct_shares', 'dns_failures', 'distinct_domains'] %}
    avg({{ m }})                       as avg_{{ m }},
    coalesce(stddev_samp({{ m }}), 0)  as sd_{{ m }},
    max({{ m }})                       as max_{{ m }},
    {%- endfor %}
    {{ built_at() }}                  as built_at
from grid
group by src_host, hour_of_day, is_weekend
