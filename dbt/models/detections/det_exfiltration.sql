{#-
  EXFILTRATION: a device sending a lot of data to an outside address that almost none of our
  machines use. Volume alone would flag the nightly backup (hundreds of MB, but to an INTERNAL
  server); "new destination" alone would miss a repeat visit. Volume + rarity catches both.

  detected_at: the upload that pushed the day's total over the threshold.
-#}
with flows as (
    select src_host, dst_ip, event_date, event_time, bytes_out,
           sum(bytes_out) over (partition by src_host, dst_ip, event_date order by event_time
                                rows between unbounded preceding and current row) as running_bytes
    from {{ ref('stg_events') }}
    where event_type = 'network' and not dst_internal and src_internal
      and src_host is not null and dst_ip is not null
      and {{ in_detection_window('event_date') }}
),

per_pair as (
    select src_host, dst_ip, event_date,
           sum(bytes_out)                                                        as bytes_out,
           count(*)                                                              as flows,
           min(event_time)                                                       as first_seen,
           max(event_time)                                                       as last_seen,
           min(case when running_bytes >= {{ var('exfil_min_bytes') }} then event_time end) as crossed_at
    from flows
    group by src_host, dst_ip, event_date
    having sum(bytes_out) >= {{ var('exfil_min_bytes') }}
),

names as (  -- what our DNS resolver said that address was
    select event_date, dns_answer as dst_ip, max(dns_query) as domain
    from {{ ref('stg_events') }}
    where event_type = 'dns' and dns_answer is not null and {{ in_detection_window('event_date') }}
    group by event_date, dns_answer
),

normal_upload as (  -- the device's biggest hour of outside uploads in training
    select src_host, max(max_external_bytes_out) as max_bytes
    from {{ ref('device_baselines') }}
    group by src_host
)

select
    {{ alert_id('exfiltration', "p.src_host || '>' || p.dst_ip", 'p.event_date') }} as alert_id,
    'exfiltration'                                                           as detector,
    case when coalesce(t.hosts, 0) = 0 then 'critical' else 'high' end       as severity,
    p.event_date,
    'device'                                                                 as entity_type,
    p.src_host                                                               as entity,
    p.src_host                                                               as device,
    cast(null as varchar)                                                    as username,
    cast(null as varchar)                                                    as src_ip,
    coalesce(n.domain, p.dst_ip)                                             as remote,
    p.first_seen,
    p.crossed_at                                                             as detected_at,
    p.last_seen,
    cast(p.bytes_out as double)                                              as observed,
    cast(coalesce(u.max_bytes, 0) as double)                                 as expected,
    p.src_host || ' sent ' || {{ mb('p.bytes_out') }} || ' in ' || cast(p.flows as varchar)
      || ' uploads to ' || coalesce(n.domain || ' (' || p.dst_ip || ')', p.dst_ip)
      || case when coalesce(t.hosts, 0) = 0 then ', an address none of our machines used in the training week'
              else ', an address only ' || cast(t.hosts as varchar) || ' of our machines used in the training week' end
      || '. Its busiest hour of outside uploads in training was ' || {{ mb('coalesce(u.max_bytes, 0)') }} || '.' as summary
from per_pair p
left join {{ ref('training_external_destinations') }} t on t.dst_ip = p.dst_ip
left join names n on n.event_date = p.event_date and n.dst_ip = p.dst_ip
left join normal_upload u on u.src_host = p.src_host
where coalesce(t.hosts, 0) <= {{ var('exfil_max_known_hosts') }}
