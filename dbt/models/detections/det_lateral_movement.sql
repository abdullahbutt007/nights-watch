{#-
  LATERAL MOVEMENT: a device reaching several machines on admin ports (SMB/RPC/RDP/SSH) that it
  never reached in training. The monitoring server touches every machine every 5 minutes, but on
  SNMP, not admin ports, so it doesn't trip this.

  detected_at: the moment the Nth new machine was reached.
-#}
with admin as (
    select e.src_host, e.event_date, e.event_time, coalesce(e.dst_host, e.dst_ip) as destination,
           e.dst_port, e.bytes_in
    from {{ ref('stg_events') }} e
    where e.event_type = 'network' and e.dst_internal and e.dst_port in (22, 135, 445, 3389)
      and e.src_host is not null
      and {{ in_detection_window('e.event_date') }}
),

new_pairs as (
    select a.*
    from admin a
    left join {{ ref('training_admin_pairs') }} t on t.src_host = a.src_host and t.destination = a.destination
    where t.destination is null
),

first_contact as (  -- each new machine, numbered in the order it was first reached
    select src_host, event_date, destination, min(event_time) as first_at,
           row_number() over (partition by src_host, event_date order by min(event_time)) as k
    from new_pairs group by src_host, event_date, destination
),

logins as (  -- NTLM attempts from the same device to the machines it probed
    select src_host, event_date,
           count_if(auth_outcome = 'FAILURE') as failed_logins,
           count_if(auth_outcome = 'SUCCESS') as successful_logins
    from {{ ref('stg_events') }}
    where event_type = 'auth' and auth_method = 'ntlm' and {{ in_detection_window('event_date') }}
    group by src_host, event_date
),

per_device as (
    select n.src_host, n.event_date,
           count(distinct n.destination)                                   as new_destinations,
           count(*)                                                        as attempts,
           count_if(n.bytes_in = 0)                                        as refused,
           min(n.event_time)                                               as first_seen,
           max(n.event_time)                                               as last_seen
    from new_pairs n
    group by n.src_host, n.event_date
    having count(distinct n.destination) >= {{ var('lateral_min_new_destinations') }}
)

select
    {{ alert_id('lateral_movement', 'p.src_host', 'p.event_date') }}         as alert_id,
    'lateral_movement'                                                       as detector,
    case when coalesce(l.successful_logins, 0) > 0 then 'critical' else 'high' end as severity,
    p.event_date,
    'device'                                                                 as entity_type,
    p.src_host                                                               as entity,
    p.src_host                                                               as device,
    cast(null as varchar)                                                    as username,
    cast(null as varchar)                                                    as src_ip,
    cast(null as varchar)                                                    as remote,
    p.first_seen,
    f.first_at                                                               as detected_at,
    p.last_seen,
    cast(p.new_destinations as double)                                       as observed,
    cast(0 as double)                                                        as expected,
    p.src_host || ' reached ' || cast(p.new_destinations as varchar)
      || ' machines on admin ports (SMB/RPC/RDP/SSH) that it had never connected to before: '
      || cast(p.attempts as varchar) || ' attempts, ' || cast(p.refused as varchar) || ' refused'
      || case when coalesce(l.failed_logins, 0) + coalesce(l.successful_logins, 0) > 0
              then ', plus ' || cast(l.failed_logins as varchar) || ' failed and '
                   || cast(l.successful_logins as varchar) || ' successful NTLM logins'
              else '' end || '.'                                             as summary
from per_device p
left join logins l on l.src_host = p.src_host and l.event_date = p.event_date
left join first_contact f
  on f.src_host = p.src_host and f.event_date = p.event_date and f.k = {{ var('lateral_min_new_destinations') }}
