{#-
  DNS BEACONING: one device looking up a stream of never-repeating subdomains of one domain
  (data or commands smuggled inside the names), usually on a steady rhythm. In training, no device
  ever looked up more than a couple of distinct names under any one outside domain in a day.

  detected_at: the Nth distinct name. Rhythm (how regular the gaps are) is reported as evidence.
-#}
with lookups as (
    select src_host, event_date, event_time, dns_query,
           regexp_extract(dns_query, '[^.]+\.[^.]+$') as domain
    from {{ ref('stg_events') }}
    where event_type = 'dns' and dns_query like '%.%' and src_host is not null
      and {{ in_detection_window('event_date') }}
),

firsts as (  -- first time each distinct name was asked for, numbered
    select src_host, event_date, domain, dns_query, min(event_time) as first_at,
           row_number() over (partition by src_host, event_date, domain order by min(event_time)) as k
    from lookups group by src_host, event_date, domain, dns_query
),

gaps as (
    select src_host, event_date, domain, event_time,
           to_unixtime(event_time) - to_unixtime(lag(event_time) over (
               partition by src_host, event_date, domain order by event_time)) as gap_s
    from lookups
),

rhythm as (
    select src_host, event_date, domain, avg(gap_s) as mean_gap_s,
           stddev_samp(gap_s) / nullif(avg(gap_s), 0) as gap_cv
    from gaps where gap_s is not null
    group by src_host, event_date, domain
),

per_domain as (
    select src_host, event_date, domain,
           count(*)                  as queries,
           count(distinct dns_query) as names,
           min(event_time)           as first_seen,
           max(event_time)           as last_seen
    from lookups
    group by src_host, event_date, domain
    having count(distinct dns_query) >= {{ var('beacon_min_names') }}
       and count(distinct dns_query) >= {{ var('beacon_min_unique_ratio') }} * count(*)
)

select
    {{ alert_id('dns_beaconing', "p.src_host || '>' || p.domain", 'p.event_date') }} as alert_id,
    'dns_beaconing'                                                          as detector,
    case when r.gap_cv < 0.5 then 'high' else 'medium' end                   as severity,
    p.event_date,
    'device'                                                                 as entity_type,
    p.src_host                                                               as entity,
    p.src_host                                                               as device,
    cast(null as varchar)                                                    as username,
    cast(null as varchar)                                                    as src_ip,
    p.domain                                                                 as remote,
    p.first_seen,
    f.first_at                                                               as detected_at,
    p.last_seen,
    cast(p.names as double)                                                  as observed,
    cast(2 as double)                                                        as expected,
    p.src_host || ' looked up ' || cast(p.names as varchar) || ' different never-repeated names under '
      || p.domain || ' over ' || cast(date_diff('minute', p.first_seen, p.last_seen) as varchar) || ' min, '
      || 'roughly every ' || {{ num1('r.mean_gap_s / 60') }} || ' min'
      || case when r.gap_cv < 0.5 then ' like clockwork (a classic command-and-control beacon).'
              else ' at irregular intervals.' end                            as summary
from per_domain p
left join rhythm r on r.src_host = p.src_host and r.event_date = p.event_date and r.domain = p.domain
left join firsts f
  on f.src_host = p.src_host and f.event_date = p.event_date and f.domain = p.domain
 and f.k = {{ var('beacon_min_names') }}
