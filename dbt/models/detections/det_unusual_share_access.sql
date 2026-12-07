{#-
  UNUSUAL SHARE ACCESS: someone reading files from another department's share that they never
  touched in training. Out-of-hours reading on its own is NOT used: night owls do that every week.

  detected_at: the Nth such read.
-#}
with reads as (
    select e.username, e.event_date, e.event_time, e.hour_of_day, e.file_share, e.src_host,
           u.dept as home_dept, s.dept as share_dept
    from {{ ref('stg_events') }} e
    join {{ ref('users') }} u on u.username = e.username
    left join {{ ref('share_departments') }} s on s.share = e.file_share
    where e.event_type = 'file' and e.file_action = 'READ'
      and {{ in_detection_window('e.event_date') }}
),

unusual as (
    select r.*,
           row_number() over (partition by r.username, r.event_date order by r.event_time) as n
    from reads r
    left join {{ ref('training_user_shares') }} t on t.username = r.username and t.share = r.file_share
    where t.share is null                                     -- never read it in training
      and coalesce(r.share_dept, 'ALL') not in (r.home_dept, 'ALL')   -- and it belongs to another team
)

select
    {{ alert_id('unusual_share_access', 'username', 'event_date') }}         as alert_id,
    'unusual_share_access'                                                   as detector,
    case when count_if(hour_of_day < 7 or hour_of_day >= 20) > 0 then 'high' else 'medium' end as severity,
    event_date,
    'user'                                                                   as entity_type,
    username                                                                 as entity,
    max(src_host)                                                            as device,
    username,
    cast(null as varchar)                                                    as src_ip,
    'share:' || max(file_share)                                              as remote,
    min(event_time)                                                          as first_seen,
    max(case when n = {{ var('share_min_reads') }} then event_time end)      as detected_at,
    max(event_time)                                                          as last_seen,
    cast(count(*) as double)                                                 as observed,
    cast(0 as double)                                                        as expected,
    username || ' (' || max(home_dept) || ') read ' || cast(count(*) as varchar) || ' files from the '
      || max(file_share) || ' share, which belongs to ' || max(share_dept) || ' and which they had never opened before'
      || case when count_if(hour_of_day < 7 or hour_of_day >= 20) > 0
              then '; ' || cast(count_if(hour_of_day < 7 or hour_of_day >= 20) as varchar) || ' of them out of hours.'
              else '.' end                                                   as summary
from unusual
group by username, event_date
having count(*) >= {{ var('share_min_reads') }}
