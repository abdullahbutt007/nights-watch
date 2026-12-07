{#-
  PASSWORD SPRAY: one outside IP failing to log in, across several accounts, in a day.
  Staff on home broadband fat-finger a password now and then (one failure, then success); in the
  training week no outside IP ever failed more than once in an hour. A spray fails again and again,
  across accounts, and is CRITICAL if the same IP then gets in.

  detected_at: the moment both thresholds were crossed (the Nth failure AND the Mth account).
-#}
with attempts as (
    select src_ip, event_date, event_time, username, auth_outcome
    from {{ ref('stg_events') }}
    where event_type = 'auth' and not src_internal and src_ip is not null
      and {{ in_detection_window('event_date') }}
),

failures as (
    select *, row_number() over (partition by src_ip, event_date order by event_time) as n
    from attempts where auth_outcome = 'FAILURE'
),

accounts as (  -- when each account was first tried, numbered in order
    select src_ip, event_date, username,
           row_number() over (partition by src_ip, event_date order by min(event_time)) as k,
           min(event_time) as first_try
    from failures group by src_ip, event_date, username
),

per_ip as (
    select f.src_ip, f.event_date,
           count(*)                                                       as failures,
           count(distinct f.username)                                     as accounts,
           min(f.event_time)                                              as first_seen,
           max(f.event_time)                                              as last_failure,
           max(case when f.n = {{ var('spray_min_failures') }} then f.event_time end) as nth_failure_at
    from failures f
    group by f.src_ip, f.event_date
),

crossed as (
    select p.*, a.first_try as mth_account_at
    from per_ip p
    left join accounts a
      on a.src_ip = p.src_ip and a.event_date = p.event_date and a.k = {{ var('spray_min_accounts') }}
    where p.failures >= {{ var('spray_min_failures') }} and p.accounts >= {{ var('spray_min_accounts') }}
),

got_in as (
    select src_ip, event_date, min(event_time) as success_at, min(username) as success_user
    from attempts where auth_outcome = 'SUCCESS'
    group by src_ip, event_date
)

select
    {{ alert_id('password_spray', 'c.src_ip', 'c.event_date') }}             as alert_id,
    'password_spray'                                                         as detector,
    case when g.success_at >= c.first_seen then 'critical' else 'high' end   as severity,
    c.event_date,
    'ip'                                                                     as entity_type,
    c.src_ip                                                                 as entity,
    cast(null as varchar)                                                    as device,
    case when g.success_at >= c.first_seen then g.success_user end           as username,
    c.src_ip,
    cast(null as varchar)                                                    as remote,
    c.first_seen,
    greatest(c.nth_failure_at, c.mth_account_at)                             as detected_at,
    greatest(c.last_failure, coalesce(g.success_at, c.last_failure))         as last_seen,
    cast(c.failures as double)                                               as observed,
    cast(1 as double)                                                        as expected,
    cast(c.failures as varchar) || ' failed logins against ' || cast(c.accounts as varchar)
      || ' accounts from outside address ' || c.src_ip || ' in '
      || cast(date_diff('minute', c.first_seen, c.last_failure) as varchar) || ' min'
      || case when g.success_at >= c.first_seen
              then '; it then logged in successfully as ' || g.success_user || '. Treat that account as compromised.'
              else '; no successful login.' end                              as summary
from crossed c
left join got_in g on g.src_ip = c.src_ip and g.event_date = c.event_date
