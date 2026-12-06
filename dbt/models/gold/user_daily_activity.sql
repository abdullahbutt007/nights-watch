{#-
  Per person, per day: logins, failures, and how they touched the file shares. Includes reads from
  shares owned by OTHER departments, and reads outside working hours (both classic insider signals).
-#}
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['event_date', 'username'],
    on_schema_change='append_new_columns',
    properties={'partitioning': "ARRAY['event_date']"}
) }}

with e as (
    select e.*, u.dept as home_dept, s.dept as share_dept
    from {{ ref('stg_events') }} e
    join {{ ref('users') }} u on u.username = e.username
    left join {{ ref('share_departments') }} s on s.share = e.file_share
    where true {{ since_last_load('e.event_date') }}
)

select
    event_date,
    username,
    max(home_dept)                                                              as home_dept,
    count_if(event_type = 'auth' and auth_outcome = 'SUCCESS')                  as logins,
    count_if(event_type = 'auth' and auth_outcome = 'FAILURE')                  as login_failures,
    count_if(event_type = 'auth' and log_source = 'vpn-gw01')                   as vpn_auth_events,
    count_if(event_type = 'file' and file_action = 'READ')                      as file_reads,
    coalesce(sum(case when file_action = 'READ' then file_bytes end), 0)        as file_bytes_read,
    count_if(event_type = 'file' and file_action in ('WRITE', 'DELETE', 'RENAME')) as file_changes,
    count(distinct file_share)                                                  as shares_accessed,
    count_if(file_action = 'READ' and share_dept not in (home_dept, 'ALL'))     as cross_department_reads,
    count_if(file_action = 'READ' and (hour_of_day < 7 or hour_of_day >= 20))   as off_hours_file_reads,
    array_join(array_sort(array_agg(distinct file_share) filter (where file_share is not null)), ',')
                                                                                as shares,
    min(event_time)                                                             as first_activity,
    max(event_time)                                                             as last_activity,
    {{ built_at() }}                                                           as built_at
from e
group by event_date, username
