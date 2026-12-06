{#-
  Failed logins per source IP per hour, with how many different usernames were tried and whether
  the same source then got in. Many failures across several usernames, followed by a success, is
  the shape of a successful password-guessing attack.
-#}
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['src_ip', 'hour_start'],
    on_schema_change='append_new_columns'
) }}

select
    src_ip,
    hour_start,
    max(event_date)                                                as event_date,
    bool_or(src_internal)                                          as src_internal,
    max(src_host)                                                  as src_host,
    count_if(auth_outcome = 'FAILURE')                             as failures,
    count_if(auth_outcome = 'SUCCESS')                             as successes,
    count(distinct case when auth_outcome = 'FAILURE' then username end) as usernames_tried,
    count(distinct log_source)                                     as systems_targeted,
    array_join(array_sort(array_agg(distinct log_source)), ',')    as systems,
    min(case when auth_outcome = 'FAILURE' then event_time end)    as first_failure,
    max(case when auth_outcome = 'SUCCESS' then event_time end)    as last_success,
    {{ built_at() }}                                              as built_at
from {{ ref('stg_events') }}
where event_type = 'auth' {{ since_last_load('event_date') }}
group by src_ip, hour_start
having count_if(auth_outcome = 'FAILURE') > 0
