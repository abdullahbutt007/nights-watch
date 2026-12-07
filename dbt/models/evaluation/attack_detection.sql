{#- One row per real attack: was it caught, by which detectors, and how quickly. -#}
with first_hit as (
    select attack_id,
           min(detected_at)                                               as first_detected_at,
           count(distinct alert_id)                                       as alerts,
           array_join(array_sort(array_agg(distinct detector)), ', ')     as detectors,
           max(case severity when 'critical' then 4 when 'high' then 3 when 'medium' then 2 else 1 end) as top_severity_rank
    from {{ ref('alert_matches') }}
    group by attack_id
)

select
    g.attack_id,
    g.attack_type,
    g.description,
    g.start_time,
    g.end_time,
    g.event_count                                                         as attack_events,
    f.attack_id is not null                                               as detected,
    coalesce(f.alerts, 0)                                                 as alerts,
    f.detectors,
    cast(case f.top_severity_rank when 4 then 'critical' when 3 then 'high' when 2 then 'medium' when 1 then 'low' end
         as varchar)                                                      as top_severity,
    f.first_detected_at,
    round(date_diff('second', g.start_time, f.first_detected_at) / 60e0, 1) as minutes_to_detect,
    {{ built_at() }}                                                     as built_at
from {{ source('evaluation', 'ground_truth') }} g
left join first_hit f on f.attack_id = g.attack_id
