{#- Per detector: how many alerts, how many were real (precision), how many attacks it caught. -#}
with per_alert as (
    select a.alert_id, a.detector, a.event_date,
           exists (select 1 from {{ ref('alert_matches') }} m where m.alert_id = a.alert_id) as is_true
    from {{ ref('alerts') }} a
),

caught as (
    select detector, count(distinct attack_id) as attacks_caught
    from {{ ref('alert_matches') }} group by detector
),

totals as (
    select count(*) as attacks from {{ source('evaluation', 'ground_truth') }}
),

days as (
    select count(distinct event_date) as days from {{ ref('alerts') }}
)

select
    p.detector,
    count(*)                                                              as alerts,
    count_if(p.is_true)                                                   as true_alerts,
    count_if(not p.is_true)                                               as false_alerts,
    round(1e0 * count_if(p.is_true) / count(*), 3)                        as precision,
    coalesce(max(c.attacks_caught), 0)                                    as attacks_caught,
    max(t.attacks)                                                        as attacks_total,
    round(1e0 * count_if(not p.is_true) / max(d.days), 2)                 as false_alerts_per_day,
    {{ built_at() }}                                                     as built_at
from per_alert p
left join caught c on c.detector = p.detector
cross join totals t
cross join days d
group by p.detector
