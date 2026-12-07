{#- The headline: attacks caught, how precise the alerts were, and how fast. -#}
with alert_truth as (
    select a.alert_id, a.event_date,
           exists (select 1 from {{ ref('alert_matches') }} m where m.alert_id = a.alert_id) as is_true
    from {{ ref('alerts') }} a
)

select
    (select count(*) from {{ ref('attack_detection') }})                                  as attacks,
    (select count_if(detected) from {{ ref('attack_detection') }})                        as attacks_detected,
    round((select 1e0 * count_if(detected) / count(*) from {{ ref('attack_detection') }}), 3) as recall,
    (select count(*) from alert_truth)                                                    as alerts,
    (select count_if(is_true) from alert_truth)                                           as true_alerts,
    (select count_if(not is_true) from alert_truth)                                       as false_alerts,
    round((select 1e0 * count_if(is_true) / nullif(count(*), 0) from alert_truth), 3)     as precision,
    (select count(distinct event_date) from alert_truth)                                  as days_scored,
    round((select 1e0 * count_if(not is_true) / nullif(count(distinct event_date), 0) from alert_truth), 2)
                                                                                          as false_alerts_per_day,
    (select approx_percentile(minutes_to_detect, 0.5) from {{ ref('attack_detection') }} where detected)
                                                                                          as median_minutes_to_detect,
    (select max(minutes_to_detect) from {{ ref('attack_detection') }} where detected)    as worst_minutes_to_detect,
    {{ built_at() }}                                                                     as built_at
