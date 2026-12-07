{#-
  Which alerts were about which real attacks. An alert matches an attack when it names one of the
  attack's entities (the attacker IP, the compromised device, the person, the destination, a target)
  AND its evidence overlaps the attack's time window (give or take var match_tolerance_minutes).
-#}
with attacks as (
    select attack_id, attack_type, start_time, end_time, lower(entity) as entity
    from {{ source('evaluation', 'ground_truth') }}
    cross join unnest(targets || array[actor]) as t(entity)
),

alert_entities as (
    select alert_id, lower(e) as entity
    from {{ ref('alerts') }}
    cross join unnest(array[device, username, src_ip, remote, entity]) as t(e)
    where e is not null
)

select distinct
    a.alert_id,
    k.attack_id,
    k.attack_type,
    a.detector,
    a.severity,
    a.first_seen,
    a.detected_at
from {{ ref('alerts') }} a
join alert_entities ae on ae.alert_id = a.alert_id
join attacks k
  on k.entity = ae.entity
 and a.first_seen <= k.end_time   + interval '{{ var("match_tolerance_minutes") }}' minute
 and a.last_seen  >= k.start_time - interval '{{ var("match_tolerance_minutes") }}' minute
