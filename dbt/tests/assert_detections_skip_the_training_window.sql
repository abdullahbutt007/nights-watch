-- Detectors must never fire on the days they learned "normal" from.
select alert_id, detector, event_date
from {{ ref('alerts') }}
where event_date <= date '{{ var("baseline_until") }}'
