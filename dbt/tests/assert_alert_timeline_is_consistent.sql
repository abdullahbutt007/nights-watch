-- An alert can't fire before its first piece of evidence, or after its last.
select alert_id, detector, first_seen, detected_at, last_seen
from {{ ref('alerts') }}
where detected_at < first_seen or detected_at > last_seen or last_seen < first_seen
