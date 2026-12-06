-- Within each device-hour, the four per-type counts must add up to the total.
select src_host, hour_start, events, network_events, dns_queries, auth_events, file_events
from {{ ref('device_hourly_activity') }}
where events <> network_events + dns_queries + auth_events + file_events
