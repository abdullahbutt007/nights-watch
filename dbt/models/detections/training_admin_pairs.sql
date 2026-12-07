{#-
  Which machines each device reached on ADMIN ports (SMB 445, RPC 135, RDP 3389, SSH 22) during the
  training window. Laptops legitimately use some (the file server on 445, the bastion on 22), so
  "uses admin ports" proves nothing. "Uses them to reach a machine it never has before" does.

  Ports, not app_protocol: that column only exists after the firewall upgrade (8 Dec, noon).
-#}
{{ config(materialized='table') }}

select distinct
    src_host,
    coalesce(dst_host, dst_ip) as destination
from {{ source('silver', 'events') }}
where event_type = 'network'
  and dst_internal
  and dst_port in (22, 135, 445, 3389)
  and src_host is not null
  and {{ in_training_window('cast(event_time as date)') }}
