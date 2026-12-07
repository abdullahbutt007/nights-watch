{#- Which file shares each person read during the training window. -#}
{{ config(materialized='table') }}

select distinct
    "user"     as username,
    file_share as share
from {{ source('silver', 'events') }}
where event_type = 'file'
  and file_action = 'READ'
  and "user" is not null
  and {{ in_training_window('cast(event_time as date)') }}
