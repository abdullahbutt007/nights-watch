-- Every event from a Meridian device in silver is counted exactly once in device_hourly_activity.
-- Returns the days where the two disagree (the test passes when it returns nothing).
with silver as (
    select cast(event_time as date) as day, count(*) as events
    from {{ source('silver', 'events') }}
    where src_asset_type is not null
    group by 1
),
gold as (
    select event_date as day, sum(events) as events
    from {{ ref('device_hourly_activity') }}
    group by 1
)
select coalesce(s.day, g.day) as day, s.events as silver_events, g.events as gold_events
from silver s
full outer join gold g on g.day = s.day
where coalesce(s.events, -1) <> coalesce(g.events, -1)
