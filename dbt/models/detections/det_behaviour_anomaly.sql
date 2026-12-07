{#-
  BEHAVIOUR ANOMALY: not written for any particular attack. Flags a device-hour where several
  measures are far above what that device normally does at that hour (weekday vs weekend), learned
  from the training window. It's the detector that could catch something nobody anticipated, and
  the one that produces false alarms when set too sensitive (see the README's sensitivity table).

  Score per measure = (observed - normal) / spread, where the spread is floored: a device that
  sent exactly 0 files at 3am every night in training must not score infinity for sending 1.
  detected_at: the end of the hour (the hour must be complete to be scored).
-#}
{%- set metrics = {
    'events':                {'floor': 5,       'label': 'events'},
    'external_bytes_out':    {'floor': 2000000, 'label': 'outside upload', 'mb': true},
    'internal_destinations': {'floor': 2,       'label': 'internal machines contacted'},
    'distinct_ports':        {'floor': 2,       'label': 'distinct ports'},
    'auth_failures':         {'floor': 1,       'label': 'failed logins'},
    'file_reads':            {'floor': 5,       'label': 'file reads'},
    'distinct_shares':       {'floor': 1,       'label': 'file shares'},
    'distinct_domains':      {'floor': 5,       'label': 'distinct DNS names'},
} %}
with scored as (
    select
        h.src_host, h.hour_start, h.event_date, h.hour_of_day, h.dept,
        {%- for m, c in metrics.items() %}
        h.{{ m }}                                                              as obs_{{ m }},
        b.avg_{{ m }}                                                          as avg_{{ m }},
        (h.{{ m }} - b.avg_{{ m }}) / greatest(b.sd_{{ m }}, {{ c.floor }})    as z_{{ m }}{{ "," if not loop.last }}
        {%- endfor %}
    from {{ ref('device_hourly_activity') }} h
    join {{ ref('device_baselines') }} b
      on b.src_host = h.src_host and b.hour_of_day = h.hour_of_day and b.is_weekend = h.is_weekend
    where {{ in_detection_window('h.event_date') }}
),

flagged as (
    select *,
        greatest({% for m in metrics %}z_{{ m }}{{ ", " if not loop.last }}{% endfor %}) as z_max,
        {% for m in metrics %}(case when z_{{ m }} >= {{ var('anomaly_z') }} then 1 else 0 end){{ " + " if not loop.last }}{% endfor %} as hot_metrics
    from scored
)

select
    {{ alert_id('behaviour_anomaly', 'src_host', 'hour_start') }}           as alert_id,
    'behaviour_anomaly'                                                      as detector,
    case when z_max >= {{ var('anomaly_high_z') }} then 'high' else 'medium' end as severity,
    event_date,
    'device'                                                                 as entity_type,
    src_host                                                                 as entity,
    src_host                                                                 as device,
    cast(null as varchar)                                                    as username,
    cast(null as varchar)                                                    as src_ip,
    cast(null as varchar)                                                    as remote,
    hour_start                                                               as first_seen,
    hour_start + interval '1' hour                                           as detected_at,
    hour_start + interval '1' hour                                           as last_seen,
    z_max                                                                    as observed,
    cast({{ var('anomaly_z') }} as double)                                   as expected,
    src_host || ' between ' || cast(hour_of_day as varchar) || ':00 and ' || cast(hour_of_day + 1 as varchar)
      || ':00 behaved unlike itself: '
      || concat_ws('; '
         {%- for m, c in metrics.items() %},
         case when z_{{ m }} >= {{ var('anomaly_z') }} then '{{ c.label }} '
           {%- if c.mb %} || {{ mb('obs_' ~ m) }} || ' (normally ' || {{ mb('avg_' ~ m) }} || ')'
           {%- else %} || cast(obs_{{ m }} as varchar) || ' (normally ' || {{ num1('avg_' ~ m) }} || ')'
           {%- endif %} end
         {%- endfor %}) || '.'                                               as summary
from flagged
where hot_metrics >= {{ var('anomaly_min_metrics') }} or z_max >= {{ var('anomaly_high_z') }}
