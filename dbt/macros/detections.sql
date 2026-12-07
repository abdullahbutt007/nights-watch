{#- Detections only ever run on days AFTER the training window (and on one day, when Airflow passes run_date). -#}
{% macro in_detection_window(date_column) -%}
    {{ date_column }} > date '{{ var("baseline_until") }}'
    {%- if var('run_date') %} and {{ date_column }} = date '{{ var("run_date") }}'{% endif %}
{%- endmacro %}

{#- Training rows: the clean window the detectors learn "normal" from. -#}
{% macro in_training_window(date_column) -%}
    {{ date_column }} <= date '{{ var("baseline_until") }}'
{%- endmacro %}

{#- Stable id for an alert: same detector + entity + day always gives the same id, so re-running a
    day replaces its alerts instead of duplicating them. -#}
{% macro alert_id(detector, entity, day) -%}
    to_hex(md5(to_utf8('{{ detector }}' || '|' || {{ entity }} || '|' || cast({{ day }} as varchar))))
{%- endmacro %}

{#- A number as readable text with one decimal: "352.4", "0.8". (A plain cast of a double to
    varchar in Trino gives scientific notation: "3.524E2".) -#}
{% macro num1(x) -%}
    format('%.1f', {{ x }})
{%- endmacro %}

{#- Bytes as a readable "352.4 MB". -#}
{% macro mb(bytes) -%}
    {{ num1(bytes ~ ' / 1e6') }} || ' MB'
{%- endmacro %}
