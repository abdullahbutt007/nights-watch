{#-
  Incremental window for daily models: with var('run_date') the staging model already limits the
  input to that day; without it, re-read from the latest day already loaded (it may be partial).
-#}
{% macro since_last_load(date_column, target_column='event_date') -%}
  {%- if is_incremental() and not var('run_date') -%}
    and {{ date_column }} >= (select coalesce(max({{ target_column }}), date '1970-01-01') from {{ this }})
  {%- endif -%}
{%- endmacro %}
