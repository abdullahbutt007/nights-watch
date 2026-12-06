{#- When the row was built. Trino's current_timestamp has millisecond precision, which Iceberg
    doesn't store (it takes microseconds or nanoseconds). A full rebuild converts it silently, but an
    incremental MERGE's temp table rejects it, so every model casts explicitly. -#}
{% macro built_at() -%}
    cast(current_timestamp as timestamp(6) with time zone)
{%- endmacro %}
