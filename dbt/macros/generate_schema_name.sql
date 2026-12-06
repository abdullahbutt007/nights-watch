{#- Use a model's custom schema exactly as written (gold, reference) instead of dbt's default
    "<target schema>_<custom schema>", so tables land in lake.gold.* and lake.reference.* -#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {{ (custom_schema_name or target.schema) | trim }}
{%- endmacro %}
