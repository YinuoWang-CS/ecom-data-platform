{# dbt 默认会把 schema 叫作 dbt_staging、dbt_marts。改成直接叫 staging、marts，更好认 #}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {{ custom_schema_name | trim if custom_schema_name else target.schema }}
{%- endmacro %}
