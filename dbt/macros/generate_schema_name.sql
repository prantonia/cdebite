{#
    Datasets per layer: staging, intermediate, snapshots, marts.
    The dev target prefixes them with dev_ so experiments never touch what the dashboard reads.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- set layer = custom_schema_name | trim if custom_schema_name is not none else target.schema -%}
    {%- if target.name == 'prod' -%}{{ layer }}{%- else -%}dev_{{ layer }}{%- endif -%}
{%- endmacro %}
