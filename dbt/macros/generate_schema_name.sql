-- Override dbt's default schema naming behaviour.
--
-- By default dbt concatenates the target schema (from profiles.yml) with the
-- custom schema (from dbt_project.yml), e.g. "staging" + "marts" → "staging_marts".
-- We don't want that — we want models to go directly into the schema we declared.
--
-- With this macro:
--   - Models with a custom_schema (staging / marts) → use that name directly
--   - Models without a custom_schema → fall back to the target schema

{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
