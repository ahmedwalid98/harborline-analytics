{% macro generate_schema_name(custom_schema_name, node) -%}

    {%- set default_schema = target.schema -%}
    {%- if custom_schema_name is none -%}

        {%- set resolved_schema = default_schema -%}

    {%- else -%}

        {%- set resolved_schema = custom_schema_name | trim -%}

    {%- endif -%}

    {%- if resolved_schema in ['silver', 'gold', 'dbt_test__audit'] -%}

        {{ resolved_schema }}

    {%- else -%}

        {{ exceptions.raise_compiler_error("Invalid schema name. Got: " ~ resolved_schema) }}

    {%- endif -%}
{%- endmacro %}
