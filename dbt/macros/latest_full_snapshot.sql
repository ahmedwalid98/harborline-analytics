{% macro latest_full_snapshot(source_database, source_table) %}
    {% set query %}
        SELECT run_id
        FROM {{ source('ingestion', 'ingestion_runs') }}
        WHERE source_database = '{{ source_database }}'
        and source_table = '{{ source_table }}'
        and load_mode = 'full'
        and scope_id = 'global'
        and status = 'SUCCESS'
        ORDER BY ingested_at DESC
        LIMIT 1
    {% endset %}

    {{ return(query) }}

{% endmacro %}
