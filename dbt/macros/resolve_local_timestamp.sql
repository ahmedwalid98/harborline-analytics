{% macro resolve_local_timestamp(local_ts, time_zone) %}

    {% set utc_ts %}
        convert_timezone({{ time_zone }}, 'UTC', {{ local_ts }})
    {% endset %}

{% set status %}
        CASE
            WHEN {{ local_ts }} IS NULL
                THEN 'source_null'

            WHEN {{ time_zone }} IS NULL OR trim({{ time_zone }}) = ''
                THEN 'unknown_timezone'

            WHEN {{ time_zone }} NOT IN (
                'America/New_York',
                'America/Chicago',
                'America/Los_Angeles',
                'America/Toronto',
                'America/Monterrey'
            )
                THEN 'unsupported_timezone'

            WHEN convert_timezone(
                'UTC', {{ time_zone }}, {{ utc_ts }}
            ) <> {{ local_ts }}
                THEN 'nonexistent_local_time'

            WHEN convert_timezone(
                'UTC', {{ time_zone }}, {{ utc_ts }} + INTERVAL 1 HOUR
            ) = {{ local_ts }}
                OR convert_timezone(
                    'UTC', {{ time_zone }}, {{ utc_ts }} - INTERVAL 1 HOUR
                ) = {{ local_ts }}
                THEN 'ambiguous_local_time'

            ELSE 'converted'
        END
    {% endset %}

    named_struct(
        'utc_timestamp',
        CASE
            WHEN ({{ status }}) = 'converted'
                THEN CAST({{ utc_ts }} AS TIMESTAMP)
            ELSE NULL
        END,
        'status',
        {{ status }}
    )

{% endmacro %}
