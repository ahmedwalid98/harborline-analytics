WITH cte AS (

    SELECT
        *,

        {{ resolve_local_timestamp('create_ts', 'time_zone') }}
            AS created_at,

        {{ resolve_local_timestamp('mod_ts', 'time_zone') }}
            AS updated_at
    FROM {{ source('wms', 'warehouse') }}
    WHERE _run_id = (

        {{ latest_full_snapshot('wms', 'warehouse') }}
    )

)

SELECT
    warehouse_id,
    warehouse_code,
    warehouse_name,
    address1,
    city,
    state_prov,
    postal_code,
    country_code,
    time_zone,
    weight_uom,
    dim_uom,
    is_active,
    opened_date,
    create_ts AS created_at_local,
    created_at.utc_timestamp AS created_at_utc,
    created_at.status AS created_at_timezone_status,

    mod_ts AS updated_at_local,
    updated_at.utc_timestamp AS updated_at_utc,
    updated_at.status AS updated_at_timezone_status,
    _run_id,
    _ingested_at
FROM cte
