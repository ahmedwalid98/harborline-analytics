WITH time_locations AS (
    SELECT
        l.*,
        w.time_zone
    FROM {{ source('wms', 'location') }} AS l
    LEFT JOIN {{ ref('stg_wms_warehouse') }} AS w
        ON l.warehouse_id = w.warehouse_id
    WHERE l._run_id = (
        {{ latest_full_snapshot('wms', 'location') }}
    )
),

final_locations AS (
    SELECT
        *,
        {{ resolve_local_timestamp('create_ts', 'time_zone') }}
            AS created_at,

        {{ resolve_local_timestamp('mod_ts', 'time_zone') }}
            AS updated_at
    FROM time_locations

)

SELECT
    location_id,
    warehouse_id,
    zone_id,
    location_code,
    aisle,
    bay,
    level,
    position,
    location_type,
    max_weight,
    max_volume,
    is_active,
    time_zone AS source_timezone,
    create_ts AS created_at_local,
    created_at.utc_timestamp AS created_at_utc,
    created_at.status AS created_at_timezone_status,
    mod_ts AS updated_at_local,
    updated_at.utc_timestamp AS updated_at_utc,
    updated_at.status AS updated_at_timezone_status,
    _run_id,
    _ingested_at
FROM final_locations
