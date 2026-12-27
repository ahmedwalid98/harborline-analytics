WITH time_zones AS (
    SELECT
        z.*,
        w.time_zone
    FROM {{ source('wms', 'zone') }} AS z
    LEFT JOIN {{ ref('stg_wms_warehouse') }} AS w
        ON z.warehouse_id = w.warehouse_id
    WHERE z._run_id = (
        {{ latest_full_snapshot('wms', 'zone') }}
    )
),

final_zones AS (
    SELECT
        *,
        {{ resolve_local_timestamp('create_ts', 'time_zone') }}
            AS created_at,

        {{ resolve_local_timestamp('mod_ts', 'time_zone') }}
            AS updated_at
    FROM time_zones

)


SELECT
    z.zone_id,
    z.warehouse_id,
    z.zone_code,
    z.zone_type,
    z.temp_min_c,
    z.temp_max_c,
    z.is_active,
    z.time_zone AS source_timezone,
    z.create_ts AS created_at_local,
    z.created_at.utc_timestamp AS created_at_utc,
    z.created_at.status AS created_at_timezone_status,
    z.mod_ts AS updated_at_local,
    z.updated_at.utc_timestamp AS updated_at_utc,
    z.updated_at.status AS updated_at_timezone_status,
    z._run_id,
    z._ingested_at
FROM final_zones AS z
