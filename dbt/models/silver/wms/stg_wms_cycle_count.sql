{{ config(materialized='table') }}

WITH current_rows AS (
    SELECT
        CAST(b.`count_id` AS BIGINT) AS `count_id`,
        CAST(b.`warehouse_id` AS SMALLINT) AS `warehouse_id`,
        CAST(b.`location_id` AS INT) AS `location_id`,
        CAST(b.`material_id` AS INT) AS `material_id`,
        CAST(b.`lot_nbr` AS STRING) AS `lot_nbr`,
        CAST(b.`system_qty` AS INT) AS `system_qty`,
        CAST(b.`counted_qty` AS INT) AS `counted_qty`,
        CAST(b.`variance_qty` AS INT) AS `variance_qty`,
        CAST(b.`count_ts` AS TIMESTAMP_NTZ) AS `count_ts`,
        CAST(b.`counted_by` AS INT) AS `counted_by`,
        CAST(b.`count_status` AS STRING) AS `count_status`,
        CAST(b.`approved_by` AS INT) AS `approved_by`,
        CAST(b.`create_ts` AS TIMESTAMP_NTZ) AS `create_ts`,
        CAST(b.`mod_ts` AS TIMESTAMP_NTZ) AS `mod_ts`,
        b._run_id,
        b._ingested_at
    FROM {{ source('wms', 'cycle_count') }} AS b
    WHERE b._run_id = ({{ latest_full_snapshot('wms', 'cycle_count') }})
),

with_timezone AS (
    SELECT
        c.*,
        w.time_zone AS source_timezone
    FROM current_rows AS c
    LEFT JOIN {{ ref('stg_wms_warehouse') }} AS w ON c.warehouse_id = w.warehouse_id
),

resolved AS (
    SELECT
        *,
        {{ resolve_local_timestamp('count_ts', 'source_timezone') }} AS resolved_count_ts,
        {{ resolve_local_timestamp('create_ts', 'source_timezone') }} AS resolved_create_ts,
        {{ resolve_local_timestamp('mod_ts', 'source_timezone') }} AS resolved_mod_ts
    FROM with_timezone
)

SELECT
    `count_id`,
    `warehouse_id`,
    `location_id`,
    `material_id`,
    `lot_nbr`,
    `system_qty`,
    `counted_qty`,
    `variance_qty`,
    count_ts AS count_at_local,
    resolved_count_ts.utc_timestamp AS count_at_utc,
    resolved_count_ts.status AS count_at_timezone_status,
    `counted_by`,
    `count_status`,
    `approved_by`,
    create_ts AS created_at_local,
    resolved_create_ts.utc_timestamp AS created_at_utc,
    resolved_create_ts.status AS created_at_timezone_status,
    mod_ts AS updated_at_local,
    resolved_mod_ts.utc_timestamp AS updated_at_utc,
    resolved_mod_ts.status AS updated_at_timezone_status,
    source_timezone,
    _run_id,
    _ingested_at
FROM resolved
