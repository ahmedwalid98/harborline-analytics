{{ config(materialized='table') }}

WITH current_rows AS (
    SELECT
        CAST(b.`inventory_id` AS BIGINT) AS `inventory_id`,
        CAST(b.`warehouse_id` AS SMALLINT) AS `warehouse_id`,
        CAST(b.`location_id` AS INT) AS `location_id`,
        CAST(b.`lpn_id` AS BIGINT) AS `lpn_id`,
        CAST(b.`owner_id` AS INT) AS `owner_id`,
        CAST(b.`material_id` AS INT) AS `material_id`,
        CAST(b.`lot_nbr` AS STRING) AS `lot_nbr`,
        CAST(b.`expiry_date` AS DATE) AS `expiry_date`,
        CAST(b.`qty_on_hand` AS INT) AS `qty_on_hand`,
        CAST(b.`qty_allocated` AS INT) AS `qty_allocated`,
        CAST(b.`inv_status` AS STRING) AS `inv_status`,
        CAST(b.`hold_reason` AS STRING) AS `hold_reason`,
        CAST(b.`received_date` AS DATE) AS `received_date`,
        CAST(b.`create_ts` AS TIMESTAMP_NTZ) AS `create_ts`,
        CAST(b.`mod_ts` AS TIMESTAMP_NTZ) AS `mod_ts`,
        b._run_id,
        b._ingested_at
    FROM {{ source('wms', 'inventory') }} AS b
    WHERE b._run_id = ({{ latest_full_snapshot('wms', 'inventory') }})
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
        {{ resolve_local_timestamp('create_ts', 'source_timezone') }} AS resolved_create_ts,
        {{ resolve_local_timestamp('mod_ts', 'source_timezone') }} AS resolved_mod_ts
    FROM with_timezone
)

SELECT
    `inventory_id`,
    `warehouse_id`,
    `location_id`,
    `lpn_id`,
    `owner_id`,
    `material_id`,
    `lot_nbr`,
    `expiry_date`,
    `qty_on_hand`,
    `qty_allocated`,
    `inv_status`,
    `hold_reason`,
    `received_date`,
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
