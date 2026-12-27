{{ config(materialized='table') }}

WITH current_rows AS (
    SELECT
        CAST(b.`material_id` AS INT) AS `material_id`,
        CAST(b.`uom_code` AS STRING) AS `uom_code`,
        CAST(b.`qty_per_uom` AS INT) AS `qty_per_uom`,
        CAST(b.`weight` AS DECIMAL(10, 3)) AS `weight`,
        CAST(b.`length` AS DECIMAL(8, 2)) AS `length`,
        CAST(b.`width` AS DECIMAL(8, 2)) AS `width`,
        CAST(b.`height` AS DECIMAL(8, 2)) AS `height`,
        CAST(b.`mod_ts` AS TIMESTAMP_NTZ) AS `mod_ts`,
        b._run_id,
        b._ingested_at
    FROM {{ source('wms', 'material_uom') }} AS b
    WHERE b._run_id = ({{ latest_full_snapshot('wms', 'material_uom') }})
),

with_timezone AS (
    SELECT
        c.*,
        CAST(NULL AS STRING) AS source_timezone
    FROM current_rows AS c

),

resolved AS (
    SELECT
        *,
        {{ resolve_local_timestamp('mod_ts', 'source_timezone') }} AS resolved_mod_ts
    FROM with_timezone
)

SELECT
    `material_id`,
    `uom_code`,
    `qty_per_uom`,
    `weight`,
    `length`,
    `width`,
    `height`,
    mod_ts AS updated_at_local,
    resolved_mod_ts.utc_timestamp AS updated_at_utc,
    resolved_mod_ts.status AS updated_at_timezone_status,
    source_timezone,
    _run_id,
    _ingested_at
FROM resolved
