{{ config(materialized='table') }}

WITH current_rows AS (
    SELECT
        CAST(b.`carrier_id` AS SMALLINT) AS `carrier_id`,
        CAST(b.`scac` AS STRING) AS `scac`,
        CAST(b.`carrier_name` AS STRING) AS `carrier_name`,
        CAST(b.`mode` AS STRING) AS `mode`,
        CAST(b.`is_active` AS BOOLEAN) AS `is_active`,
        CAST(b.`mod_ts` AS TIMESTAMP_NTZ) AS `mod_ts`,
        b._run_id,
        b._ingested_at
    FROM {{ source('wms', 'carrier') }} AS b
    WHERE b._run_id = ({{ latest_full_snapshot('wms', 'carrier') }})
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
    `carrier_id`,
    `scac`,
    `carrier_name`,
    `mode`,
    `is_active`,
    mod_ts AS updated_at_local,
    resolved_mod_ts.utc_timestamp AS updated_at_utc,
    resolved_mod_ts.status AS updated_at_timezone_status,
    source_timezone,
    _run_id,
    _ingested_at
FROM resolved
