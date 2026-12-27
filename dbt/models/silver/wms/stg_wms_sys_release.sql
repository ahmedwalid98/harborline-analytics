{{ config(materialized='table') }}

WITH current_rows AS (
    SELECT
        CAST(b.`release_id` AS INT) AS `release_id`,
        CAST(b.`version` AS STRING) AS `version`,
        CAST(b.`released_ts` AS TIMESTAMP_NTZ) AS `released_ts`,
        CAST(b.`notes` AS STRING) AS `notes`,
        b._run_id,
        b._ingested_at
    FROM {{ source('wms', 'sys_release') }} AS b
    WHERE b._run_id = ({{ latest_full_snapshot('wms', 'sys_release') }})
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
        {{ resolve_local_timestamp('released_ts', 'source_timezone') }} AS resolved_released_ts
    FROM with_timezone
)

SELECT
    `release_id`,
    `version`,
    released_ts AS released_at_local,
    resolved_released_ts.utc_timestamp AS released_at_utc,
    resolved_released_ts.status AS released_at_timezone_status,
    `notes`,
    source_timezone,
    _run_id,
    _ingested_at
FROM resolved
