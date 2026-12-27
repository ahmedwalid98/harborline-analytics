{{ config(materialized='table') }}

WITH current_rows AS (
    SELECT
        CAST(b.`service_id` AS SMALLINT) AS `service_id`,
        CAST(b.`carrier_id` AS SMALLINT) AS `carrier_id`,
        CAST(b.`service_code` AS STRING) AS `service_code`,
        CAST(b.`service_name` AS STRING) AS `service_name`,
        CAST(b.`transit_days_min` AS SMALLINT) AS `transit_days_min`,
        CAST(b.`transit_days_max` AS SMALLINT) AS `transit_days_max`,
        CAST(b.`is_active` AS BOOLEAN) AS `is_active`,
        CAST(b.`mod_ts` AS TIMESTAMP_NTZ) AS `mod_ts`,
        b._run_id,
        b._ingested_at
    FROM {{ source('wms', 'carrier_service') }} AS b
    WHERE b._run_id = ({{ latest_full_snapshot('wms', 'carrier_service') }})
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
    `service_id`,
    `carrier_id`,
    `service_code`,
    `service_name`,
    `transit_days_min`,
    `transit_days_max`,
    `is_active`,
    mod_ts AS updated_at_local,
    resolved_mod_ts.utc_timestamp AS updated_at_utc,
    resolved_mod_ts.status AS updated_at_timezone_status,
    source_timezone,
    _run_id,
    _ingested_at
FROM resolved
