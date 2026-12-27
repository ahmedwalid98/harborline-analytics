{{ config(materialized='table') }}

WITH current_rows AS (
    SELECT
        CAST(b.`rate_id` AS INT) AS `rate_id`,
        CAST(b.`owner_id` AS INT) AS `owner_id`,
        CAST(b.`warehouse_id` AS SMALLINT) AS `warehouse_id`,
        CAST(b.`charge_code` AS STRING) AS `charge_code`,
        CAST(b.`rate` AS DECIMAL(12, 4)) AS `rate`,
        CAST(b.`rate_uom` AS STRING) AS `rate_uom`,
        CAST(b.`currency` AS STRING) AS `currency`,
        CAST(b.`effective_date` AS DATE) AS `effective_date`,
        CAST(b.`mod_ts` AS TIMESTAMP_NTZ) AS `mod_ts`,
        CAST(b.`mod_user` AS STRING) AS `mod_user`,
        b._run_id,
        b._ingested_at
    FROM {{ source('wms', 'billing_rate') }} AS b
    WHERE b._run_id = ({{ latest_full_snapshot('wms', 'billing_rate') }})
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
        {{ resolve_local_timestamp('mod_ts', 'source_timezone') }} AS resolved_mod_ts
    FROM with_timezone
)

SELECT
    `rate_id`,
    `owner_id`,
    `warehouse_id`,
    `charge_code`,
    `rate`,
    `rate_uom`,
    `currency`,
    `effective_date`,
    mod_ts AS updated_at_local,
    resolved_mod_ts.utc_timestamp AS updated_at_utc,
    resolved_mod_ts.status AS updated_at_timezone_status,
    `mod_user`,
    source_timezone,
    _run_id,
    _ingested_at
FROM resolved
