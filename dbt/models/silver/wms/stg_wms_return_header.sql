{{ config(materialized='table') }}

WITH current_rows AS (
    SELECT
        CAST(b.`return_id` AS BIGINT) AS `return_id`,
        CAST(b.`rma_nbr` AS STRING) AS `rma_nbr`,
        CAST(b.`owner_id` AS INT) AS `owner_id`,
        CAST(b.`warehouse_id` AS SMALLINT) AS `warehouse_id`,
        CAST(b.`original_order_id` AS BIGINT) AS `original_order_id`,
        CAST(b.`carrier_tracking_nbr` AS STRING) AS `carrier_tracking_nbr`,
        CAST(b.`received_ts` AS TIMESTAMP_NTZ) AS `received_ts`,
        CAST(b.`return_status` AS STRING) AS `return_status`,
        CAST(b.`create_ts` AS TIMESTAMP_NTZ) AS `create_ts`,
        CAST(b.`mod_ts` AS TIMESTAMP_NTZ) AS `mod_ts`,
        b._run_id,
        b._ingested_at
    FROM {{ source('wms', 'return_header') }} AS b
    WHERE b._run_id = ({{ latest_full_snapshot('wms', 'return_header') }})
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
        {{ resolve_local_timestamp('received_ts', 'source_timezone') }} AS resolved_received_ts,
        {{ resolve_local_timestamp('create_ts', 'source_timezone') }} AS resolved_create_ts,
        {{ resolve_local_timestamp('mod_ts', 'source_timezone') }} AS resolved_mod_ts
    FROM with_timezone
)

SELECT
    `return_id`,
    `rma_nbr`,
    `owner_id`,
    `warehouse_id`,
    `original_order_id`,
    `carrier_tracking_nbr`,
    received_ts AS received_at_local,
    resolved_received_ts.utc_timestamp AS received_at_utc,
    resolved_received_ts.status AS received_at_timezone_status,
    `return_status`,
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
