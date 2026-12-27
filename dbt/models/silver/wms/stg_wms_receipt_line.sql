{{ config(materialized='table') }}

WITH current_rows AS (
    SELECT
        CAST(b.`receipt_id` AS BIGINT) AS `receipt_id`,
        CAST(b.`line_nbr` AS INT) AS `line_nbr`,
        CAST(b.`material_id` AS INT) AS `material_id`,
        CAST(b.`lpn_id` AS BIGINT) AS `lpn_id`,
        CAST(b.`received_qty` AS INT) AS `received_qty`,
        CAST(b.`damaged_qty` AS INT) AS `damaged_qty`,
        CAST(b.`uom` AS STRING) AS `uom`,
        CAST(b.`lot_nbr` AS STRING) AS `lot_nbr`,
        CAST(b.`expiry_date` AS DATE) AS `expiry_date`,
        CAST(b.`received_ts` AS TIMESTAMP_NTZ) AS `received_ts`,
        CAST(b.`received_by` AS INT) AS `received_by`,
        b._run_id,
        b._ingested_at
    FROM {{ source('wms', 'receipt_line') }} AS b
    WHERE b._run_id = ({{ latest_full_snapshot('wms', 'receipt_line') }})
),

with_timezone AS (
    SELECT
        c.*,
        w.time_zone AS source_timezone
    FROM current_rows AS c
    LEFT JOIN {{ ref('stg_wms_receipt_header') }} AS p ON c.receipt_id = p.receipt_id
    LEFT JOIN {{ ref('stg_wms_warehouse') }} AS w ON p.warehouse_id = w.warehouse_id
),

resolved AS (
    SELECT
        *,
        {{ resolve_local_timestamp('received_ts', 'source_timezone') }} AS resolved_received_ts
    FROM with_timezone
)

SELECT
    `receipt_id`,
    `line_nbr`,
    `material_id`,
    `lpn_id`,
    `received_qty`,
    `damaged_qty`,
    `uom`,
    `lot_nbr`,
    `expiry_date`,
    received_ts AS received_at_local,
    resolved_received_ts.utc_timestamp AS received_at_utc,
    resolved_received_ts.status AS received_at_timezone_status,
    `received_by`,
    source_timezone,
    _run_id,
    _ingested_at
FROM resolved
