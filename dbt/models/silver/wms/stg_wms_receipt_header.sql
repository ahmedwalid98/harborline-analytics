{{ config(materialized='table') }}

WITH current_rows AS (
    SELECT
        CAST(b.`receipt_id` AS BIGINT) AS `receipt_id`,
        CAST(b.`receipt_nbr` AS STRING) AS `receipt_nbr`,
        CAST(b.`asn_id` AS BIGINT) AS `asn_id`,
        CAST(b.`owner_id` AS INT) AS `owner_id`,
        CAST(b.`warehouse_id` AS SMALLINT) AS `warehouse_id`,
        CAST(b.`dock_door` AS STRING) AS `dock_door`,
        CAST(b.`trailer_nbr` AS STRING) AS `trailer_nbr`,
        CAST(b.`arrived_ts` AS TIMESTAMP_NTZ) AS `arrived_ts`,
        CAST(b.`started_ts` AS TIMESTAMP_NTZ) AS `started_ts`,
        CAST(b.`completed_ts` AS TIMESTAMP_NTZ) AS `completed_ts`,
        CAST(b.`receipt_status` AS STRING) AS `receipt_status`,
        CAST(b.`create_ts` AS TIMESTAMP_NTZ) AS `create_ts`,
        CAST(b.`mod_ts` AS TIMESTAMP_NTZ) AS `mod_ts`,
        b._run_id,
        b._ingested_at
    FROM {{ source('wms', 'receipt_header') }} AS b
    WHERE b._run_id = ({{ latest_full_snapshot('wms', 'receipt_header') }})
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
        {{ resolve_local_timestamp('arrived_ts', 'source_timezone') }} AS resolved_arrived_ts,
        {{ resolve_local_timestamp('started_ts', 'source_timezone') }} AS resolved_started_ts,
        {{ resolve_local_timestamp('completed_ts', 'source_timezone') }} AS resolved_completed_ts,
        {{ resolve_local_timestamp('create_ts', 'source_timezone') }} AS resolved_create_ts,
        {{ resolve_local_timestamp('mod_ts', 'source_timezone') }} AS resolved_mod_ts
    FROM with_timezone
)

SELECT
    `receipt_id`,
    `receipt_nbr`,
    `asn_id`,
    `owner_id`,
    `warehouse_id`,
    `dock_door`,
    `trailer_nbr`,
    arrived_ts AS arrived_at_local,
    resolved_arrived_ts.utc_timestamp AS arrived_at_utc,
    resolved_arrived_ts.status AS arrived_at_timezone_status,
    started_ts AS started_at_local,
    resolved_started_ts.utc_timestamp AS started_at_utc,
    resolved_started_ts.status AS started_at_timezone_status,
    completed_ts AS completed_at_local,
    resolved_completed_ts.utc_timestamp AS completed_at_utc,
    resolved_completed_ts.status AS completed_at_timezone_status,
    `receipt_status`,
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
