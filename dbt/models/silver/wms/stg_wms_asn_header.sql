{{ config(materialized='table') }}

WITH current_rows AS (
    SELECT
        CAST(b.`asn_id` AS BIGINT) AS `asn_id`,
        CAST(b.`asn_nbr` AS STRING) AS `asn_nbr`,
        CAST(b.`owner_id` AS INT) AS `owner_id`,
        CAST(b.`warehouse_id` AS SMALLINT) AS `warehouse_id`,
        CAST(b.`supplier_name` AS STRING) AS `supplier_name`,
        CAST(b.`source` AS STRING) AS `source`,
        CAST(b.`expected_date` AS DATE) AS `expected_date`,
        CAST(b.`asn_status` AS STRING) AS `asn_status`,
        CAST(b.`create_ts` AS TIMESTAMP_NTZ) AS `create_ts`,
        CAST(b.`mod_ts` AS TIMESTAMP_NTZ) AS `mod_ts`,
        b._run_id,
        b._ingested_at
    FROM {{ source('wms', 'asn_header') }} AS b
    WHERE b._run_id = ({{ latest_full_snapshot('wms', 'asn_header') }})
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
    `asn_id`,
    `asn_nbr`,
    `owner_id`,
    `warehouse_id`,
    `supplier_name`,
    `source`,
    `expected_date`,
    `asn_status`,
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
