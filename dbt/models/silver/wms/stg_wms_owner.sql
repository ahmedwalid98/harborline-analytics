{{ config(materialized='table') }}

WITH current_rows AS (
    SELECT
        CAST(b.`owner_id` AS INT) AS `owner_id`,
        CAST(b.`owner_code` AS STRING) AS `owner_code`,
        CAST(b.`owner_name` AS STRING) AS `owner_name`,
        CAST(b.`owner_status` AS STRING) AS `owner_status`,
        CAST(b.`vertical` AS STRING) AS `vertical`,
        CAST(b.`erp_account_nbr` AS STRING) AS `erp_account_nbr`,
        CAST(b.`billing_currency` AS STRING) AS `billing_currency`,
        CAST(b.`primary_warehouse_id` AS SMALLINT) AS `primary_warehouse_id`,
        CAST(b.`contact_name` AS STRING) AS `contact_name`,
        CAST(b.`contact_email` AS STRING) AS `contact_email`,
        CAST(b.`go_live_date` AS DATE) AS `go_live_date`,
        CAST(b.`create_ts` AS TIMESTAMP_NTZ) AS `create_ts`,
        CAST(b.`mod_ts` AS TIMESTAMP_NTZ) AS `mod_ts`,
        CAST(b.`create_user` AS STRING) AS `create_user`,
        CAST(b.`mod_user` AS STRING) AS `mod_user`,
        b._run_id,
        b._ingested_at
    FROM {{ source('wms', 'owner') }} AS b
    WHERE b._run_id = ({{ latest_full_snapshot('wms', 'owner') }})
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
        {{ resolve_local_timestamp('create_ts', 'source_timezone') }} AS resolved_create_ts,
        {{ resolve_local_timestamp('mod_ts', 'source_timezone') }} AS resolved_mod_ts
    FROM with_timezone
)

SELECT
    `owner_id`,
    `owner_code`,
    `owner_name`,
    `owner_status`,
    `vertical`,
    `erp_account_nbr`,
    `billing_currency`,
    `primary_warehouse_id`,
    `contact_name`,
    `contact_email`,
    `go_live_date`,
    create_ts AS created_at_local,
    resolved_create_ts.utc_timestamp AS created_at_utc,
    resolved_create_ts.status AS created_at_timezone_status,
    mod_ts AS updated_at_local,
    resolved_mod_ts.utc_timestamp AS updated_at_utc,
    resolved_mod_ts.status AS updated_at_timezone_status,
    `create_user`,
    `mod_user`,
    source_timezone,
    _run_id,
    _ingested_at
FROM resolved
