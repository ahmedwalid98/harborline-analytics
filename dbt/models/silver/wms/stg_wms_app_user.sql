{{ config(materialized='table') }}

WITH current_rows AS (
    SELECT
        CAST(b.`user_id` AS INT) AS `user_id`,
        CAST(b.`username` AS STRING) AS `username`,
        CAST(b.`first_name` AS STRING) AS `first_name`,
        CAST(b.`last_name` AS STRING) AS `last_name`,
        CAST(b.`personnel_nbr` AS STRING) AS `personnel_nbr`,
        CAST(b.`warehouse_id` AS SMALLINT) AS `warehouse_id`,
        CAST(b.`user_role` AS STRING) AS `user_role`,
        CAST(b.`shift` AS STRING) AS `shift`,
        CAST(b.`hire_date` AS DATE) AS `hire_date`,
        CAST(b.`term_date` AS DATE) AS `term_date`,
        CAST(b.`is_active` AS BOOLEAN) AS `is_active`,
        CAST(b.`create_ts` AS TIMESTAMP_NTZ) AS `create_ts`,
        CAST(b.`mod_ts` AS TIMESTAMP_NTZ) AS `mod_ts`,
        b._run_id,
        b._ingested_at
    FROM {{ source('wms', 'app_user') }} AS b
    WHERE b._run_id = ({{ latest_full_snapshot('wms', 'app_user') }})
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
    `user_id`,
    `username`,
    `first_name`,
    `last_name`,
    `personnel_nbr`,
    `warehouse_id`,
    `user_role`,
    `shift`,
    `hire_date`,
    `term_date`,
    `is_active`,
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
