{{ config(materialized='table') }}

WITH current_rows AS (
    SELECT
        CAST(b.`material_id` AS INT) AS `material_id`,
        CAST(b.`owner_id` AS INT) AS `owner_id`,
        CAST(b.`sku` AS STRING) AS `sku`,
        CAST(b.`description` AS STRING) AS `description`,
        CAST(b.`upc` AS STRING) AS `upc`,
        CAST(b.`base_uom` AS STRING) AS `base_uom`,
        CAST(b.`unit_weight` AS DECIMAL(10, 3)) AS `unit_weight`,
        CAST(b.`weight_uom` AS STRING) AS `weight_uom`,
        CAST(b.`unit_length` AS DECIMAL(8, 2)) AS `unit_length`,
        CAST(b.`unit_width` AS DECIMAL(8, 2)) AS `unit_width`,
        CAST(b.`unit_height` AS DECIMAL(8, 2)) AS `unit_height`,
        CAST(b.`dim_uom` AS STRING) AS `dim_uom`,
        CAST(b.`case_qty` AS INT) AS `case_qty`,
        CAST(b.`cases_per_pallet` AS INT) AS `cases_per_pallet`,
        CAST(b.`is_lot_controlled` AS BOOLEAN) AS `is_lot_controlled`,
        CAST(b.`is_serial_controlled` AS BOOLEAN) AS `is_serial_controlled`,
        CAST(b.`shelf_life_days` AS INT) AS `shelf_life_days`,
        CAST(b.`temp_class` AS STRING) AS `temp_class`,
        CAST(b.`hazmat_class` AS STRING) AS `hazmat_class`,
        CAST(b.`unit_value` AS DECIMAL(12, 2)) AS `unit_value`,
        CAST(b.`country_of_origin` AS STRING) AS `country_of_origin`,
        CAST(b.`hs_code` AS STRING) AS `hs_code`,
        CAST(b.`material_status` AS STRING) AS `material_status`,
        CAST(b.`create_ts` AS TIMESTAMP_NTZ) AS `create_ts`,
        CAST(b.`mod_ts` AS TIMESTAMP_NTZ) AS `mod_ts`,
        CAST(b.`create_user` AS STRING) AS `create_user`,
        CAST(b.`mod_user` AS STRING) AS `mod_user`,
        b._run_id,
        b._ingested_at
    FROM {{ source('wms', 'material') }} AS b
    WHERE b._run_id = ({{ latest_full_snapshot('wms', 'material') }})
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
    `material_id`,
    `owner_id`,
    `sku`,
    `description`,
    `upc`,
    `base_uom`,
    `unit_weight`,
    `weight_uom`,
    `unit_length`,
    `unit_width`,
    `unit_height`,
    `dim_uom`,
    `case_qty`,
    `cases_per_pallet`,
    `is_lot_controlled`,
    `is_serial_controlled`,
    `shelf_life_days`,
    `temp_class`,
    `hazmat_class`,
    `unit_value`,
    `country_of_origin`,
    `hs_code`,
    `material_status`,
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
