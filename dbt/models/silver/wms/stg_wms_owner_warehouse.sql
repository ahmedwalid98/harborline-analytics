{{ config(materialized='table') }}

WITH current_rows AS (
    SELECT
        CAST(b.`owner_id` AS INT) AS `owner_id`,
        CAST(b.`warehouse_id` AS SMALLINT) AS `warehouse_id`,
        CAST(b.`active_from` AS DATE) AS `active_from`,
        CAST(b.`active_to` AS DATE) AS `active_to`,
        b._run_id,
        b._ingested_at
    FROM {{ source('wms', 'owner_warehouse') }} AS b
    WHERE b._run_id = ({{ latest_full_snapshot('wms', 'owner_warehouse') }})
)

SELECT
    `owner_id`,
    `warehouse_id`,
    `active_from`,
    `active_to`,
    _run_id,
    _ingested_at
FROM current_rows
