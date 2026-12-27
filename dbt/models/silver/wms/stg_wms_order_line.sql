{{ config(materialized='table') }}

WITH current_rows AS (
    SELECT
        CAST(b.`order_id` AS BIGINT) AS `order_id`,
        CAST(b.`line_nbr` AS INT) AS `line_nbr`,
        CAST(b.`material_id` AS INT) AS `material_id`,
        CAST(b.`ordered_qty` AS INT) AS `ordered_qty`,
        CAST(b.`allocated_qty` AS INT) AS `allocated_qty`,
        CAST(b.`picked_qty` AS INT) AS `picked_qty`,
        CAST(b.`shipped_qty` AS INT) AS `shipped_qty`,
        CAST(b.`uom` AS STRING) AS `uom`,
        CAST(b.`unit_price` AS DECIMAL(12, 2)) AS `unit_price`,
        CAST(b.`line_status` AS STRING) AS `line_status`,
        b._run_id,
        b._ingested_at
    FROM {{ source('wms', 'order_line') }} AS b
    WHERE b._run_id = ({{ latest_full_snapshot('wms', 'order_line') }})
)

SELECT
    `order_id`,
    `line_nbr`,
    `material_id`,
    `ordered_qty`,
    `allocated_qty`,
    `picked_qty`,
    `shipped_qty`,
    `uom`,
    `unit_price`,
    `line_status`,
    _run_id,
    _ingested_at
FROM current_rows
