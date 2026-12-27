{{ config(materialized='table') }}

WITH current_rows AS (
    SELECT
        CAST(b.`asn_id` AS BIGINT) AS `asn_id`,
        CAST(b.`line_nbr` AS INT) AS `line_nbr`,
        CAST(b.`material_id` AS INT) AS `material_id`,
        CAST(b.`expected_qty` AS INT) AS `expected_qty`,
        CAST(b.`uom` AS STRING) AS `uom`,
        CAST(b.`lot_nbr` AS STRING) AS `lot_nbr`,
        CAST(b.`expiry_date` AS DATE) AS `expiry_date`,
        b._run_id,
        b._ingested_at
    FROM {{ source('wms', 'asn_line') }} AS b
    WHERE b._run_id = ({{ latest_full_snapshot('wms', 'asn_line') }})
)

SELECT
    `asn_id`,
    `line_nbr`,
    `material_id`,
    `expected_qty`,
    `uom`,
    `lot_nbr`,
    `expiry_date`,
    _run_id,
    _ingested_at
FROM current_rows
