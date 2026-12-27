{{ config(materialized='table') }}

WITH current_rows AS (
    SELECT
        CAST(b.`return_id` AS BIGINT) AS `return_id`,
        CAST(b.`line_nbr` AS INT) AS `line_nbr`,
        CAST(b.`material_id` AS INT) AS `material_id`,
        CAST(b.`qty` AS INT) AS `qty`,
        CAST(b.`reason_code` AS STRING) AS `reason_code`,
        CAST(b.`disposition` AS STRING) AS `disposition`,
        b._run_id,
        b._ingested_at
    FROM {{ source('wms', 'return_line') }} AS b
    WHERE b._run_id = ({{ latest_full_snapshot('wms', 'return_line') }})
)

SELECT
    `return_id`,
    `line_nbr`,
    `material_id`,
    `qty`,
    `reason_code`,
    `disposition`,
    _run_id,
    _ingested_at
FROM current_rows
