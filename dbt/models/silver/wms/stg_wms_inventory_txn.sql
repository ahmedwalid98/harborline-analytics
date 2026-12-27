{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='txn_id'
) }}

WITH successful AS (
    SELECT
        run_id,
        scope_id,
        ingested_at,
        load_mode
    FROM {{ source('ingestion', 'ingestion_runs') }}
    WHERE source_database = 'wms' AND source_table = 'inventory_txn' AND status = 'SUCCESS'
),

baseline AS (
    SELECT
        run_id,
        ingested_at
    FROM successful
    WHERE load_mode = 'full' AND scope_id = 'global'
    ORDER BY ingested_at DESC, run_id DESC LIMIT 1
),

typed AS (
    SELECT
        CAST(b.`txn_id` AS BIGINT) AS `txn_id`,
        CAST(b.`txn_ts` AS TIMESTAMP_NTZ) AS `txn_ts`,
        CAST(b.`warehouse_id` AS SMALLINT) AS `warehouse_id`,
        CAST(b.`owner_id` AS INT) AS `owner_id`,
        CAST(b.`material_id` AS INT) AS `material_id`,
        CAST(b.`txn_type` AS STRING) AS `txn_type`,
        CAST(b.`qty` AS INT) AS `qty`,
        CAST(b.`from_location_id` AS INT) AS `from_location_id`,
        CAST(b.`to_location_id` AS INT) AS `to_location_id`,
        CAST(b.`lpn_id` AS BIGINT) AS `lpn_id`,
        CAST(b.`lot_nbr` AS STRING) AS `lot_nbr`,
        CAST(b.`reason_code` AS STRING) AS `reason_code`,
        CAST(b.`ref_type` AS STRING) AS `ref_type`,
        CAST(b.`ref_id` AS BIGINT) AS `ref_id`,
        CAST(b.`user_id` AS INT) AS `user_id`,
        CAST(b.`create_ts` AS TIMESTAMP_NTZ) AS `create_ts`,
        b._run_id,
        b._ingested_at
    FROM {{ source('wms', 'inventory_txn') }} AS b
    WHERE EXISTS (
        SELECT 1
        FROM baseline AS f
        WHERE
            f.run_id = b._run_id
            AND f.ingested_at = b._ingested_at
    )
    OR EXISTS (
        SELECT 1
        FROM successful AS r
        WHERE
            r.run_id = b._run_id
            AND r.load_mode = 'incremental' AND r.ingested_at = b._ingested_at
            AND r.ingested_at >= COALESCE((
                SELECT MAX(baseline.ingested_at)
                FROM baseline
            ), TIMESTAMP '1970-01-01 00:00:00')
    )
),

current_rows AS (
    SELECT * FROM typed
    QUALIFY ROW_NUMBER() OVER (PARTITION BY txn_id ORDER BY _ingested_at DESC, _run_id DESC) = 1
),

with_timezone AS (
    SELECT
        c.*,
        w.time_zone AS source_timezone
    FROM current_rows AS c
    LEFT JOIN {{ ref('stg_wms_warehouse') }} AS w ON c.warehouse_id = w.warehouse_id
),

changed_rows AS (
    SELECT c.*
    FROM with_timezone AS c
    {% if is_incremental() %}
    -- Skip unchanged rows and never replace a newer observation with an older one.
    -- Reprocess the same observation if its warehouse time zone has changed.
        WHERE NOT EXISTS (
            SELECT 1
            FROM {{ this }} AS t
            WHERE
                t.txn_id = c.txn_id
                AND (
                    t._ingested_at > c._ingested_at
                    OR (
                        t._ingested_at = c._ingested_at
                        AND (
                            t._run_id > c._run_id
                            OR (
                                t._run_id = c._run_id
                                AND (t.source_timezone <=> c.source_timezone)
                            )
                        )
                    )
                )
        )
    {% endif %}
),

resolved AS (
    SELECT
        *,
        {{ resolve_local_timestamp('txn_ts', 'source_timezone') }} AS resolved_txn_ts,
        {{ resolve_local_timestamp('create_ts', 'source_timezone') }} AS resolved_create_ts
    FROM changed_rows
)

SELECT
    `txn_id`,
    txn_ts AS txn_at_local,
    resolved_txn_ts.utc_timestamp AS txn_at_utc,
    resolved_txn_ts.status AS txn_at_timezone_status,
    `warehouse_id`,
    `owner_id`,
    `material_id`,
    `txn_type`,
    `qty`,
    `from_location_id`,
    `to_location_id`,
    `lpn_id`,
    `lot_nbr`,
    `reason_code`,
    `ref_type`,
    `ref_id`,
    `user_id`,
    create_ts AS created_at_local,
    resolved_create_ts.utc_timestamp AS created_at_utc,
    resolved_create_ts.status AS created_at_timezone_status,
    source_timezone,
    _run_id,
    _ingested_at
FROM resolved
