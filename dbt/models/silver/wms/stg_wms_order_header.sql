{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='order_id'
) }}

WITH successful AS (
    SELECT
        run_id,
        scope_id,
        ingested_at,
        load_mode
    FROM {{ source('ingestion', 'ingestion_runs') }}
    WHERE source_database = 'wms' AND source_table = 'order_header' AND status = 'SUCCESS'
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
        CAST(b.`order_id` AS BIGINT) AS `order_id`,
        CAST(b.`order_nbr` AS STRING) AS `order_nbr`,
        CAST(b.`owner_id` AS INT) AS `owner_id`,
        CAST(b.`warehouse_id` AS SMALLINT) AS `warehouse_id`,
        CAST(b.`client_order_ref` AS STRING) AS `client_order_ref`,
        CAST(b.`order_type` AS STRING) AS `order_type`,
        CAST(b.`channel` AS STRING) AS `channel`,
        CAST(b.`order_status` AS STRING) AS `order_status`,
        CAST(b.`priority` AS SMALLINT) AS `priority`,
        CAST(b.`ordered_ts` AS TIMESTAMP_NTZ) AS `ordered_ts`,
        CAST(b.`received_ts` AS TIMESTAMP_NTZ) AS `received_ts`,
        CAST(b.`requested_ship_date` AS DATE) AS `requested_ship_date`,
        CAST(b.`carrier_service_id` AS SMALLINT) AS `carrier_service_id`,
        CAST(b.`is_residential` AS BOOLEAN) AS `is_residential`,
        CAST(b.`total_lines` AS INT) AS `total_lines`,
        CAST(b.`total_units` AS INT) AS `total_units`,
        CAST(b.`cancel_reason` AS STRING) AS `cancel_reason`,
        CAST(b.`create_ts` AS TIMESTAMP_NTZ) AS `create_ts`,
        CAST(b.`mod_ts` AS TIMESTAMP_NTZ) AS `mod_ts`,
        CAST(b.`create_user` AS STRING) AS `create_user`,
        CAST(b.`mod_user` AS STRING) AS `mod_user`,
        b._run_id,
        b._ingested_at
    FROM {{ source('wms', 'order_header') }} AS b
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
    QUALIFY ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY _ingested_at DESC, _run_id DESC) = 1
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
                t.order_id = c.order_id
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
        {{ resolve_local_timestamp('ordered_ts', 'source_timezone') }} AS resolved_ordered_ts,
        {{ resolve_local_timestamp('received_ts', 'source_timezone') }} AS resolved_received_ts,
        {{ resolve_local_timestamp('create_ts', 'source_timezone') }} AS resolved_create_ts,
        {{ resolve_local_timestamp('mod_ts', 'source_timezone') }} AS resolved_mod_ts
    FROM changed_rows
)

SELECT
    `order_id`,
    `order_nbr`,
    `owner_id`,
    `warehouse_id`,
    `client_order_ref`,
    `order_type`,
    `channel`,
    `order_status`,
    `priority`,
    ordered_ts AS ordered_at_local,
    resolved_ordered_ts.utc_timestamp AS ordered_at_utc,
    resolved_ordered_ts.status AS ordered_at_timezone_status,
    received_ts AS received_at_local,
    resolved_received_ts.utc_timestamp AS received_at_utc,
    resolved_received_ts.status AS received_at_timezone_status,
    `requested_ship_date`,
    `carrier_service_id`,
    `is_residential`,
    `total_lines`,
    `total_units`,
    `cancel_reason`,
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
