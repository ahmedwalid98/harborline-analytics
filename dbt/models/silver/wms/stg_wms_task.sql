{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='task_id'
) }}

WITH successful AS (
    SELECT
        run_id,
        scope_id,
        ingested_at,
        load_mode
    FROM {{ source('ingestion', 'ingestion_runs') }}
    WHERE source_database = 'wms' AND source_table = 'task' AND status = 'SUCCESS'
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
        CAST(b.`task_id` AS BIGINT) AS `task_id`,
        CAST(b.`warehouse_id` AS SMALLINT) AS `warehouse_id`,
        CAST(b.`task_type` AS STRING) AS `task_type`,
        CAST(b.`task_status` AS STRING) AS `task_status`,
        CAST(b.`priority` AS SMALLINT) AS `priority`,
        CAST(b.`order_id` AS BIGINT) AS `order_id`,
        CAST(b.`order_line_nbr` AS INT) AS `order_line_nbr`,
        CAST(b.`receipt_id` AS BIGINT) AS `receipt_id`,
        CAST(b.`material_id` AS INT) AS `material_id`,
        CAST(b.`qty` AS INT) AS `qty`,
        CAST(b.`from_location_id` AS INT) AS `from_location_id`,
        CAST(b.`to_location_id` AS INT) AS `to_location_id`,
        CAST(b.`assigned_user_id` AS INT) AS `assigned_user_id`,
        CAST(b.`created_ts` AS TIMESTAMP_NTZ) AS `created_ts`,
        CAST(b.`assigned_ts` AS TIMESTAMP_NTZ) AS `assigned_ts`,
        CAST(b.`started_ts` AS TIMESTAMP_NTZ) AS `started_ts`,
        CAST(b.`completed_ts` AS TIMESTAMP_NTZ) AS `completed_ts`,
        CAST(b.`mod_ts` AS TIMESTAMP_NTZ) AS `mod_ts`,
        b._run_id,
        b._ingested_at
    FROM {{ source('wms', 'task') }} AS b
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
            AND r.ingested_at
            >= COALESCE((
                SELECT MAX(baseline.ingested_at)
                FROM baseline
            ), TIMESTAMP '1970-01-01 00:00:00')
    )
),

current_rows AS (
    SELECT * FROM typed
    QUALIFY ROW_NUMBER() OVER (PARTITION BY task_id ORDER BY _ingested_at DESC, _run_id DESC) = 1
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
                t.task_id = c.task_id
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
        {{ resolve_local_timestamp('created_ts', 'source_timezone') }} AS resolved_created_ts,
        {{ resolve_local_timestamp('assigned_ts', 'source_timezone') }} AS resolved_assigned_ts,
        {{ resolve_local_timestamp('started_ts', 'source_timezone') }} AS resolved_started_ts,
        {{ resolve_local_timestamp('completed_ts', 'source_timezone') }} AS resolved_completed_ts,
        {{ resolve_local_timestamp('mod_ts', 'source_timezone') }} AS resolved_mod_ts
    FROM changed_rows
)

SELECT
    `task_id`,
    `warehouse_id`,
    `task_type`,
    `task_status`,
    `priority`,
    `order_id`,
    `order_line_nbr`,
    `receipt_id`,
    `material_id`,
    `qty`,
    `from_location_id`,
    `to_location_id`,
    `assigned_user_id`,
    created_ts AS created_at_local,
    resolved_created_ts.utc_timestamp AS created_at_utc,
    resolved_created_ts.status AS created_at_timezone_status,
    assigned_ts AS assigned_at_local,
    resolved_assigned_ts.utc_timestamp AS assigned_at_utc,
    resolved_assigned_ts.status AS assigned_at_timezone_status,
    started_ts AS started_at_local,
    resolved_started_ts.utc_timestamp AS started_at_utc,
    resolved_started_ts.status AS started_at_timezone_status,
    completed_ts AS completed_at_local,
    resolved_completed_ts.utc_timestamp AS completed_at_utc,
    resolved_completed_ts.status AS completed_at_timezone_status,
    mod_ts AS updated_at_local,
    resolved_mod_ts.utc_timestamp AS updated_at_utc,
    resolved_mod_ts.status AS updated_at_timezone_status,
    source_timezone,
    _run_id,
    _ingested_at
FROM resolved
