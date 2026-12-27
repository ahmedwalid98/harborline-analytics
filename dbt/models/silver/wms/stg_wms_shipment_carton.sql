{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='carton_id'
) }}

WITH successful AS (
    SELECT
        run_id,
        scope_id,
        ingested_at,
        load_mode
    FROM {{ source('ingestion', 'ingestion_runs') }}
    WHERE source_database = 'wms' AND source_table = 'shipment_carton' AND status = 'SUCCESS'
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
        CAST(b.`carton_id` AS BIGINT) AS `carton_id`,
        CAST(b.`shipment_id` AS BIGINT) AS `shipment_id`,
        CAST(b.`carton_nbr` AS STRING) AS `carton_nbr`,
        CAST(b.`tracking_nbr` AS STRING) AS `tracking_nbr`,
        CAST(b.`weight` AS DECIMAL(10, 2)) AS `weight`,
        CAST(b.`length` AS DECIMAL(8, 2)) AS `length`,
        CAST(b.`width` AS DECIMAL(8, 2)) AS `width`,
        CAST(b.`height` AS DECIMAL(8, 2)) AS `height`,
        CAST(b.`dim_uom` AS STRING) AS `dim_uom`,
        CAST(b.`create_ts` AS TIMESTAMP_NTZ) AS `create_ts`,
        CAST(b.`mod_ts` AS TIMESTAMP_NTZ) AS `mod_ts`,
        b._run_id,
        b._ingested_at
    FROM {{ source('wms', 'shipment_carton') }} AS b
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
    QUALIFY ROW_NUMBER() OVER (PARTITION BY carton_id ORDER BY _ingested_at DESC, _run_id DESC) = 1
),

with_timezone AS (
    SELECT
        c.*,
        w.time_zone AS source_timezone
    FROM current_rows AS c
    LEFT JOIN {{ ref('stg_wms_shipment') }} AS p ON c.shipment_id = p.shipment_id
    LEFT JOIN {{ ref('stg_wms_warehouse') }} AS w ON p.warehouse_id = w.warehouse_id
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
                t.carton_id = c.carton_id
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
        {{ resolve_local_timestamp('create_ts', 'source_timezone') }} AS resolved_create_ts,
        {{ resolve_local_timestamp('mod_ts', 'source_timezone') }} AS resolved_mod_ts
    FROM changed_rows
)

SELECT
    `carton_id`,
    `shipment_id`,
    `carton_nbr`,
    `tracking_nbr`,
    `weight`,
    `length`,
    `width`,
    `height`,
    `dim_uom`,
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
