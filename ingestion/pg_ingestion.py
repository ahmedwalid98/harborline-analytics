import argparse
import json
import logging
import os
import re
import time
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from io import BytesIO
from uuid import UUID, uuid4
from zoneinfo import ZoneInfo

import psycopg
import pyarrow as pa
import pyarrow.parquet as pq
import yaml
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import NotFound
from databricks.sdk.service.sql import StatementState
from dotenv import load_dotenv
from psycopg import IsolationLevel
from psycopg.sql import SQL, Identifier

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger(__name__)

HASH_VERSION = "v1"
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)

RESERVED_COLUMNS = {
    "_run_id",
    "_ingested_at",
    "_record_hash",
    "_rescued_data",
}


# ============================================================
# Configuration and SQL utilities
# ============================================================


def ident(value):
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", value):
        raise ValueError(f"Invalid identifier: {value!r}")

    return value


def literal(value):
    value = str(value)

    if not re.fullmatch(r"[A-Za-z0-9_./*:+-]+", value):
        raise ValueError(f"Invalid SQL literal: {value!r}")

    return "'" + value + "'"


def quote_column(column):
    return "`" + column.replace("`", "``") + "`"


def target_name(env, schema, name):
    if env not in ("dev", "prod"):
        raise ValueError("Invalid environment")

    return f"harborline_{env}.bronze.{ident(schema)}_{ident(name)}"


def control_name(env):
    if env not in ("dev", "prod"):
        raise ValueError("Invalid environment")

    return f"harborline_{env}.bronze.ingestion_watermarks"


def load_config():
    with open("config.yaml", encoding="utf-8") as file:
        return yaml.safe_load(file)


def get_connection(schema):
    return psycopg.connect(
        host=os.environ["POSTGRES_HOST"],
        port=os.environ["POSTGRES_PORT"],
        dbname=schema,
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        connect_timeout=10,
    )


def execute_sql(w, query):
    response = w.statement_execution.execute_statement(
        warehouse_id=os.environ["DATABRICKS_WAREHOUSE_ID"],
        statement=query,
        wait_timeout="10s",
    )

    deadline = time.monotonic() + 300

    while response.status.state in (
        StatementState.PENDING,
        StatementState.RUNNING,
    ):
        if time.monotonic() >= deadline:
            w.statement_execution.cancel_execution(response.statement_id)

            raise TimeoutError(
                "SQL cancellation requested; verify terminal "
                f"state before retry: {response.statement_id}"
            )

        time.sleep(2)

        response = w.statement_execution.get_statement(response.statement_id)

    if response.status.state != StatementState.SUCCEEDED:
        raise RuntimeError(f"SQL execution failed: {response.status}")

    return response


def scalar(w, query):
    response = execute_sql(w, query)
    return int(response.result.data_array[0][0])


# ============================================================
# Warehouse discovery
# ============================================================


def get_warehouses(connection):
    with connection.cursor() as cur:
        cur.execute(
            """
            SELECT warehouse_id, time_zone
            FROM wms.warehouse
            ORDER BY warehouse_id
            """
        )

        rows = cur.fetchall()

    if not rows:
        raise ValueError("No warehouses found")

    warehouses = []

    for warehouse_id, timezone in rows:
        ZoneInfo(timezone)

        warehouses.append(
            {
                "warehouse_id": warehouse_id,
                "timezone": timezone,
            }
        )

    return warehouses


# ============================================================
# Watermark management
# ============================================================


def get_watermark(
    w,
    schema,
    name,
    target,
    watermark_column,
    scope_id,
):
    response = execute_sql(
        w,
        f"""
        SELECT unix_micros(last_watermark_utc)
        FROM {control_name(target)}
        WHERE source_schema = {literal(schema)}
          AND source_table = {literal(name)}
          AND watermark_column = {literal(watermark_column)}
          AND scope_id = {literal(scope_id)}
        """,
    )

    rows = response.result.data_array if response.result else None

    if not rows:
        return None

    if len(rows) != 1 or rows[0][0] is None:
        raise ValueError("Duplicate or unmigrated watermark")

    return EPOCH + timedelta(microseconds=int(rows[0][0]))


def calculate_window(
    last_watermark,
    initial_watermark,
    window_end,
    timezone,
    overlap_minutes=30,
):
    tz = ZoneInfo(timezone)

    if overlap_minutes < 0:
        raise ValueError("Negative overlap")

    for value in (
        last_watermark,
        initial_watermark,
        window_end,
    ):
        if value is not None and value.utcoffset() is None:
            raise ValueError("Timezone-aware checkpoint required")

    end = window_end.astimezone(UTC)

    start = (
        initial_watermark.astimezone(UTC)
        if last_watermark is None
        else last_watermark.astimezone(UTC) - timedelta(minutes=overlap_minutes)
    )

    if (last_watermark is not None and end <= last_watermark) or start >= end:
        raise ValueError("Checkpoint did not advance")

    # Conservative envelope for ordinary DST transitions.
    padding = timedelta(hours=2)

    local_start = start.astimezone(tz).replace(tzinfo=None)

    local_end = end.astimezone(tz).replace(tzinfo=None)

    return {
        "start_utc": start,
        "end_utc": end,
        "window_start": min(local_start, local_end) - padding,
        "window_end": max(local_start, local_end) + padding,
    }


def update_watermark(
    w,
    schema,
    target,
    name,
    watermark_column,
    checkpoint_utc,
    run_id,
    scope_id,
):
    if checkpoint_utc.utcoffset() is None:
        raise ValueError("Timezone-aware checkpoint required")

    delta = checkpoint_utc.astimezone(UTC) - EPOCH

    micros = (delta.days * 86400 + delta.seconds) * 1000000 + delta.microseconds

    execute_sql(
        w,
        f"""
        MERGE INTO {control_name(target)} AS t

        USING (
            SELECT
                {literal(schema)} AS source_schema,
                {literal(name)} AS source_table,
                {literal(scope_id)} AS scope_id,
                {literal(watermark_column)} AS watermark_column,
                timestamp_micros({micros}) AS last_watermark_utc,
                {literal(run_id)} AS last_run_id
        ) AS s

        ON t.source_schema = s.source_schema
        AND t.source_table = s.source_table
        AND t.scope_id = s.scope_id
        AND t.watermark_column = s.watermark_column

        WHEN MATCHED AND (
            t.last_watermark_utc IS NULL
            OR s.last_watermark_utc > t.last_watermark_utc
        )
        THEN UPDATE SET
            t.last_watermark_utc = s.last_watermark_utc,
            t.last_run_id = s.last_run_id,
            t.updated_at = current_timestamp()

        WHEN NOT MATCHED THEN INSERT (
            source_schema,
            source_table,
            scope_id,
            watermark_column,
            last_watermark,
            last_watermark_utc,
            last_run_id,
            updated_at
        )
        VALUES (
            s.source_schema,
            s.source_table,
            s.scope_id,
            s.watermark_column,
            CAST('1970-01-01 00:00:00' AS TIMESTAMP_NTZ),
            s.last_watermark_utc,
            s.last_run_id,
            current_timestamp()
        )
        """,
    )


# ============================================================
# Source schema discovery and column validation
# ============================================================


def get_source_schema(connection, schema, name):
    query = """
        SELECT
            column_name,
            data_type,
            is_nullable,
            numeric_precision,
            numeric_scale
        FROM information_schema.columns
        WHERE table_schema = %s
          AND table_name = %s
        ORDER BY ordinal_position
    """

    with connection.cursor() as cur:
        cur.execute(query, (schema, name))
        rows = cur.fetchall()

    if not rows:
        raise ValueError(f"No columns found for {schema}.{name}")

    return {
        column_name: {
            "data_type": data_type,
            "nullable": is_nullable == "YES",
            "precision": precision,
            "scale": scale,
        }
        for (
            column_name,
            data_type,
            is_nullable,
            precision,
            scale,
        ) in rows
    }


def get_target_schema(w, env, schema, name):
    target = target_name(env, schema, name)

    try:
        table = w.tables.get(target)

    except NotFound:
        return {}

    return {
        column.name: {
            "data_type": column.type_text,
            "nullable": column.nullable,
        }
        for column in table.columns or []
    }


def validate_source_schema(w, table, env, source_schema):
    schema = table["schema"]
    name = table["name"]

    target = target_name(env, schema, name)

    configured_columns = table.get("columns", "*")

    if name == "order_header" and configured_columns == "*":
        raise ValueError("order_header requires an explicit column allowlist")

    if configured_columns == "*":
        selected_columns = list(source_schema)

    elif (
        isinstance(configured_columns, list)
        and configured_columns
        and all(isinstance(column, str) for column in configured_columns)
    ):
        selected_columns = list(configured_columns)

    else:
        raise ValueError("Invalid column configuration")

    if len(selected_columns) != len(set(selected_columns)):
        raise ValueError("Duplicate configured columns")

    missing = set(selected_columns) - set(source_schema)

    if missing:
        raise ValueError(
            f"Missing required columns in {schema}.{name}: {sorted(missing)}"
        )

    if set(selected_columns) & RESERVED_COLUMNS:
        raise ValueError("Reserved source columns")

    target_schema = get_target_schema(w, env, schema, name)

    if target_schema:
        target_columns = set(target_schema) - RESERVED_COLUMNS

        removed_columns = target_columns - set(source_schema)

        if removed_columns:
            raise ValueError(
                f"Removed source columns in {target}: {sorted(removed_columns)}"
            )

        added_columns = set(selected_columns) - target_columns

        if added_columns:
            logger.info(
                "New approved columns for %s: %s",
                target,
                sorted(added_columns),
            )

    return selected_columns


# ============================================================
# PostgreSQL extraction
# ============================================================


def build_filter(
    table,
    window_start=None,
    window_end=None,
    warehouse_id=None,
):
    mode = table["load_mode"]

    if mode == "full":
        return SQL(""), ()

    if (
        mode != "incremental"
        or warehouse_id is None
        or window_start is None
        or window_end is None
        or window_start >= window_end
    ):
        raise ValueError("Invalid incremental extraction parameters")

    column = Identifier(table["watermark_column"])

    condition = SQL(" WHERE src.{} >= %s AND src.{} < %s").format(column, column)

    if "warehouse_column" in table:
        condition += SQL(" AND src.{} = %s").format(
            Identifier(table["warehouse_column"])
        )

    elif "warehouse_join" in table:
        join = table["warehouse_join"]

        condition += SQL(
            """
            AND EXISTS (
                SELECT 1
                FROM {}.{} AS p
                WHERE p.{} = src.{}
                  AND p.{} = %s
            )
            """
        ).format(
            Identifier(table["schema"]),
            Identifier(join["table"]),
            Identifier(join["parent_key"]),
            Identifier(join["source_key"]),
            Identifier(join["warehouse_column"]),
        )

    else:
        raise ValueError("Missing warehouse relationship")

    return condition, (
        window_start,
        window_end,
        warehouse_id,
    )


def count_source_rows(
    connection,
    table,
    window_start=None,
    window_end=None,
    warehouse_id=None,
):
    condition, params = build_filter(
        table,
        window_start,
        window_end,
        warehouse_id,
    )

    query = (
        SQL("SELECT COUNT(*) FROM {}.{} AS src").format(
            Identifier(table["schema"]),
            Identifier(table["name"]),
        )
        + condition
    )

    with connection.cursor() as cur:
        cur.execute(query, params)
        return cur.fetchone()[0]


def extract_batches(
    connection,
    table,
    selected_columns,
    batch_size=50000,
    window_start=None,
    window_end=None,
    warehouse_id=None,
):
    if batch_size <= 0:
        raise ValueError("Invalid batch size")

    if not selected_columns:
        raise ValueError("Missing selected columns")

    projection = SQL(", ").join(
        SQL("src.{}").format(Identifier(column)) for column in selected_columns
    )

    condition, params = build_filter(
        table,
        window_start,
        window_end,
        warehouse_id,
    )

    query = (
        SQL("SELECT {} FROM {}.{} AS src").format(
            projection,
            Identifier(table["schema"]),
            Identifier(table["name"]),
        )
        + condition
    )

    with connection.cursor(name=f"extract_{uuid4().hex}") as cur:
        cur.execute(query, params)

        while rows := cur.fetchmany(batch_size):
            yield rows, [column.name for column in cur.description]


# ============================================================
# Parquet serialization
# ============================================================


def get_arrow_type(column_definition):
    data_type = column_definition["data_type"]

    type_mapping = {
        "smallint": pa.int16(),
        "integer": pa.int32(),
        "bigint": pa.int64(),
        "real": pa.float32(),
        "double precision": pa.float64(),
        "boolean": pa.bool_(),
        "character varying": pa.string(),
        "character": pa.string(),
        "text": pa.string(),
        "date": pa.date32(),
        "timestamp without time zone": pa.timestamp("us"),
        "timestamp with time zone": pa.timestamp("us", tz="UTC"),
        "bytea": pa.binary(),
    }

    if data_type in ("numeric", "decimal"):
        precision = column_definition["precision"]
        scale = column_definition["scale"]

        if (
            precision is None
            or scale is None
            or not 1 <= precision <= 38
            or not 0 <= scale <= precision
        ):
            raise ValueError(
                f"Unsupported decimal definition: precision={precision}, scale={scale}"
            )

        return pa.decimal128(precision, scale)

    if data_type not in type_mapping:
        raise ValueError(f"Unsupported PostgreSQL type: {data_type}")

    return type_mapping[data_type]


def write_parquet(
    rows,
    columns,
    run_id,
    ingestion_timestamp,
    load_mode,
    source_schema,
    hashed_columns="*",
):
    if set(columns) & RESERVED_COLUMNS:
        raise ValueError("Reserved source columns")

    arrays = []
    fields = []

    # Preserve declared PostgreSQL types.
    for index, column in enumerate(columns):
        definition = source_schema[column]
        arrow_type = get_arrow_type(definition)

        values = [row[index] for row in rows]

        if not definition["nullable"] and any(value is None for value in values):
            raise ValueError(f"Unexpected NULL in column: {column}")

        arrays.append(pa.array(values, type=arrow_type))

        fields.append(
            pa.field(
                column,
                arrow_type,
                nullable=definition["nullable"],
            )
        )

    # Preserve the existing v1 record hashing behavior.
    if load_mode == "incremental":
        if hashed_columns != "*" and not isinstance(hashed_columns, list):
            raise ValueError("Invalid hash configuration")

        hash_columns = sorted(columns if hashed_columns == "*" else hashed_columns)

        if not hash_columns or set(hash_columns) - set(columns):
            raise ValueError("Invalid hash columns")

        hashes = []

        for row in rows:
            record = dict(zip(columns, row))

            payload = {column: record[column] for column in hash_columns}

            record_hash = sha256(
                json.dumps(
                    payload,
                    sort_keys=True,
                    default=str,
                    separators=(",", ":"),
                ).encode("utf-8")
            ).hexdigest()

            hashes.append(record_hash)

        arrays.append(pa.array(hashes, type=pa.string()))

        fields.append(
            pa.field(
                "_record_hash",
                pa.string(),
                nullable=False,
            )
        )

    # Add ingestion metadata.
    arrays.append(
        pa.array(
            [run_id] * len(rows),
            type=pa.string(),
        )
    )

    fields.append(
        pa.field(
            "_run_id",
            pa.string(),
            nullable=False,
        )
    )

    timestamp_type = pa.timestamp("us", tz="UTC")

    arrays.append(
        pa.array(
            [ingestion_timestamp] * len(rows),
            type=timestamp_type,
        )
    )

    fields.append(
        pa.field(
            "_ingested_at",
            timestamp_type,
            nullable=False,
        )
    )

    arrow_table = pa.Table.from_arrays(
        arrays,
        schema=pa.schema(fields),
    )

    buffer = BytesIO()

    pq.write_table(
        arrow_table,
        buffer,
        compression="snappy",
    )

    buffer.seek(0)

    return buffer


# ============================================================
# Databricks staging
# ============================================================


def upload_to_databricks(w, destination, buffer):
    w.files.upload(
        destination,
        buffer,
        overwrite=False,
    )


def read_files(source):
    return f"read_files({literal(source)}, format => 'parquet')"


def get_staged_columns(w, source):
    response = execute_sql(
        w,
        f"""
        SELECT *
        FROM {read_files(source)}
        LIMIT 0
        """,
    )

    columns = response.manifest.schema.columns

    if not columns:
        raise ValueError("No staged columns found")

    return [column.name for column in columns]


# ============================================================
# Bronze loading and native Delta schema evolution
# ============================================================


def load_bronze(
    w,
    source,
    load_mode,
    env,
    schema,
    name,
    selected_columns,
):
    target = target_name(env, schema, name)
    staged = read_files(source)

    if load_mode not in ("full", "incremental"):
        raise ValueError("Unsupported load mode")

    if not selected_columns:
        raise ValueError("Missing approved columns")

    if set(selected_columns) & RESERVED_COLUMNS:
        raise ValueError("Reserved source columns")

    required_metadata = {
        "_run_id",
        "_ingested_at",
    }

    if load_mode == "incremental":
        required_metadata.add("_record_hash")

    expected_columns = set(selected_columns) | required_metadata

    staged_columns = get_staged_columns(w, source)

    # Reject rescued data instead of silently dropping it.
    if "_rescued_data" in staged_columns:
        rescued_count = scalar(
            w,
            f"""
            SELECT COUNT(*)
            FROM {staged}
            WHERE _rescued_data IS NOT NULL
            """,
        )

        if rescued_count:
            raise ValueError(f"{rescued_count} rows contain rescued data")

        staged_columns.remove("_rescued_data")

    actual_columns = set(staged_columns)

    if actual_columns != expected_columns:
        raise ValueError(
            "Staged schema mismatch. "
            f"Missing: {sorted(expected_columns - actual_columns)}. "
            f"Unexpected: {sorted(actual_columns - expected_columns)}"
        )

    quoted_columns = [quote_column(column) for column in staged_columns]

    projection = ", ".join(quoted_columns)

    # Create new tables with native type widening enabled.
    execute_sql(
        w,
        f"""
        CREATE TABLE IF NOT EXISTS {target}
        USING DELTA
        TBLPROPERTIES (
            'delta.enableTypeWidening' = 'true'
        )
        AS
        SELECT {projection}
        FROM {staged}
        WHERE 1 = 0
        """,
    )

    target_schema = get_target_schema(w, env, schema, name)

    # Omitted target columns must permit NULL.
    for column in set(target_schema) - actual_columns:
        if target_schema[column]["nullable"] is not True:
            raise ValueError(f"Cannot omit non-nullable column: {column}")

    # Choose the idempotency strategy.
    if load_mode == "incremental":
        condition = "t._record_hash = s._record_hash"

        source_query = f"""
            SELECT {projection}
            FROM {staged}
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY _record_hash
                ORDER BY _ingested_at
            ) = 1
        """

    else:
        condition = "t._run_id = s._run_id"

        source_query = f"""
            SELECT {projection}
            FROM {staged}
        """

    insert_values = ", ".join(f"s.{column}" for column in quoted_columns)

    # Delta manages schema evolution and supported widening.
    response = execute_sql(
        w,
        f"""
        MERGE WITH SCHEMA EVOLUTION INTO {target} AS t

        USING (
            {source_query}
        ) AS s

        ON {condition}

        WHEN NOT MATCHED THEN INSERT (
            {projection}
        )
        VALUES (
            {insert_values}
        )
        """,
    )

    # Verify expected columns after schema evolution.
    updated_schema = get_target_schema(w, env, schema, name)

    missing = expected_columns - set(updated_schema)

    if missing:
        raise ValueError(f"Missing target columns after merge: {sorted(missing)}")

    added_columns = set(updated_schema) - set(target_schema)

    if added_columns:
        logger.info(
            "Schema evolution completed for %s: %s",
            target,
            sorted(added_columns),
        )

    # Report native type changes without implementing
    # a custom compatibility engine.
    for column in set(target_schema) & set(updated_schema):
        previous_type = target_schema[column]["data_type"]
        current_type = updated_schema[column]["data_type"]

        if previous_type != current_type:
            logger.info(
                "Type evolution in %s.%s: %s -> %s",
                target,
                column,
                previous_type,
                current_type,
            )

    logger.info(
        "Bronze merge completed for %s",
        target,
    )

    return response


# ============================================================
# Load validation
# ============================================================


def validate_incremental_load(
    w,
    source,
    env,
    schema,
    name,
    source_count,
):
    target = target_name(env, schema, name)
    staged = read_files(source)

    actual = scalar(
        w,
        f"SELECT COUNT(*) FROM {staged}",
    )

    if actual != source_count:
        raise ValueError(f"Staged count mismatch: {actual} != {source_count}")

    missing = scalar(
        w,
        f"""
        SELECT COUNT(*)
        FROM (
            SELECT DISTINCT _record_hash
            FROM {staged}
        ) AS s
        LEFT ANTI JOIN {target} AS t
            ON s._record_hash = t._record_hash
        """,
    )

    if missing:
        raise ValueError(f"{missing} missing record versions")

    logger.info(
        "Incremental validation passed: %s",
        target,
    )


def validate_load(
    w,
    source_count,
    env,
    schema,
    name,
    run_id,
):
    target = target_name(env, schema, name)

    actual = scalar(
        w,
        f"""
        SELECT COUNT(*)
        FROM {target}
        WHERE _run_id = {literal(run_id)}
        """,
    )

    if actual != source_count:
        raise ValueError(f"Row count mismatch: {actual} != {source_count}")

    logger.info(
        "Full-load validation passed: %s (%s rows)",
        target,
        actual,
    )

    return actual


# ============================================================
# Manifest management
# ============================================================


def metadata(table, warehouse):
    return {
        "load_mode": table["load_mode"],
        "warehouse_id": (warehouse["warehouse_id"] if warehouse else None),
        "timezone": (warehouse["timezone"] if warehouse else None),
        "watermark_column": table.get("watermark_column", ""),
        "hashed_columns": table.get("hashed_columns", "*"),
        "hash_version": HASH_VERSION,
        "columns": table.get("columns", "*"),
        "warehouse_column": table.get("warehouse_column"),
        "warehouse_join": table.get("warehouse_join"),
    }


def write_manifest(w, destination, manifest):
    with BytesIO(
        json.dumps(
            manifest,
            indent=2,
        ).encode("utf-8")
    ) as buffer:
        upload_to_databricks(
            w,
            destination,
            buffer,
        )


def read_manifest(w, manifest_path):
    try:
        response = w.files.download(manifest_path)

        with response.contents as file:
            return json.load(file)

    except NotFound:
        return None


def validate_manifest(
    manifest,
    table,
    run_id,
    warehouse,
    run_path,
):
    expected = {
        "run_id": run_id,
        "source_schema": table["schema"],
        "source_table": table["name"],
        **metadata(table, warehouse),
    }

    legacy_full = table["load_mode"] == "full" and "warehouse_id" not in manifest

    for key, value in expected.items():
        if (
            legacy_full
            and key not in manifest
            and key
            not in (
                "run_id",
                "source_schema",
                "source_table",
                "load_mode",
            )
        ):
            continue

        if key not in manifest or manifest[key] != value:
            raise ValueError(f"Manifest mismatch: {key}")

    count = manifest["source_count"]

    if (
        count < 0
        or count != manifest["extracted_count"]
        or bool(count) != bool(manifest["files"])
    ):
        raise ValueError("Invalid manifest counts/files")

    staging_path = manifest["staging_path"]

    if not staging_path.startswith(run_path + "/attempt_"):
        raise ValueError("Invalid staging path")

    files = manifest["files"]

    if len(files) != len(set(files)):
        raise ValueError("Duplicate manifest files")

    for file in files:
        if not re.fullmatch(
            re.escape(staging_path) + r"/part_\d+\.parquet",
            file,
        ):
            raise ValueError(f"Invalid manifest file: {file}")

    if table["load_mode"] == "incremental":
        checkpoint = datetime.fromisoformat(manifest["checkpoint_utc"])

        if checkpoint.utcoffset() is None:
            raise ValueError("Invalid manifest checkpoint")

        start = datetime.fromisoformat(manifest["window_start"])

        end = datetime.fromisoformat(manifest["window_end"])

        if start >= end:
            raise ValueError("Invalid manifest window")


# ============================================================
# Extraction and staging orchestration
# ============================================================


def stage_table(
    w,
    table,
    env,
    defaults,
    run_id,
    staging_path,
    window_start,
    window_end,
    warehouse=None,
    checkpoint_utc=None,
):
    started = datetime.now(UTC)

    warehouse_id = warehouse["warehouse_id"] if warehouse else None

    total = 0
    files = []

    with get_connection(table["schema"]) as conn:
        conn.isolation_level = IsolationLevel.REPEATABLE_READ

        conn.read_only = True

        # Discover the schema in the same transaction
        # used for counting and extracting source rows.
        source_schema = get_source_schema(
            conn,
            table["schema"],
            table["name"],
        )

        selected_columns = validate_source_schema(
            w,
            table,
            env,
            source_schema,
        )

        # Fail early for unsupported source types.
        for column in selected_columns:
            get_arrow_type(source_schema[column])

        count = count_source_rows(
            conn,
            table,
            window_start,
            window_end,
            warehouse_id,
        )

        w.files.create_directory(staging_path)

        for index, (rows, columns) in enumerate(
            extract_batches(
                connection=conn,
                table=table,
                selected_columns=selected_columns,
                batch_size=defaults["batch_size"],
                window_start=window_start,
                window_end=window_end,
                warehouse_id=warehouse_id,
            ),
            1,
        ):
            destination = f"{staging_path}/part_{index:05d}.parquet"

            with write_parquet(
                rows=rows,
                columns=columns,
                run_id=run_id,
                ingestion_timestamp=started,
                load_mode=table["load_mode"],
                source_schema=source_schema,
                hashed_columns=table.get("hashed_columns", "*"),
            ) as buffer:
                upload_to_databricks(
                    w,
                    destination,
                    buffer,
                )

            total += len(rows)
            files.append(destination)

            logger.info(
                "Batch %s: %s rows",
                index,
                len(rows),
            )

    if count != total:
        raise ValueError(f"Extraction mismatch: {count} != {total}")

    return {
        "run_id": run_id,
        "source_schema": table["schema"],
        "source_table": table["name"],
        "source_count": count,
        "extracted_count": total,
        "extract_started_at": started.isoformat(),
        "extract_ended_at": datetime.now(UTC).isoformat(),
        "ingested_at": started.isoformat(),
        "staging_path": staging_path,
        "files": files,
        "selected_columns": selected_columns,
        "source_schema_definition": {
            column: source_schema[column] for column in selected_columns
        },
        **metadata(table, warehouse),
        "window_start": (window_start.isoformat() if window_start else None),
        "window_end": (window_end.isoformat() if window_end else None),
        "checkpoint_utc": (checkpoint_utc.isoformat() if checkpoint_utc else None),
    }


# ============================================================
# Table ingestion
# ============================================================


def ingest_table(
    w,
    table,
    env,
    defaults,
    run_id,
    warehouse=None,
):
    schema = ident(table["schema"])
    name = ident(table["name"])
    mode = table["load_mode"]

    target = target_name(env, schema, name)

    if mode not in ("full", "incremental"):
        raise ValueError("Invalid load mode")

    if (mode == "incremental") != (warehouse is not None):
        raise ValueError("Invalid warehouse scope")

    scope = str(warehouse["warehouse_id"]) if warehouse else "global"

    run_path = f"/Volumes/harborline_{env}/bronze/staging/{schema}_{name}/{run_id}"

    if warehouse:
        run_path += f"/warehouse_{scope}"

    manifest_path = f"{run_path}/manifest.json"

    configured_columns = table.get("columns", "*")

    if name == "order_header" and configured_columns == "*":
        raise ValueError("order_header requires an explicit column allowlist")

    manifest = read_manifest(w, manifest_path)

    # Start a new extraction if no completed manifest exists.
    if manifest is None:
        start = None
        end = None
        checkpoint = None

        if warehouse:
            last = get_watermark(
                w,
                schema,
                name,
                env,
                table["watermark_column"],
                scope,
            )

            initial = datetime.fromisoformat(table["initial_watermark_utc"])

            window = calculate_window(
                last,
                initial,
                datetime.now(UTC),
                warehouse["timezone"],
                table.get("overlap_minutes", 30),
            )

            start = window["window_start"]
            end = window["window_end"]
            checkpoint = window["end_utc"]

        elif w.tables.exists(target).table_exists:
            existing_count = scalar(
                w,
                f"""
                SELECT COUNT(*)
                FROM {target}
                WHERE _run_id = {literal(run_id)}
                """,
            )

            if existing_count:
                raise ValueError(
                    "Landed full run has no manifest; recover original staging"
                )

        staging_path = f"{run_path}/attempt_{uuid4().hex}"

        manifest = stage_table(
            w=w,
            table=table,
            env=env,
            defaults=defaults,
            run_id=run_id,
            staging_path=staging_path,
            window_start=start,
            window_end=end,
            warehouse=warehouse,
            checkpoint_utc=checkpoint,
        )

        write_manifest(
            w,
            manifest_path,
            manifest,
        )

    else:
        logger.info(
            "Reusing manifest: %s",
            manifest_path,
        )

    # Validate the completed extraction.
    validate_manifest(
        manifest,
        table,
        run_id,
        warehouse,
        run_path,
    )

    selected_columns = manifest.get("selected_columns")

    if (
        not isinstance(selected_columns, list)
        or not selected_columns
        or not all(isinstance(column, str) for column in selected_columns)
    ):
        raise ValueError(
            "Manifest has no approved column list; manual recovery review required"
        )

    if len(selected_columns) != len(set(selected_columns)):
        raise ValueError("Duplicate manifest columns")

    if set(selected_columns) & RESERVED_COLUMNS:
        raise ValueError("Reserved manifest columns")

    if configured_columns != "*" and set(selected_columns) != set(configured_columns):
        raise ValueError("Manifest columns differ from approved configuration")

    # Load non-empty extractions.
    if manifest["source_count"] > 0:
        source = manifest["staging_path"] + "/*.parquet"

        staged_count = scalar(
            w,
            f"""
            SELECT COUNT(*)
            FROM {read_files(source)}
            """,
        )

        if staged_count != manifest["source_count"]:
            raise ValueError("Staged count mismatch before merge")

        load_bronze(
            w=w,
            source=source,
            load_mode=mode,
            env=env,
            schema=schema,
            name=name,
            selected_columns=selected_columns,
        )

        if warehouse:
            validate_incremental_load(
                w,
                source,
                env,
                schema,
                name,
                manifest["source_count"],
            )

        else:
            validate_load(
                w,
                manifest["source_count"],
                env,
                schema,
                name,
                run_id,
            )

    # Validate empty full extractions when a target exists.
    elif not warehouse and w.tables.exists(target).table_exists:
        validate_load(
            w,
            0,
            env,
            schema,
            name,
            run_id,
        )

    # Advance the watermark only after successful validation.
    if warehouse:
        checkpoint = datetime.fromisoformat(manifest["checkpoint_utc"])

        update_watermark(
            w,
            schema,
            env,
            name,
            table["watermark_column"],
            checkpoint,
            run_id,
            scope,
        )

    logger.info(
        "Completed %s scope %s: %s extracted",
        target,
        scope,
        manifest["source_count"],
    )


# ============================================================
# Entry point
# ============================================================


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--run-id",
        help="Reuse an existing run ID for recovery",
    )

    args = parser.parse_args()

    run_id = UUID(args.run_id).hex if args.run_id else uuid4().hex

    config = load_config()

    env = config["target"]
    defaults = config["defaults"]
    tables = config["tables"]

    if env not in ("dev", "prod"):
        raise ValueError("Invalid target environment")

    w = WorkspaceClient()

    logger.info(
        "Starting run %s in %s",
        run_id,
        env,
    )

    warehouses = []

    if any(table["load_mode"] == "incremental" for table in tables):
        with get_connection("wms") as conn:
            warehouses = get_warehouses(conn)

    for table in tables:
        if table["load_mode"] == "incremental":
            for warehouse in warehouses:
                ingest_table(
                    w=w,
                    table=table,
                    env=env,
                    defaults=defaults,
                    run_id=run_id,
                    warehouse=warehouse,
                )

        else:
            ingest_table(
                w=w,
                table=table,
                env=env,
                defaults=defaults,
                run_id=run_id,
            )

    logger.info(
        "Completed run: %s",
        run_id,
    )


if __name__ == "__main__":
    main()
