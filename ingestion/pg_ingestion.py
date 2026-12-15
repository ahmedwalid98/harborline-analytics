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

import pandas as pd
import psycopg
import yaml
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import NotFound
from databricks.sdk.service.sql import StatementState
from dotenv import load_dotenv
from psycopg import IsolationLevel
from psycopg.sql import SQL, Identifier

load_dotenv()
logging.basicConfig(
    level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s"
)
logger = logging.getLogger(__name__)
HASH_VERSION = "v1"
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def ident(value):
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", value):
        raise ValueError(f"Invalid identifier: {value!r}")
    return value


def literal(value):
    # Restrict interpolated SQL strings to generated paths and trusted identifiers.
    value = str(value)
    if not re.fullmatch(r"[A-Za-z0-9_./*:+-]+", value):
        raise ValueError(f"Invalid SQL literal: {value!r}")
    return "'" + value + "'"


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


def get_warehouses(connection):
    with connection.cursor() as cur:
        cur.execute(
            "SELECT warehouse_id, time_zone FROM wms.warehouse ORDER BY warehouse_id"
        )
        rows = cur.fetchall()
    if not rows:
        raise ValueError("No warehouses found")
    result = []
    for warehouse_id, timezone in rows:
        ZoneInfo(timezone)
        result.append({"warehouse_id": warehouse_id, "timezone": timezone})
    return result


def execute_sql(w, query):
    response = w.statement_execution.execute_statement(
        warehouse_id=os.environ["DATABRICKS_WAREHOUSE_ID"],
        statement=query,
        wait_timeout="10s",
    )
    deadline = time.monotonic() + 300
    while response.status.state in (StatementState.PENDING, StatementState.RUNNING):
        if time.monotonic() >= deadline:
            w.statement_execution.cancel_execution(response.statement_id)
            raise TimeoutError(
                f"SQL cancellation requested; verify terminal state before retry: {response.statement_id}"
            )
        time.sleep(2)
        response = w.statement_execution.get_statement(response.statement_id)
    if response.status.state != StatementState.SUCCEEDED:
        raise RuntimeError(f"SQL execution failed: {response.status}")
    return response


def scalar(w, query):
    return int(execute_sql(w, query).result.data_array[0][0])


def get_watermark(w, schema, name, target, watermark_column, scope_id):
    response = execute_sql(
        w,
        f"""SELECT unix_micros(last_watermark_utc)
        FROM {control_name(target)} WHERE source_schema={literal(schema)}
        AND source_table={literal(name)} AND watermark_column={literal(watermark_column)}
        AND scope_id={literal(scope_id)}""",
    )
    rows = response.result.data_array if response.result else None
    if not rows:
        return None
    if len(rows) != 1 or rows[0][0] is None:
        raise ValueError("Duplicate or unmigrated watermark")
    return EPOCH + timedelta(microseconds=int(rows[0][0]))


def calculate_window(
    last_watermark, initial_watermark, window_end, timezone, overlap_minutes=30
):
    tz = ZoneInfo(timezone)
    if overlap_minutes < 0:
        raise ValueError("Negative overlap")
    for value in (last_watermark, initial_watermark, window_end):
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
    # Conservative envelope for ordinary DST changes <= 2 hours.
    # Includes future-looking local labels during a repeated hour, not future UTC checkpoints.
    padding = timedelta(hours=2)
    a = start.astimezone(tz).replace(tzinfo=None)
    b = end.astimezone(tz).replace(tzinfo=None)
    return {
        "start_utc": start,
        "end_utc": end,
        "window_start": min(a, b) - padding,
        "window_end": max(a, b) + padding,
    }


def update_watermark(
    w, schema, target, name, watermark_column, checkpoint_utc, run_id, scope_id
):
    if checkpoint_utc.utcoffset() is None:
        raise ValueError("Timezone-aware checkpoint required")
    delta = checkpoint_utc.astimezone(UTC) - EPOCH
    micros = (delta.days * 86400 + delta.seconds) * 1000000 + delta.microseconds
    execute_sql(
        w,
        f"""MERGE INTO {control_name(target)} t USING (
        SELECT {literal(schema)} source_schema, {literal(name)} source_table,
        {literal(scope_id)} scope_id, {literal(watermark_column)} watermark_column,
        timestamp_micros({micros}) last_watermark_utc, {literal(run_id)} last_run_id
    ) s ON t.source_schema=s.source_schema AND t.source_table=s.source_table
        AND t.scope_id=s.scope_id AND t.watermark_column=s.watermark_column
    WHEN MATCHED AND (t.last_watermark_utc IS NULL OR s.last_watermark_utc > t.last_watermark_utc)
        THEN UPDATE SET t.last_watermark_utc=s.last_watermark_utc, t.last_run_id=s.last_run_id, t.updated_at=current_timestamp()
    WHEN NOT MATCHED THEN INSERT (source_schema,source_table,scope_id,watermark_column,last_watermark,last_watermark_utc,last_run_id,updated_at)
        VALUES (s.source_schema,s.source_table,s.scope_id,s.watermark_column,CAST('1970-01-01 00:00:00' AS TIMESTAMP_NTZ),s.last_watermark_utc,s.last_run_id,current_timestamp())""",
    )


def build_filter(table, window_start=None, window_end=None, warehouse_id=None):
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
    col = Identifier(table["watermark_column"])
    condition = SQL(" WHERE src.{} >= %s AND src.{} < %s").format(col, col)
    if "warehouse_column" in table:
        condition += SQL(" AND src.{} = %s").format(
            Identifier(table["warehouse_column"])
        )
    elif "warehouse_join" in table:
        j = table["warehouse_join"]
        condition += SQL(
            " AND EXISTS (SELECT 1 FROM {}.{} p WHERE p.{} = src.{} AND p.{} = %s)"
        ).format(
            Identifier(table["schema"]),
            Identifier(j["table"]),
            Identifier(j["parent_key"]),
            Identifier(j["source_key"]),
            Identifier(j["warehouse_column"]),
        )
    else:
        raise ValueError("Missing warehouse relationship")
    return condition, (window_start, window_end, warehouse_id)


def count_source_rows(
    connection, table, window_start=None, window_end=None, warehouse_id=None
):
    condition, params = build_filter(table, window_start, window_end, warehouse_id)
    query = (
        SQL("SELECT COUNT(*) FROM {}.{} AS src").format(
            Identifier(table["schema"]), Identifier(table["name"])
        )
        + condition
    )
    with connection.cursor() as cur:
        cur.execute(query, params)
        return cur.fetchone()[0]


def extract_batches(
    connection,
    table,
    batch_size=50000,
    window_start=None,
    window_end=None,
    warehouse_id=None,
):
    if batch_size <= 0:
        raise ValueError("Invalid batch size")
    columns = table.get("columns", "*")
    if columns == "*":
        if table["name"] == "order_header":
            raise ValueError("order_header requires explicit approved column allowlist")
        projection = SQL("src.*")
    elif isinstance(columns, list) and columns:
        projection = SQL(", ").join(
            SQL("src.{}").format(Identifier(c)) for c in columns
        )
    else:
        raise ValueError("Invalid projection")
    condition, params = build_filter(table, window_start, window_end, warehouse_id)
    query = (
        SQL("SELECT {} FROM {}.{} AS src").format(
            projection, Identifier(table["schema"]), Identifier(table["name"])
        )
        + condition
    )
    with connection.cursor(name=f"extract_{uuid4().hex}") as cur:
        cur.execute(query, params)
        while rows := cur.fetchmany(batch_size):
            yield rows, [c.name for c in cur.description]


def write_parquet(
    rows, columns, run_id, ingestion_timestamp, load_mode, hashed_columns="*"
):
    if set(columns) & {"_record_hash", "_run_id", "_ingested_at"}:
        raise ValueError("Reserved source column")
    df = pd.DataFrame(rows, columns=columns)
    if load_mode == "incremental":
        if hashed_columns != "*" and not isinstance(hashed_columns, list):
            raise ValueError("Invalid hash configuration")
        hash_columns = sorted(columns if hashed_columns == "*" else hashed_columns)
        if not hash_columns or set(hash_columns) - set(columns):
            raise ValueError("Invalid hash columns")
        hashes = []
        for row in rows:
            record = dict(zip(columns, row))
            payload = {c: record[c] for c in hash_columns}
            hashes.append(
                sha256(
                    json.dumps(
                        payload, sort_keys=True, default=str, separators=(",", ":")
                    ).encode("utf-8")
                ).hexdigest()
            )
        df["_record_hash"] = hashes
    df["_run_id"] = run_id
    df["_ingested_at"] = ingestion_timestamp
    buffer = BytesIO()
    df.to_parquet(buffer, engine="pyarrow", compression="snappy", index=False)
    buffer.seek(0)
    return buffer


def upload_to_databricks(w, destination, buffer):
    w.files.upload(destination, buffer, overwrite=False)


def read_files(source):
    return f"read_files({literal(source)}, format => 'parquet')"


def load_bronze(w, source, load_mode, env, schema, name):

    target = target_name(env, schema, name)
    staged = read_files(source)

    if load_mode not in ("full", "incremental"):
        raise ValueError("Unsupported load mode")

    # 1. Retrieve actual staged columns
    staged_columns = get_staged_columns(w, source)

    # 2. Validate required metadata
    required_columns = {"_run_id", "_ingested_at"}

    if load_mode == "incremental":
        required_columns.add("_record_hash")

    missing_columns = required_columns - set(staged_columns)

    if missing_columns:
        raise ValueError(f"Missing staged metadata: {missing_columns}")

    # 3. Create target if it does not exist
    create_query = f"""
        CREATE TABLE IF NOT EXISTS {target}
        USING DELTA
        AS
        SELECT *
        FROM {staged}
        WHERE 1 = 0
    """

    execute_sql(w, create_query)

    # 4. Retrieve target schema
    target_schema = get_target_schema(w, env, schema, name)

    # 5. Ensure staged columns exist in target
    unexpected_columns = set(staged_columns) - set(target_schema)

    if unexpected_columns:
        raise ValueError(f"Staged columns missing from target: {unexpected_columns}")

    # 6. Check omitted target columns
    omitted_columns = set(target_schema) - set(staged_columns)

    for column in omitted_columns:
        if target_schema[column]["nullable"] is not True:
            raise ValueError(f"Cannot omit non-nullable column: {column}")

    if omitted_columns:
        logger.info(
            "Target columns absent from staging for %s: %s",
            target,
            sorted(omitted_columns),
        )

    # 7. Generate dynamic INSERT columns and values
    quoted_columns = [
        "`" + column.replace("`", "``") + "`" for column in staged_columns
    ]

    insert_columns = ", ".join(quoted_columns)

    insert_values = ", ".join(f"s.{column}" for column in quoted_columns)

    # 8. Choose merge strategy
    if load_mode == "incremental":
        condition = "t._record_hash = s._record_hash"

        source_query = f"""
            SELECT *
            FROM {staged}
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY _record_hash
                ORDER BY _ingested_at
            ) = 1
        """

    else:
        condition = "t._run_id = s._run_id"

        source_query = f"""
            SELECT *
            FROM {staged}
        """

    # 9. Execute merge
    merge_query = f"""
        MERGE INTO {target} AS t

        USING (
            {source_query}
        ) AS s

        ON {condition}

        WHEN NOT MATCHED THEN INSERT (
            {insert_columns}
        )
        VALUES (
            {insert_values}
        )
    """

    response = execute_sql(w, merge_query)

    logger.info(
        "Bronze merge completed for %s",
        target,
    )

    return response


def validate_incremental_load(w, source, env, schema, name, source_count):
    target = target_name(env, schema, name)
    staged = read_files(source)
    actual = scalar(w, f"SELECT COUNT(*) FROM {staged}")
    if actual != source_count:
        raise ValueError(f"Staged count mismatch: {actual} != {source_count}")
    missing = scalar(
        w,
        f"SELECT COUNT(*) FROM (SELECT DISTINCT _record_hash FROM {staged}) s LEFT ANTI JOIN {target} t ON s._record_hash=t._record_hash",
    )
    if missing:
        raise ValueError(f"{missing} missing record versions")
    logger.info("Incremental validation passed: %s", target)


def validate_load(w, source_count, env, schema, name, run_id):
    actual = scalar(
        w,
        f"SELECT COUNT(*) FROM {target_name(env, schema, name)} WHERE _run_id={literal(run_id)}",
    )
    if actual != source_count:
        raise ValueError(f"Row count mismatch: {actual} != {source_count}")
    return actual


def write_manifest(w, destination, manifest):
    with BytesIO(json.dumps(manifest, indent=2).encode("utf-8")) as buffer:
        upload_to_databricks(w, destination, buffer)


def read_manifest(w, manifest_path):
    try:
        response = w.files.download(manifest_path)
        with response.contents as file:
            return json.load(file)
    except NotFound:
        return None


def get_source_schema(connection, schema, name):
    query = """
        SELECT
            column_name,
            data_type,
            is_nullable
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
        }
        for column_name, data_type, is_nullable in rows
    }


def get_target_schema(w, env, schema, name):
    target = f"harborline_{env}.bronze.{schema}_{name}"

    try:
        table = w.tables.get(target)

    except NotFound:
        logger.info("Target table does not exist: %s", target)
        return {}

    return {
        column.name: {
            "data_type": column.type_text,
            "nullable": column.nullable,
        }
        for column in table.columns or []
    }


def normalize_data_type(data_type: str) -> str:
    data_type = data_type.lower().strip()

    type_mapping = {
        "character varying": "string",
        "character": "string",
        "text": "string",
        "integer": "int",
        "double precision": "double",
        "real": "float",
        "timestamp without time zone": "timestamp_ntz",
        "timestamp with time zone": "timestamp",
    }

    return type_mapping.get(data_type, data_type)


def is_compatible_type(
    source_type: str,
    target_type: str,
) -> bool:

    source_type = normalize_data_type(source_type)
    target_type = normalize_data_type(target_type)

    if source_type == target_type:
        return True

    safe_widening: dict[str, set[str]] = {
        "tinyint": {"smallint", "int", "bigint"},
        "smallint": {"int", "bigint"},
        "int": {"bigint"},
        "float": {"double"},
    }

    return target_type in safe_widening.get(source_type, set())


def compare_schemas(
    source_schema,
    target_schema,
    columns="*",
):

    metadata_columns = {
        "_run_id",
        "_ingested_at",
        "_record_hash",
        "_rescued_data",
    }

    source_columns = set(source_schema)
    target_columns = set(target_schema) - metadata_columns

    if columns == "*":
        allowed_columns = source_columns

    elif isinstance(columns, list) and columns:
        allowed_columns = set(columns)

    else:
        raise ValueError("Invalid column configuration")

    selected_columns = source_columns & allowed_columns

    added_columns = selected_columns - target_columns
    removed_columns = target_columns - source_columns
    excluded_columns = source_columns - allowed_columns

    missing_required_columns = allowed_columns - source_columns

    changed_types = {}
    compatible_types = {}

    for column in sorted(selected_columns & target_columns):
        source_type = normalize_data_type(source_schema[column]["data_type"])

        target_type = normalize_data_type(target_schema[column]["data_type"])

        if source_type == target_type:
            continue

        difference = {
            "source_type": source_type,
            "target_type": target_type,
        }

        if is_compatible_type(source_type, target_type):
            compatible_types[column] = difference

        else:
            changed_types[column] = difference

    return {
        "target_exists": bool(target_schema),
        "added_columns": sorted(added_columns),
        "removed_columns": sorted(removed_columns),
        "excluded_columns": sorted(excluded_columns),
        "missing_required_columns": sorted(missing_required_columns),
        "changed_types": changed_types,
        "compatible_types": compatible_types,
    }


def map_to_databricks_type(data_type):
    type_mapping = {
        "bigint": "BIGINT",
        "integer": "INT",
        "smallint": "SMALLINT",
        "character varying": "STRING",
        "character": "STRING",
        "text": "STRING",
        "boolean": "BOOLEAN",
        "real": "FLOAT",
        "double precision": "DOUBLE",
        "date": "DATE",
        "timestamp without time zone": "TIMESTAMP_NTZ",
        "timestamp with time zone": "TIMESTAMP",
        "bytea": "BINARY",
    }

    data_type = data_type.lower().strip()

    if data_type not in type_mapping:
        raise ValueError(f"Unsupported source data type: {data_type}")

    return type_mapping[data_type]


def evolve_schema(
    w,
    env,
    schema,
    name,
    source_schema,
    changes,
):
    target = f"harborline_{env}.bronze.{schema}_{name}"

    if not changes["target_exists"]:
        logger.info(
            "Schema evolution skipped: %s does not exist",
            target,
        )
        return

    if changes["missing_required_columns"]:
        raise ValueError(
            f"Missing required columns: {changes['missing_required_columns']}"
        )

    if changes["removed_columns"]:
        raise ValueError(
            f"Removed source columns require review: {changes['removed_columns']}"
        )

    if changes["changed_types"]:
        raise ValueError(
            f"Data type differences require review: {changes['changed_types']}"
        )

    added_columns = changes["added_columns"]

    if not added_columns:
        logger.info("No schema evolution required for %s", target)
        return

    column_definitions = []

    for column in added_columns:
        data_type = source_schema[column]["data_type"]

        target_type = map_to_databricks_type(data_type)

        safe_column = column.replace("`", "``")

        column_definitions.append(f"`{safe_column}` {target_type}")

    definitions = ", ".join(column_definitions)

    query = f"""
        ALTER TABLE {target}
        ADD COLUMNS ({definitions})
    """

    execute_sql(w, query)

    logger.info(
        "Schema evolved for %s. Added columns: %s",
        target,
        added_columns,
    )


def metadata(table, warehouse):
    return {
        "load_mode": table["load_mode"],
        "warehouse_id": warehouse["warehouse_id"] if warehouse else None,
        "timezone": warehouse["timezone"] if warehouse else None,
        "watermark_column": table.get("watermark_column", ""),
        "hashed_columns": table.get("hashed_columns", "*"),
        "hash_version": HASH_VERSION,
        "columns": table.get("columns", "*"),
        "warehouse_column": table.get("warehouse_column"),
        "warehouse_join": table.get("warehouse_join"),
    }


def handle_schema_evolution(w, table, env):
    schema = table["schema"]
    name = table["name"]

    with get_connection(schema) as conn:
        source_schema = get_source_schema(conn, schema, name)

    target_schema = get_target_schema(w, env, schema, name)

    changes = compare_schemas(
        source_schema=source_schema,
        target_schema=target_schema,
        columns=table.get("columns", "*"),
    )

    logger.info(
        "Schema comparison for %s.%s: %s",
        schema,
        name,
        json.dumps(changes),
    )

    if changes["missing_required_columns"]:
        raise ValueError(
            f"Missing required columns: {changes['missing_required_columns']}"
        )

    evolve_schema(
        w=w,
        env=env,
        schema=schema,
        name=name,
        source_schema=source_schema,
        changes=changes,
    )

    return source_schema


def get_staged_columns(w, source):
    staged = read_files(source)

    query = f"""
        SELECT *
        FROM {staged}
        LIMIT 0
    """

    response = execute_sql(w, query)

    columns = response.manifest.schema.columns

    if not columns:
        raise ValueError("No staged columns found")

    return [column.name for column in columns]


def validate_manifest(manifest, table, run_id, warehouse, run_path):
    expected = {
        "run_id": run_id,
        "source_schema": table["schema"],
        "source_table": table["name"],
        **metadata(table, warehouse),
    }
    # Legacy full manifests may lack the new metadata; preserve existing full retry behavior.
    legacy_full = table["load_mode"] == "full" and "warehouse_id" not in manifest
    for key, value in expected.items():
        if (
            legacy_full
            and key not in manifest
            and key not in ("run_id", "source_schema", "source_table", "load_mode")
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
    if not manifest["staging_path"].startswith(run_path + "/attempt_"):
        raise ValueError("Invalid staging path")
    if table["load_mode"] == "incremental":
        checkpoint = datetime.fromisoformat(manifest["checkpoint_utc"])
        if checkpoint.utcoffset() is None:
            raise ValueError("Invalid manifest checkpoint")
        if datetime.fromisoformat(manifest["window_start"]) >= datetime.fromisoformat(
            manifest["window_end"]
        ):
            raise ValueError("Invalid manifest window")


def stage_table(
    w,
    table,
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
    w.files.create_directory(staging_path)
    with get_connection(table["schema"]) as conn:
        conn.isolation_level = IsolationLevel.REPEATABLE_READ
        conn.read_only = True
        count = count_source_rows(conn, table, window_start, window_end, warehouse_id)
        for i, (rows, columns) in enumerate(
            extract_batches(
                conn,
                table,
                defaults["batch_size"],
                window_start,
                window_end,
                warehouse_id,
            ),
            1,
        ):
            destination = f"{staging_path}/part_{i:05d}.parquet"
            with write_parquet(
                rows,
                columns,
                run_id,
                started,
                table["load_mode"],
                table.get("hashed_columns", "*"),
            ) as buffer:
                upload_to_databricks(w, destination, buffer)
            total += len(rows)
            files.append(destination)
            logger.info("Batch %s: %s rows", i, len(rows))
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
        **metadata(table, warehouse),
        "window_start": window_start.isoformat() if window_start else None,
        "window_end": window_end.isoformat() if window_end else None,
        "checkpoint_utc": checkpoint_utc.isoformat() if checkpoint_utc else None,
    }


def ingest_table(
    w,
    table,
    env,
    defaults,
    run_id,
    warehouse=None,
):
    schema = table["schema"]
    name = table["name"]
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

    manifest = read_manifest(w, manifest_path)

    # 1. Start a new extraction
    if manifest is None:
        # NEW: Detect and handle schema changes
        source_schema = handle_schema_evolution(
            w=w,
            table=table,
            env=env,
        )

        start = None
        end = None
        checkpoint = None

        # 2. Calculate incremental extraction window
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

        # Protect full-load recovery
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

        # 3. Extract and stage records
        staging_path = f"{run_path}/attempt_{uuid4().hex}"

        manifest = stage_table(
            w,
            table,
            defaults,
            run_id,
            staging_path,
            start,
            end,
            warehouse,
            checkpoint,
        )

        # NEW: Preserve discovered source schema
        manifest["source_schema_definition"] = source_schema

        # NEW: Preserve the configured column selection
        manifest["selected_columns"] = (
            list(source_schema)
            if table.get("columns", "*") == "*"
            else table["columns"]
        )

        write_manifest(
            w,
            manifest_path,
            manifest,
        )

    # 4. Recover an existing extraction
    else:
        logger.info(
            "Reusing manifest: %s",
            manifest_path,
        )

    # 5. Validate manifest
    validate_manifest(
        manifest,
        table,
        run_id,
        warehouse,
        run_path,
    )

    # 6. Load non-empty extractions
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
            w,
            source,
            mode,
            env,
            schema,
            name,
        )

        # 7. Validate incremental loads
        if warehouse:
            validate_incremental_load(
                w,
                source,
                env,
                schema,
                name,
                manifest["source_count"],
            )

        # Validate full loads
        else:
            validate_load(
                w,
                manifest["source_count"],
                env,
                schema,
                name,
                run_id,
            )

    # 8. Handle empty full extractions
    elif not warehouse and w.tables.exists(target).table_exists:
        validate_load(
            w,
            0,
            env,
            schema,
            name,
            run_id,
        )

    # 9. Advance watermark after successful validation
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

    # 10. Report successful ingestion
    logger.info(
        "Completed %s scope %s: %s extracted",
        target,
        scope,
        manifest["source_count"],
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-id")
    args = parser.parse_args()
    run_id = UUID(args.run_id).hex if args.run_id else uuid4().hex
    config = load_config()
    w = WorkspaceClient()
    logger.info("Starting run: %s", run_id)
    warehouses = []
    if any(t["load_mode"] == "incremental" for t in config["tables"]):
        with get_connection("wms") as conn:
            warehouses = get_warehouses(conn)
    for table in config["tables"]:
        if table["load_mode"] == "incremental":
            for warehouse in warehouses:
                ingest_table(
                    w, table, config["target"], config["defaults"], run_id, warehouse
                )
        else:
            ingest_table(w, table, config["target"], config["defaults"], run_id)
    logger.info("Completed run: %s", run_id)


if __name__ == "__main__":
    main()
