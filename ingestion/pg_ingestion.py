import argparse
import json
import os
import time
from datetime import UTC, datetime
from io import BytesIO
from uuid import UUID, uuid4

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
import logging

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger(__name__)


def load_config():
    with open("config.yaml", "r") as file:
        config = yaml.safe_load(file)
    return config


def get_connection():
    return psycopg.connect(
        host=os.environ["POSTGRES_HOST"],
        port=os.environ["POSTGRES_PORT"],
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        connect_timeout=10,
    )


def count_source_rows(connection, schema, name):
    query = SQL("SELECT COUNT(*) FROM {schema}.{name}").format(
        schema=Identifier(schema),
        name=Identifier(name),
    )

    with connection.cursor() as cur:
        cur.execute(query)
        return cur.fetchone()[0]


def extract_batches(
    connection,
    schema,
    name,
    columns="*",
    batch_size=50_000,
):
    if batch_size <= 0:
        raise ValueError("Batch size must be positive")

    if columns == "*":
        projection = SQL("*")
    elif isinstance(columns, list) and columns:
        projection = SQL(", ").join(Identifier(col) for col in columns)
    else:
        raise ValueError("Invalid column configuration")

    query = SQL("SELECT {columns} FROM {schema}.{name}").format(
        columns=projection,
        schema=Identifier(schema),
        name=Identifier(name),
    )

    with connection.cursor(name=f"extract_{uuid4().hex}") as cur:
        cur.execute(query)

        while True:
            rows = cur.fetchmany(batch_size)

            if not rows:
                break

            if cur.description is None:
                raise ValueError("Query did not return a result set")

            column_names = [col.name for col in cur.description]

            yield rows, column_names


def write_parquet(rows, columns, run_id, ingestion_timestamp):
    df = pd.DataFrame(rows, columns=columns)
    df["_run_id"] = run_id
    df["_ingested_at"] = ingestion_timestamp

    buffer = BytesIO()

    df.to_parquet(
        buffer,
        engine="pyarrow",
        compression="snappy",
        index=False,
    )

    buffer.seek(0)

    return buffer


def upload_to_databricks(w, destination, buffer):
    w.files.upload(
        destination,
        buffer,
        overwrite=False,
    )


def validate_manifest(manifest, schema, name, run_id):
    if (
        manifest["run_id"] != run_id
        or manifest["source_schema"] != schema
        or manifest["source_table"] != name
    ):
        raise ValueError("Manifest identity mismatch")

    if manifest["source_count"] != manifest["extracted_count"]:
        raise ValueError("Manifest row count mismatch")

    if manifest["source_count"] < 0:
        raise ValueError("Invalid source count")

    if manifest["source_count"] > 0 and not manifest["files"]:
        raise ValueError("Manifest contains no staged files")


def execute_sql(w, query):
    response = w.statement_execution.execute_statement(
        warehouse_id=os.environ["DATABRICKS_WAREHOUSE_ID"],
        statement=query,
        wait_timeout="50s",
    )

    deadline = time.monotonic() + 300

    while response.status.state in (
        StatementState.PENDING,
        StatementState.RUNNING,
    ):
        if time.monotonic() >= deadline:
            raise TimeoutError("SQL execution timed out")

        time.sleep(2)

        response = w.statement_execution.get_statement(response.statement_id)

    if response.status.state != StatementState.SUCCEEDED:
        raise RuntimeError(f"SQL execution failed: {response.status}")

    return response


def load_bronze(w, source, env, schema, name):
    target = f"harborline_{env}.bronze.{schema}_{name}"

    create_query = f"""
        CREATE TABLE IF NOT EXISTS {target}
        USING DELTA
        AS
        SELECT *
        FROM read_files(
            '{source}',
            format => 'parquet'
        )
        WHERE 1 = 0
    """

    execute_sql(w, create_query)

    merge_query = f"""
        MERGE INTO {target} AS t
        USING (
            SELECT *
            FROM read_files(
                '{source}',
                format => 'parquet'
            )
        ) AS s
        ON t._run_id = s._run_id

        WHEN NOT MATCHED THEN
            INSERT *
    """

    return execute_sql(w, merge_query)


def validate_load(w, source_count, env, schema, name, run_id):
    query = f"""
        SELECT COUNT(*)
        FROM harborline_{env}.bronze.{schema}_{name}
        WHERE _run_id = '{run_id}'
    """

    response = execute_sql(w, query)

    target_count = int(response.result.data_array[0][0])

    if source_count != target_count:
        raise ValueError(
            f"Row count mismatch: source={source_count}, target={target_count}"
        )

    logger.info(
        "Validation passed: source=%d, target=%d",
        source_count,
        target_count,
    )

    return target_count


def write_manifest(w, destination, manifest):
    content = json.dumps(
        manifest,
        indent=2,
    ).encode("utf-8")

    with BytesIO(content) as buffer:
        w.files.upload(
            destination,
            buffer,
            overwrite=False,
        )


def read_manifest(w, manifest_path):
    try:
        response = w.files.download(manifest_path)

        with response.contents as file:
            return json.load(file)

    except NotFound:
        return None


def stage_table(w, table, defaults, run_id, staging_path):
    ingestion_timestamp = datetime.now(UTC)
    schema = table["schema"]
    name = table["name"]
    total_rows = 0
    w.files.create_directory(staging_path)
    extract_started_at = datetime.now(UTC)
    uploaded_files = []
    with get_connection() as conn:
        conn.isolation_level = IsolationLevel.REPEATABLE_READ
        conn.read_only = True

        source_count = count_source_rows(conn, schema, name)

        for batch_number, (rows, columns) in enumerate(
            extract_batches(
                connection=conn,
                schema=schema,
                name=name,
                columns=table.get("columns", "*"),
                batch_size=defaults["batch_size"],
            ),
            start=1,
        ):
            destination = f"{staging_path}/part_{batch_number:05d}.parquet"

            total_rows += len(rows)
            with write_parquet(
                rows=rows,
                columns=columns,
                run_id=run_id,
                ingestion_timestamp=ingestion_timestamp,
            ) as buffer:
                upload_to_databricks(w, destination, buffer)

            uploaded_files.append(destination)
            print(f"Batch: {len(rows)} rows")

    if source_count != total_rows:
        raise ValueError(
            f"Extraction mismatch for {schema}.{name}: "
            f"source={source_count}, extracted={total_rows}"
        )
    extract_ended_at = datetime.now(UTC)
    return {
        "run_id": run_id,
        "source_schema": schema,
        "source_table": name,
        "source_count": source_count,
        "extracted_count": total_rows,
        "extract_started_at": extract_started_at.isoformat(),
        "extract_ended_at": extract_ended_at.isoformat(),
        "ingested_at": ingestion_timestamp.isoformat(),
        "staging_path": staging_path,
        "files": uploaded_files,
    }


def ingest_table(w, table, env, defaults, run_id):
    schema = table["schema"]
    name = table["name"]

    run_path = f"/Volumes/harborline_{env}/bronze/staging/{schema}_{name}/{run_id}"

    manifest_path = f"{run_path}/manifest.json"

    manifest = read_manifest(w, manifest_path)

    if manifest is None:
        logger.info("Starting new extraction")

        staging_path = f"{run_path}/attempt_{uuid4().hex}"

        manifest = stage_table(
            w=w,
            table=table,
            defaults=defaults,
            run_id=run_id,
            staging_path=staging_path,
        )

        write_manifest(w, manifest_path, manifest)

    else:
        logger.info(
            "Reusing completed extraction for %s",
            run_id,
        )

    validate_manifest(manifest, schema, name, run_id)
    source = f"{manifest['staging_path']}/*.parquet"

    if manifest["source_count"] > 0:
        load_bronze(w, source, env, schema, name)

    validate_load(
        w,
        manifest["source_count"],
        env,
        schema,
        name,
        run_id,
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-id", default=None)
    args = parser.parse_args()

    run_id = UUID(args.run_id).hex if args.run_id else uuid4().hex

    logger.info("Starting run: %s", run_id)
    config = load_config()
    w = WorkspaceClient()

    for table in config["tables"]:
        ingest_table(w, table, config["target"], config["defaults"], run_id)
    logger.info("Ingestion run %s completed", run_id)


if __name__ == "__main__":
    main()
