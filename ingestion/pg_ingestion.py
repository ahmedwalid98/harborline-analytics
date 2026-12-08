import os
import time
from datetime import UTC, datetime
from io import BytesIO

import pandas as pd
import psycopg
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import StatementState
from dotenv import load_dotenv

load_dotenv()
import logging

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger(__name__)


def extract_warehouse():
    with (
        psycopg.connect(
            host=os.environ["POSTGRES_HOST"],
            port=os.environ["POSTGRES_PORT"],
            dbname=os.environ["POSTGRES_DB"],
            user=os.environ["POSTGRES_USER"],
            password=os.environ["POSTGRES_PASSWORD"],
            connect_timeout=10,
        ) as conn,
        conn.cursor() as cur,
    ):
        cur.execute("SELECT * FROM wms.warehouse")
        warehouses = cur.fetchall()
        if cur.description is None:
            raise ValueError("Query did not return a result set")
        columns = [col.name for col in cur.description]
        return warehouses, columns


def write_parquet(warehouses, columns):
    df = pd.DataFrame(warehouses, columns=columns)
    df["_ingested_at"] = datetime.now(UTC)

    buffer = BytesIO()

    df.to_parquet(
        buffer,
        engine="pyarrow",
        compression="snappy",
        index=False,
    )

    buffer.seek(0)

    return buffer


def upload_to_databricks(w, buffer):
    w.files.upload(
        "/Volumes/harborline_dev/bronze/staging/warehouse.parquet",
        buffer,
        overwrite=True,
    )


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


def load_bronze(w):
    query = """
  CREATE OR REPLACE TABLE
      harborline_dev.bronze.wms_warehouse
  USING DELTA
  AS
  SELECT *
  FROM read_files(
      '/Volumes/harborline_dev/bronze/staging/warehouse.parquet',
      format => 'parquet'
  )
  """

    response = execute_sql(w, query)
    return response


def validate_load(w, source_count):
    query = """
        SELECT COUNT(*)
        FROM harborline_dev.bronze.wms_warehouse
    """

    response = execute_sql(w, query)

    target_count = int(response.result.data_array[0][0])

    if source_count != target_count:
        raise ValueError(
            f"Row count mismatch: source={source_count}, target={target_count}"
        )

    print(f"Validation passed: source={source_count}, target={target_count}")


def main():
    w = WorkspaceClient()

    warehouses, columns = extract_warehouse()

    logger.info("Extracted %d records", len(warehouses))

    with write_parquet(warehouses, columns) as buffer:
        upload_to_databricks(w, buffer)

    logger.info("Parquet uploaded successfully")

    load_bronze(w)

    logger.info("Bronze table refreshed")

    validate_load(w, len(warehouses))

    logger.info("Pipeline completed successfully")


if __name__ == "__main__":
    main()
