import json
import logging
import os
import re
import time
from abc import ABC, abstractmethod
from hashlib import sha256
from io import BytesIO

import pyarrow as pa
import pyarrow.parquet as pq
from databricks.sdk.errors import NotFound
from databricks.sdk.service.sql import StatementState


class BaseIngestion(ABC):
    HASH_VERSION = "v1"

    RESERVED_COLUMNS = frozenset(
        {
            "_run_id",
            "_ingested_at",
            "_record_hash",
            "_rescued_data",
        }
    )

    def __init__(self, w, env, defaults):
        if env not in ("dev", "prod"):
            raise ValueError("Invalid environment")

        self.w = w
        self.env = env
        self.defaults = defaults

        self.warehouse_id = os.environ["DATABRICKS_WAREHOUSE_ID"]

        self.logger = logging.getLogger(self.__class__.__module__)

    # ============================================================
    # Configuration and SQL utilities
    # ============================================================

    @staticmethod
    def ident(value):
        if not isinstance(value, str) or not re.fullmatch(
            r"[A-Za-z_][A-Za-z0-9_]*", value
        ):
            raise ValueError(f"Invalid identifier: {value!r}")

        return value

    @staticmethod
    def literal(value):
        value = str(value)

        if not re.fullmatch(r"[A-Za-z0-9_./*:+-]+", value):
            raise ValueError(f"Invalid SQL literal: {value!r}")

        return "'" + value + "'"

    @staticmethod
    def quote_column(column):
        return "`" + column.replace("`", "``") + "`"

    def target_name(self, database, name):
        return f"harborline_{self.env}.bronze.{self.ident(database)}_{self.ident(name)}"

    # ============================================================
    # Manifest management
    # ============================================================

    def metadata(self, table):
        return {
            "database": table["database"],
            "load_mode": table["load_mode"],
            "hashed_columns": table.get("hashed_columns", "*"),
            "hash_version": self.HASH_VERSION,
            "columns": table.get("columns", "*"),
        }

    def read_manifest(self, manifest_path):
        try:
            response = self.w.files.download(manifest_path)

            with response.contents as file:
                return json.load(file)

        except NotFound:
            return None

    def write_manifest(self, manifest_path, manifest):
        payload = json.dumps(
            manifest,
            indent=2,
            ensure_ascii=False,
        ).encode("utf-8")

        with BytesIO(payload) as buffer:
            self.w.files.upload(
                manifest_path,
                buffer,
                overwrite=False,
            )

        self.logger.info(
            "Manifest written: %s",
            manifest_path,
        )

    def validate_manifest(
        self,
        manifest,
        expected,
        run_path,
        optional_fields=None,
    ):
        optional_fields = optional_fields or set()

        # Validate source identity and configuration.
        for key, value in expected.items():
            if key not in manifest:
                if key in optional_fields:
                    continue

                raise ValueError(f"Missing manifest field: {key}")

            if manifest[key] != value:
                raise ValueError(f"Manifest mismatch: {key}")

        # Validate extraction counts.
        count = manifest["source_count"]
        extracted = manifest["extracted_count"]
        files = manifest["files"]

        if (
            type(count) is not int
            or type(extracted) is not int
            or count < 0
            or count != extracted
            or not isinstance(files, list)
            or not all(isinstance(file, str) for file in files)
            or bool(count) != bool(files)
        ):
            raise ValueError("Invalid manifest counts/files")

        # Validate staging directory.
        staging_path = manifest["staging_path"]

        if not re.fullmatch(
            re.escape(run_path) + r"/attempt_[a-f0-9]{32}",
            staging_path,
        ):
            raise ValueError("Invalid staging path")

        # Validate staged file inventory.
        if len(files) != len(set(files)):
            raise ValueError("Duplicate manifest files")

        for file in files:
            if not re.fullmatch(
                re.escape(staging_path) + r"/part_\d+\.parquet",
                file,
            ):
                raise ValueError(f"Invalid manifest file: {file}")

    # ============================================================
    # Source column resolution
    # ============================================================

    def resolve_source_columns(
        self,
        table,
        source_schema,
    ):
        configured_columns = table.get("columns", "*")

        if configured_columns == "*":
            selected_columns = list(source_schema)

        elif isinstance(configured_columns, list) and all(
            isinstance(column, str) for column in configured_columns
        ):
            selected_columns = list(configured_columns)

        else:
            raise ValueError("Invalid column configuration")

        if not selected_columns:
            raise ValueError("No source columns selected")

        if len(selected_columns) != len(set(selected_columns)):
            raise ValueError("Duplicate selected columns")

        missing = set(selected_columns) - set(source_schema)

        if missing:
            raise ValueError(f"Missing source columns: {sorted(missing)}")

        if set(selected_columns) & self.RESERVED_COLUMNS:
            raise ValueError("Reserved source columns")

        return selected_columns

    # ============================================================
    # Type mapping and Parquet serialization
    # ============================================================

    @staticmethod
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
            "timestamp without time zone": (pa.timestamp("us")),
            "timestamp with time zone": (pa.timestamp("us", tz="UTC")),
            "bytea": pa.binary(),
            "numeric": pa.decimal128,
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
                    "Unsupported decimal definition: "
                    f"precision={precision}, "
                    f"scale={scale}"
                )

            return pa.decimal128(precision, scale)

        if data_type not in type_mapping:
            raise ValueError(f"Unsupported data type: {data_type}")

        return type_mapping[data_type]

    def write_parquet(
        self,
        rows,
        columns,
        run_id,
        ingestion_timestamp,
        load_mode,
        source_schema,
        hashed_columns="*",
    ):
        if load_mode not in ("full", "incremental"):
            raise ValueError("Invalid load mode")

        if not columns:
            raise ValueError("Missing source columns")

        if len(columns) != len(set(columns)):
            raise ValueError("Duplicate source columns")

        if set(columns) & self.RESERVED_COLUMNS:
            raise ValueError("Reserved source columns")

        if any(len(row) != len(columns) for row in rows):
            raise ValueError("Invalid row width")

        arrays = []
        fields = []

        # Preserve declared source data types.
        for index, column in enumerate(columns):
            definition = source_schema[column]

            arrow_type = self.get_arrow_type(definition)

            values = [row[index] for row in rows]

            if not definition["nullable"] and any(value is None for value in values):
                raise ValueError(f"Unexpected NULL in column: {column}")

            arrays.append(
                pa.array(
                    values,
                    type=arrow_type,
                )
            )

            fields.append(
                pa.field(
                    column,
                    arrow_type,
                    nullable=definition["nullable"],
                )
            )

        # Preserve existing v1 record hashing.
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

            arrays.append(
                pa.array(
                    hashes,
                    type=pa.string(),
                )
            )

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

        timestamp_type = pa.timestamp(
            "us",
            tz="UTC",
        )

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

    def upload_to_databricks(
        self,
        destination,
        buffer,
    ):
        self.w.files.upload(
            destination,
            buffer,
            overwrite=False,
        )

    def read_files(self, source):
        return f"read_files({self.literal(source)}, format => 'parquet')"

    def get_staged_columns(self, source):
        response = self.execute_sql(
            f"""
            SELECT *
            FROM {self.read_files(source)}
            LIMIT 0
            """
        )

        columns = response.manifest.schema.columns

        if not columns:
            raise ValueError("No staged columns found")

        return [column.name for column in columns]

    # ============================================================
    # Databricks SQL execution
    # ============================================================

    def execute_sql(self, query):
        response = self.w.statement_execution.execute_statement(
            warehouse_id=self.warehouse_id,
            statement=query,
            wait_timeout="10s",
        )

        deadline = time.monotonic() + 300

        while response.status.state in (
            StatementState.PENDING,
            StatementState.RUNNING,
        ):
            if time.monotonic() >= deadline:
                self.w.statement_execution.cancel_execution(response.statement_id)

                raise TimeoutError(
                    "SQL cancellation requested; "
                    "verify terminal state before retry: "
                    f"{response.statement_id}"
                )

            time.sleep(2)

            response = self.w.statement_execution.get_statement(response.statement_id)

        if response.status.state != StatementState.SUCCEEDED:
            raise RuntimeError(f"SQL execution failed: {response.status}")

        return response

    def scalar(self, query):
        response = self.execute_sql(query)

        return int(response.result.data_array[0][0])

    # ============================================================
    # Bronze loading and native Delta schema evolution
    # ============================================================

    def load_bronze(
        self,
        source,
        load_mode,
        database,
        name,
        selected_columns,
    ):
        target = self.target_name(
            database,
            name,
        )

        staged = self.read_files(source)

        if load_mode not in ("full", "incremental"):
            raise ValueError("Unsupported load mode")

        if not selected_columns:
            raise ValueError("Missing approved columns")

        if len(selected_columns) != len(set(selected_columns)):
            raise ValueError("Duplicate approved columns")

        if set(selected_columns) & self.RESERVED_COLUMNS:
            raise ValueError("Reserved source columns")

        required_metadata = {
            "_run_id",
            "_ingested_at",
        }

        if load_mode == "incremental":
            required_metadata.add("_record_hash")

        expected_columns = set(selected_columns) | required_metadata

        staged_columns = self.get_staged_columns(source)

        # Reject rescued data.
        if "_rescued_data" in staged_columns:
            rescued_count = self.scalar(
                f"""
                SELECT COUNT(*)
                FROM {staged}
                WHERE _rescued_data IS NOT NULL
                """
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

        quoted_columns = [self.quote_column(column) for column in staged_columns]

        projection = ", ".join(quoted_columns)

        # Create new Delta tables with type widening.
        self.execute_sql(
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
            """
        )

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

        response = self.execute_sql(
            f"""
            MERGE WITH SCHEMA EVOLUTION
            INTO {target} AS t
            USING ({source_query}) AS s
            ON {condition}
            WHEN NOT MATCHED THEN
                INSERT ({projection})
                VALUES ({insert_values})
            """
        )

        self.logger.info(
            "Bronze merge completed for %s",
            target,
        )

        return response

    # ============================================================
    # Load validation
    # ============================================================

    def validate_load(
        self,
        source_count,
        database,
        name,
        run_id,
        load_mode="full",
        source=None,
    ):
        target = self.target_name(
            database,
            name,
        )

        if load_mode == "full":
            actual = self.scalar(
                f"""
                SELECT COUNT(*)
                FROM {target}
                WHERE _run_id = {self.literal(run_id)}
                """
            )

            if actual != source_count:
                raise ValueError(f"Row count mismatch: {actual} != {source_count}")

            self.logger.info(
                "Full-load validation passed: %s (%s rows)",
                target,
                actual,
            )

        elif load_mode == "incremental":
            if source_count == 0:
                self.logger.info(
                    "Empty incremental extraction: %s",
                    target,
                )
                return

            if not source:
                raise ValueError("Incremental validation requires a staging source")

            staged = self.read_files(source)

            staged_count = self.scalar(
                f"""
                SELECT COUNT(*)
                FROM {staged}
                """
            )

            if staged_count != source_count:
                raise ValueError(
                    f"Staged row count mismatch: {staged_count} != {source_count}"
                )

            missing = self.scalar(
                f"""
                SELECT COUNT(*)
                FROM (
                    SELECT DISTINCT _record_hash
                    FROM {staged}
                ) AS s
                LEFT ANTI JOIN {target} AS t
                    ON s._record_hash = t._record_hash
                """
            )

            if missing:
                raise ValueError(
                    f"{missing} extracted record hashes are missing from Bronze"
                )

            self.logger.info(
                "Incremental validation passed: %s (%s extracted rows)",
                target,
                source_count,
            )

        else:
            raise ValueError(f"Invalid load mode: {load_mode}")

    # ============================================================
    # Ingestion run tracking
    # ============================================================
    def ensure_ingestion_runs_table(self):
        target = f"harborline_{self.env}.bronze.ingestion_runs"

        self.execute_sql(
            f"""
            CREATE TABLE IF NOT EXISTS {target} (
                run_id STRING NOT NULL,
                source_database STRING NOT NULL,
                source_table STRING NOT NULL,
                scope_id STRING NOT NULL,
                load_mode STRING NOT NULL,
                source_count BIGINT NOT NULL,
                extracted_count BIGINT NOT NULL,
                ingested_at TIMESTAMP NOT NULL,
                completed_at TIMESTAMP NOT NULL,
                manifest_path STRING NOT NULL,
                status STRING NOT NULL
            )
            USING DELTA
            COMMENT 'Validated ingestion run completion records'
            """
        )

        return target

    def publish_successful_run(
        self,
        database,
        name,
        scope,
        run_id,
        manifest,
        manifest_path,
    ):
        target = self.ensure_ingestion_runs_table()

        self.execute_sql(
            f"""
            MERGE INTO {target} AS t
            USING (
                SELECT
                    {self.literal(run_id)} AS run_id,
                    {self.literal(database)} AS source_database,
                    {self.literal(name)} AS source_table,
                    {self.literal(scope)} AS scope_id,
                    {self.literal(manifest["load_mode"])} AS load_mode,
                    {manifest["source_count"]} AS source_count,
                    {manifest["extracted_count"]} AS extracted_count,
                    CAST(
                        {self.literal(manifest["ingested_at"])}
                        AS TIMESTAMP
                    ) AS ingested_at,
                    CURRENT_TIMESTAMP() AS completed_at,
                    {self.literal(manifest_path)} AS manifest_path,
                    'SUCCESS' AS status
            ) AS s
            ON t.source_database = s.source_database
            AND t.source_table = s.source_table
            AND t.scope_id = s.scope_id
            AND t.run_id = s.run_id
            WHEN NOT MATCHED THEN
                INSERT *
            """
        )

        self.logger.info(
            "Ingestion success published: %s.%s scope=%s run_id=%s",
            database,
            name,
            scope,
            run_id,
        )

    # ============================================================
    # Source-specific interface
    # ============================================================

    @abstractmethod
    def get_source_schema(self, table, **kwargs):
        """Discover and normalize the source schema."""
        raise NotImplementedError

    @abstractmethod
    def extract_batches(self, table, selected_columns, **kwargs):
        """Yield batches as (rows, columns)."""
        raise NotImplementedError

    @abstractmethod
    def stage_table(self, table, run_id, staging_path, **kwargs):
        """Extract, serialize and stage source records.

        Return a completed extraction manifest.
        """
        raise NotImplementedError

    @abstractmethod
    def ingest_table(self, table, run_id, **kwargs):
        """Execute the source-specific ingestion workflow."""
        raise NotImplementedError
