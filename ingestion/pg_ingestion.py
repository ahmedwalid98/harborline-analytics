import os
from copy import deepcopy
from datetime import UTC, datetime, timedelta
from uuid import uuid4
from zoneinfo import ZoneInfo

import psycopg
from base_ingestion import BaseIngestion
from psycopg import IsolationLevel
from psycopg.sql import SQL, Identifier


class PostgresIngestion(BaseIngestion):
    EPOCH = datetime(1970, 1, 1, tzinfo=UTC)

    # ============================================================
    # PostgreSQL connectivity
    # ============================================================

    def get_connection(self, dbname):
        return psycopg.connect(
            host=os.environ["POSTGRES_HOST"],
            port=os.environ["POSTGRES_PORT"],
            dbname=dbname,
            user=os.environ["POSTGRES_USER"],
            password=os.environ["POSTGRES_PASSWORD"],
            connect_timeout=10,
        )

    # ============================================================
    # Warehouse discovery
    # ============================================================

    def get_warehouses(self, connection):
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

    def control_name(self):
        return f"harborline_{self.env}.bronze.ingestion_watermarks"

    def get_watermark(
        self,
        database,
        name,
        watermark_column,
        scope_id,
    ):
        response = self.execute_sql(
            f"""
            SELECT unix_micros(last_watermark_utc)
            FROM {self.control_name()}
            WHERE source_schema = {self.literal(database)}
            AND source_table = {self.literal(name)}
            AND watermark_column = {self.literal(watermark_column)}
            AND scope_id = {self.literal(scope_id)}
            """
        )

        rows = response.result.data_array if response.result else None

        if not rows:
            return None

        if len(rows) != 1 or rows[0][0] is None:
            raise ValueError("Duplicate or unmigrated watermark")

        return self.EPOCH + timedelta(microseconds=int(rows[0][0]))

    def calculate_window(
        self,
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
            "window_start": (min(local_start, local_end) - padding),
            "window_end": (max(local_start, local_end) + padding),
        }

    def update_watermark(
        self,
        database,
        name,
        watermark_column,
        checkpoint_utc,
        run_id,
        scope_id,
    ):
        if checkpoint_utc.utcoffset() is None:
            raise ValueError("Timezone-aware checkpoint required")

        delta = checkpoint_utc.astimezone(UTC) - self.EPOCH

        micros = (delta.days * 86400 + delta.seconds) * 1000000 + delta.microseconds

        self.execute_sql(
            f"""
            MERGE INTO {self.control_name()} AS t

            USING (
                SELECT
                    {self.literal(database)} AS source_schema,
                    {self.literal(name)} AS source_table,
                    {self.literal(scope_id)} AS scope_id,
                    {self.literal(watermark_column)} AS watermark_column,
                    timestamp_micros({micros}) AS last_watermark_utc,
                    {self.literal(run_id)} AS last_run_id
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
            """
        )

    # ============================================================
    # Source schema discovery
    # ============================================================

    def get_source_schema(
        self,
        table,
        connection,
    ):
        schema = table["schema"]
        name = table["name"]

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

    def resolve_source_columns(
        self,
        table,
        source_schema,
    ):
        # Preserve the WMS sensitive-column policy.
        if (
            table["database"] == "wms"
            and table["name"] == "order_header"
            and table.get("columns", "*") == "*"
        ):
            raise ValueError("order_header requires an explicit column allowlist")

        return super().resolve_source_columns(
            table,
            source_schema,
        )

    def build_output_schema(
        self,
        first_schema,
        second_schema,
        column,
        join_type,
    ):
        if join_type not in {"left", "right", "inner"}:
            raise ValueError(f"Unsupported join type: {join_type}")

        duplicate_columns = first_schema.keys() & column.values()

        if duplicate_columns:
            raise ValueError(f"Duplicate column names: {duplicate_columns}")

        missing_columns = column.keys() - second_schema.keys()

        if missing_columns:
            raise ValueError(f"Missing required columns: {missing_columns}")

        if len(column.values()) != len(set(column.values())):
            raise ValueError("Duplicate alias column names found")

        # Avoid modifying the original schemas.
        first_schema = deepcopy(first_schema)
        second_schema = deepcopy(second_schema)

        # Adjust nullability for outer joins.
        if join_type == "left":
            for definition in second_schema.values():
                definition["nullable"] = True

        elif join_type == "right":
            for definition in first_schema.values():
                definition["nullable"] = True

        output_schema = first_schema

        output_schema |= {alias: second_schema[col] for col, alias in column.items()}

        return output_schema

    # ============================================================
    # PostgreSQL query construction
    # ============================================================

    def build_filter(
        self,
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

        condition = SQL(" WHERE s.{} >= %s AND s.{} < %s").format(column, column)

        if "warehouse_column" in table:
            condition += SQL(" AND s.{} = %s").format(
                Identifier(table["warehouse_column"])
            )

        elif "warehouse_join" in table:
            join = table["warehouse_join"]

            condition += SQL(
                """
                AND EXISTS (
                    SELECT 1
                    FROM {}.{} AS p
                    WHERE p.{} = s.{}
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

    def build_relation(self, table):
        relation = table.get("relation")

        if not relation:
            return SQL("")

        join_types = {
            "left": SQL("LEFT JOIN"),
            "right": SQL("RIGHT JOIN"),
            "inner": SQL("INNER JOIN"),
        }

        join_type = relation["join_type"]

        if join_type not in join_types:
            raise ValueError(f"Unsupported join type: {join_type}")

        return SQL(
            """
            {} {}.{} AS t
            ON s.{} = t.{}
            """
        ).format(
            join_types[join_type],
            Identifier(relation["schema"]),
            Identifier(relation["related_table"]),
            Identifier(relation["source_key"]),
            Identifier(relation["related_key"]),
        )

    def build_projection(
        self,
        source_columns,
        related_columns=None,
    ):
        projection = SQL(", ").join(
            SQL("s.{}").format(Identifier(column)) for column in source_columns
        )

        if related_columns:
            projection += SQL(", ")

            projection += SQL(", ").join(
                SQL("t.{} AS {}").format(
                    Identifier(column),
                    Identifier(alias),
                )
                for column, alias in related_columns.items()
            )

        return projection

    # ============================================================
    # PostgreSQL extraction
    # ============================================================

    def count_source_rows(
        self,
        connection,
        table,
        window_start=None,
        window_end=None,
        warehouse_id=None,
    ):
        condition, params = self.build_filter(
            table,
            window_start,
            window_end,
            warehouse_id,
        )

        relation = self.build_relation(table)

        base_query = SQL("SELECT COUNT(*) FROM {}.{} AS s").format(
            Identifier(table["schema"]),
            Identifier(table["name"]),
        )

        with connection.cursor() as cur:
            # Count the complete extraction projection.
            cur.execute(
                base_query + relation + condition,
                params,
            )

            source_count = cur.fetchone()[0]

            # A LEFT JOIN must preserve the source grain.
            if table.get("relation") and table["relation"]["join_type"] == "left":
                cur.execute(
                    base_query + condition,
                    params,
                )

                original_count = cur.fetchone()[0]

                if original_count != source_count:
                    raise ValueError(
                        f"Join cardinality mismatch for "
                        f"{table['schema']}.{table['name']}: "
                        f"original={original_count}, "
                        f"joined={source_count}"
                    )

        return source_count

    def extract_batches(
        self,
        table,
        selected_columns,
        connection,
        batch_size=50000,
        window_start=None,
        window_end=None,
        warehouse_id=None,
    ):
        if batch_size <= 0:
            raise ValueError("Invalid batch size")

        if not selected_columns:
            raise ValueError("Missing selected columns")

        related_columns = (table.get("relation") or {}).get("columns")

        projection = self.build_projection(
            selected_columns,
            related_columns,
        )

        condition, params = self.build_filter(
            table,
            window_start,
            window_end,
            warehouse_id,
        )

        relation = self.build_relation(table)

        query = (
            SQL("SELECT {} FROM {}.{} AS s").format(
                projection,
                Identifier(table["schema"]),
                Identifier(table["name"]),
            )
            + relation
            + condition
        )

        with connection.cursor(name=f"extract_{uuid4().hex}") as cur:
            cur.execute(query, params)

            columns = [column.name for column in cur.description]

            while rows := cur.fetchmany(batch_size):
                yield rows, columns

    # ============================================================
    # PostgreSQL manifest extensions
    # ============================================================

    def metadata(self, table, warehouse=None):
        relation = deepcopy(table.get("relation"))

        # Preserve relation projection order in the manifest.
        if relation:
            relation["columns"] = [
                [column, alias] for column, alias in relation["columns"].items()
            ]

        return {
            **super().metadata(table),
            "warehouse_id": (warehouse["warehouse_id"] if warehouse else None),
            "timezone": (warehouse["timezone"] if warehouse else None),
            "watermark_column": table.get("watermark_column", ""),
            "warehouse_column": table.get("warehouse_column"),
            "warehouse_join": table.get("warehouse_join"),
            "relation": relation,
        }

    def validate_manifest(
        self,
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
            **self.metadata(table, warehouse),
        }

        # Support manifests created before the database
        # and relation configuration was introduced.
        legacy_wms = (
            table["database"] == "wms"
            and table["schema"] == "wms"
            and not table.get("relation")
            and "database" not in manifest
            and "relation" not in manifest
        )

        legacy_full = (
            legacy_wms
            and table["load_mode"] == "full"
            and "warehouse_id" not in manifest
        )

        optional_fields = set()

        if legacy_wms:
            optional_fields.update(
                {
                    "database",
                    "relation",
                }
            )

        if legacy_full:
            required_fields = {
                "run_id",
                "source_schema",
                "source_table",
                "load_mode",
            }

            optional_fields.update(set(expected) - required_fields)

        # Delegate shared validation to the base class.
        super().validate_manifest(
            manifest=manifest,
            expected=expected,
            run_path=run_path,
            optional_fields=optional_fields,
        )

        # Validate PostgreSQL incremental metadata.
        if table["load_mode"] == "incremental":
            checkpoint = datetime.fromisoformat(manifest["checkpoint_utc"])

            start = datetime.fromisoformat(manifest["window_start"])

            end = datetime.fromisoformat(manifest["window_end"])

            if checkpoint.utcoffset() is None:
                raise ValueError("Timezone-aware checkpoint required")

            if start.utcoffset() is not None or end.utcoffset() is not None:
                raise ValueError("Local extraction windows must be timezone-naive")

            if start >= end:
                raise ValueError("Invalid manifest extraction window")

    # ============================================================
    # Extraction and staging orchestration
    # ============================================================

    def stage_table(
        self,
        table,
        run_id,
        staging_path,
        window_start=None,
        window_end=None,
        warehouse=None,
        checkpoint_utc=None,
    ):
        started = datetime.now(UTC)

        warehouse_id = warehouse["warehouse_id"] if warehouse else None

        total = 0
        files = []

        with self.get_connection(table["database"]) as conn:
            conn.isolation_level = IsolationLevel.REPEATABLE_READ

            conn.read_only = True

            # Schema discovery, counting and extraction
            # share the same consistent source transaction.
            source_schema = self.get_source_schema(
                table=table,
                connection=conn,
            )

            selected_columns = self.resolve_source_columns(
                table,
                source_schema,
            )

            output_schema = {
                column: source_schema[column] for column in selected_columns
            }

            relation = table.get("relation")

            if relation:
                related_table = {
                    "schema": relation["schema"],
                    "name": relation["related_table"],
                }

                relation_schema = self.get_source_schema(
                    table=related_table,
                    connection=conn,
                )

                output_schema = self.build_output_schema(
                    output_schema,
                    relation_schema,
                    relation["columns"],
                    relation["join_type"],
                )

            if set(output_schema) & self.RESERVED_COLUMNS:
                raise ValueError("Reserved output columns")

            # Fail early for unsupported source types.
            for definition in output_schema.values():
                self.get_arrow_type(definition)

            count = self.count_source_rows(
                connection=conn,
                table=table,
                window_start=window_start,
                window_end=window_end,
                warehouse_id=warehouse_id,
            )

            self.w.files.create_directory(staging_path)

            batches = self.extract_batches(
                connection=conn,
                table=table,
                selected_columns=selected_columns,
                batch_size=self.defaults["batch_size"],
                window_start=window_start,
                window_end=window_end,
                warehouse_id=warehouse_id,
            )

            for index, (rows, columns) in enumerate(
                batches,
                1,
            ):
                if columns != list(output_schema):
                    raise ValueError(
                        f"Output schema mismatch: "
                        f"expected={list(output_schema)}, "
                        f"actual={columns}"
                    )

                destination = f"{staging_path}/part_{index:05d}.parquet"

                with self.write_parquet(
                    rows=rows,
                    columns=columns,
                    run_id=run_id,
                    ingestion_timestamp=started,
                    load_mode=table["load_mode"],
                    source_schema=output_schema,
                    hashed_columns=table.get("hashed_columns", "*"),
                ) as buffer:
                    self.upload_to_databricks(
                        destination,
                        buffer,
                    )

                total += len(rows)
                files.append(destination)

                self.logger.info(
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
            "selected_columns": list(output_schema),
            "source_schema_definition": output_schema,
            **self.metadata(table, warehouse),
            "window_start": (window_start.isoformat() if window_start else None),
            "window_end": (window_end.isoformat() if window_end else None),
            "checkpoint_utc": (checkpoint_utc.isoformat() if checkpoint_utc else None),
        }

    # ============================================================
    # Table ingestion orchestration
    # ============================================================

    def ingest_table(
        self,
        table,
        run_id,
        warehouse=None,
    ):
        database = self.ident(table["database"])
        name = self.ident(table["name"])
        mode = table["load_mode"]

        # Prevent unsafe run IDs from entering staging paths.
        if (
            not isinstance(run_id, str)
            or not run_id
            or not all(char in "0123456789abcdefABCDEF-" for char in run_id)
        ):
            raise ValueError("Invalid run ID")

        target = self.target_name(
            database,
            name,
        )

        if mode not in ("full", "incremental"):
            raise ValueError("Invalid load mode")

        if (mode == "incremental") != (warehouse is not None):
            raise ValueError("Invalid warehouse scope")

        scope = str(warehouse["warehouse_id"]) if warehouse else "global"

        run_path = (
            f"/Volumes/harborline_{self.env}/bronze/staging/{database}_{name}/{run_id}"
        )

        if warehouse:
            run_path += f"/warehouse_{scope}"

        manifest_path = f"{run_path}/manifest.json"

        configured_columns = table.get("columns", "*")

        # Enforce the allowlist even when reusing a manifest.
        if database == "wms" and name == "order_header" and configured_columns == "*":
            raise ValueError("order_header requires an explicit column allowlist")

        manifest = self.read_manifest(manifest_path)

        # --------------------------------------------------------
        # Extract if no completed manifest exists.
        # --------------------------------------------------------

        if manifest is None:
            start = None
            end = None
            checkpoint = None

            if warehouse:
                last = self.get_watermark(
                    database=database,
                    name=name,
                    watermark_column=table["watermark_column"],
                    scope_id=scope,
                )

                initial = datetime.fromisoformat(table["initial_watermark_utc"])

                window = self.calculate_window(
                    last_watermark=last,
                    initial_watermark=initial,
                    window_end=datetime.now(UTC),
                    timezone=warehouse["timezone"],
                    overlap_minutes=table.get("overlap_minutes", 30),
                )

                start = window["window_start"]
                end = window["window_end"]
                checkpoint = window["end_utc"]

            elif self.w.tables.exists(target).table_exists:
                existing_count = self.scalar(
                    f"""
                    SELECT COUNT(*)
                    FROM {target}
                    WHERE _run_id = {self.literal(run_id)}
                    """
                )

                if existing_count:
                    raise ValueError(
                        "Landed full run has no manifest; recover original staging"
                    )

            staging_path = f"{run_path}/attempt_{uuid4().hex}"

            manifest = self.stage_table(
                table=table,
                run_id=run_id,
                staging_path=staging_path,
                window_start=start,
                window_end=end,
                warehouse=warehouse,
                checkpoint_utc=checkpoint,
            )

            self.write_manifest(
                manifest_path,
                manifest,
            )

        else:
            self.logger.info(
                "Reusing manifest: %s",
                manifest_path,
            )

        # --------------------------------------------------------
        # Validate the completed extraction.
        # --------------------------------------------------------

        self.validate_manifest(
            manifest=manifest,
            table=table,
            run_id=run_id,
            warehouse=warehouse,
            run_path=run_path,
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

        if set(selected_columns) & self.RESERVED_COLUMNS:
            raise ValueError("Reserved manifest columns")

        relation = table.get("relation") or {}

        related_columns = list(relation.get("columns", {}).values())

        # Validate the approved output projection.
        if configured_columns != "*":
            if (
                not isinstance(configured_columns, list)
                or not configured_columns
                or not all(isinstance(column, str) for column in configured_columns)
            ):
                raise ValueError("Invalid column configuration")

            expected_columns = [
                *configured_columns,
                *related_columns,
            ]

            if selected_columns != expected_columns:
                raise ValueError(
                    "Manifest columns differ from approved "
                    f"configuration: expected={expected_columns}, "
                    f"actual={selected_columns}"
                )

        elif related_columns and (
            len(selected_columns) <= len(related_columns)
            or selected_columns[-len(related_columns) :] != related_columns
        ):
            raise ValueError(
                "Manifest related columns differ from approved configuration"
            )

        source_count = manifest["source_count"]

        # --------------------------------------------------------
        # Load and validate non-empty extractions.
        # --------------------------------------------------------

        if source_count > 0:
            source = manifest["staging_path"] + "/*.parquet"

            staged_count = self.scalar(
                f"""
                SELECT COUNT(*)
                FROM {self.read_files(source)}
                """
            )

            if staged_count != source_count:
                raise ValueError("Staged count mismatch before merge")

            self.load_bronze(
                source=source,
                load_mode=mode,
                database=database,
                name=name,
                selected_columns=selected_columns,
            )

            self.validate_load(
                source_count=source_count,
                database=database,
                name=name,
                run_id=run_id,
                load_mode=mode,
                source=source,
            )

        # Validate empty full snapshots when a target exists.
        elif mode == "full" and self.w.tables.exists(target).table_exists:
            self.validate_load(
                source_count=0,
                database=database,
                name=name,
                run_id=run_id,
            )

        # --------------------------------------------------------
        # Advance the watermark only after successful validation.
        # --------------------------------------------------------

        if warehouse:
            checkpoint = datetime.fromisoformat(manifest["checkpoint_utc"])

            self.update_watermark(
                database=database,
                name=name,
                watermark_column=table["watermark_column"],
                checkpoint_utc=checkpoint,
                run_id=run_id,
                scope_id=scope,
            )

        self.publish_successful_run(
            database=database,
            name=name,
            scope=scope,
            run_id=run_id,
            manifest=manifest,
            manifest_path=manifest_path,
        )

        self.logger.info(
            "Completed %s scope %s: %s extracted",
            target,
            scope,
            source_count,
        )
