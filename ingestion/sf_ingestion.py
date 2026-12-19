from datetime import UTC, datetime
from typing import ClassVar
from uuid import uuid4

import requests
from base_ingestion import BaseIngestion


class SalesForceIngestion(BaseIngestion):
    TYPE_MAPPING: ClassVar[dict[str, str]] = {
        "id": "text",
        "string": "text",
        "reference": "text",
        "picklist": "text",
        "phone": "text",
        "url": "text",
        "textarea": "text",
        "boolean": "boolean",
        "int": "integer",
        "double": "double precision",
        "currency": "numeric",
        "date": "date",
        "datetime": "timestamp with time zone",
    }

    def __init__(
        self, w, env, defaults, token_url, client_id, client_secret, api_version
    ):
        self.token_url = token_url
        self.client_id = client_id
        self.client_secret = client_secret
        self.session = requests.session()
        self.access_token = None
        self.instance_url = None
        self.api_version = api_version
        super().__init__(w, env, defaults)

    def authenticate(self):
        body = {
            "grant_type": "client_credentials",
            "client_id": self.client_id,
            "client_secret": self.client_secret,
        }

        response = self.session.post(
            self.token_url,
            data=body,
            timeout=30,
        )
        response.raise_for_status()
        self.access_token = response.json()["access_token"]
        self.instance_url = response.json()["instance_url"]
        self.session.headers.update({"Authorization": f"Bearer {self.access_token}"})

    def get_source_schema(self, table):
        url = f"{self.instance_url}/services/data/{self.api_version}/sobjects/{table}/describe/"
        response = self.session.get(url, timeout=30)
        response.raise_for_status()

        output = {}
        for field in response.json()["fields"]:
            output[field["name"]] = {
                "data_type": self.TYPE_MAPPING[field["type"]],
                "nullable": field["nillable"],
                "precision": field["precision"],
                "scale": field["scale"],
            }

        return output

    def build_query(self, table, selected_columns):
        if not isinstance(selected_columns, list) or not selected_columns:
            raise ValueError("Invalid selected columns")
        columns = ", ".join(self.ident(col) for col in selected_columns)
        query = f"SELECT {columns} FROM {self.ident(table)}"

        return query

    def execute_query(self, table, selected_columns):
        query = self.build_query(table=table, selected_columns=selected_columns)
        url = f"{self.instance_url}/services/data/{self.api_version}/query/"
        response = self.session.get(url, params={"q": query}, timeout=30)
        response.raise_for_status()
        result = response.json()
        return result

    def extract_batches(self, table, selected_columns, initial_response):
        result = initial_response
        extracted_count = 0
        while True:
            rows = [
                tuple(row[col] for col in selected_columns) for row in result["records"]
            ]

            extracted_count += len(rows)

            if rows:
                yield rows, selected_columns

            if result["done"]:
                break

            next_page = result["nextRecordsUrl"]

            if not next_page.startswith("/services/data/"):
                raise ValueError("Invalid pagination path")

            next_page = f"{self.instance_url}{next_page}"
            next_res = self.session.get(next_page, timeout=30)
            next_res.raise_for_status()
            result = next_res.json()

    def stage_table(self, table, run_id, staging_path, **kwargs):
        if table["load_mode"] != "full":
            raise ValueError("Salesforce supports only full loads")

        started = datetime.now(UTC)

        source_schema = self.get_source_schema(table["name"])
        selected_columns = self.resolve_source_columns(table, source_schema)
        initial_response = self.execute_query(table["name"], selected_columns)
        source_count = initial_response["totalSize"]

        self.w.files.create_directory(staging_path)

        batches = self.extract_batches(table, selected_columns, initial_response)
        total = 0
        files = []
        for index, (rows, columns) in enumerate(
            batches,
            1,
        ):
            destination = f"{staging_path}/part_{index:05d}.parquet"
            with self.write_parquet(
                rows, columns, run_id, started, table["load_mode"], source_schema
            ) as buffer:
                self.upload_to_databricks(destination=destination, buffer=buffer)
                total += len(rows)
                files.append(destination)

        if total != source_count:
            raise ValueError(
                f"Count mismatch: expected {source_count}, extracted {total}"
            )

        return {
            "run_id": run_id,
            "source_table": table["name"],
            "source_count": source_count,
            "extracted_count": total,
            "extract_started_at": started.isoformat(),
            "extract_ended_at": datetime.now(UTC).isoformat(),
            "ingested_at": started.isoformat(),
            "staging_path": staging_path,
            "files": files,
            "selected_columns": selected_columns,
            "source_schema_definition": source_schema,
            **self.metadata(table),
        }

    def ingest_table(self, table, run_id, **kwargs):
        database = self.ident(table["database"])
        name = self.ident(table["name"])
        mode = table["load_mode"]

        if mode != "full":
            raise ValueError("Salesforce supports only full loads")

        if (
            not isinstance(run_id, str)
            or not run_id
            or not all(char in "0123456789abcdefABCDEF-" for char in run_id)
        ):
            raise ValueError("Invalid run ID")

        target = self.target_name(database, name)

        run_path = (
            f"/Volumes/harborline_{self.env}/bronze/staging/{database}_{name}/{run_id}"
        )

        manifest_path = f"{run_path}/manifest.json"

        expected = {
            "run_id": run_id,
            "source_table": name,
            **self.metadata(table),
        }

        # Check whether the Bronze target exists.
        target_exists = (
            self.scalar(
                f"""
          SELECT COUNT(*)
          FROM harborline_{self.env}.information_schema.tables
          WHERE table_schema = 'bronze'
            AND LOWER(table_name) = LOWER(
                {self.literal(f"{database}_{name}")}
            )
          """
            )
            > 0
        )

        # Read the existing manifest.
        manifest = self.read_manifest(manifest_path)
        new_manifest = manifest is None

        if new_manifest:
            # Protect against committed runs with missing manifests.
            if target_exists:
                landed_count = self.scalar(
                    f"""
                  SELECT COUNT(*)
                  FROM {target}
                  WHERE _run_id = {self.literal(run_id)}
                  """
                )

                if landed_count > 0:
                    raise ValueError(
                        f"Run {run_id} already exists in {target}, "
                        "but its manifest is missing. "
                        "Manual recovery required."
                    )

            staging_path = f"{run_path}/attempt_{uuid4().hex}"

            manifest = self.stage_table(
                table=table,
                run_id=run_id,
                staging_path=staging_path,
            )

        else:
            self.logger.info(
                "Reusing manifest: %s",
                manifest_path,
            )

        # Validate both new and existing manifests.
        self.validate_manifest(
            manifest=manifest,
            expected=expected,
            run_path=run_path,
        )

        # Validate the selected columns against the configuration.
        selected_columns = manifest["selected_columns"]

        expected_columns = self.resolve_source_columns(
            table,
            manifest["source_schema_definition"],
        )

        if selected_columns != expected_columns:
            raise ValueError("Manifest column mismatch")

        # Retrieve extraction metadata.
        source_count = manifest["source_count"]
        staging_path = manifest["staging_path"]
        source = f"{staging_path}/*.parquet"

        # Validate staged records before committing the manifest.
        if source_count > 0:
            staged_count = self.scalar(
                f"""
              SELECT COUNT(*)
              FROM {self.read_files(source)}
              """
            )

            if staged_count != source_count:
                raise ValueError(
                    f"Staged count mismatch: "
                    f"expected {source_count}, "
                    f"found {staged_count}"
                )

        # Persist only a validated new manifest.
        if new_manifest:
            self.write_manifest(
                manifest_path,
                manifest,
            )

        # Handle empty snapshots.
        if source_count == 0:
            if target_exists:
                self.validate_load(
                    source_count=0,
                    database=database,
                    name=name,
                    run_id=run_id,
                    load_mode=mode,
                )

            self.logger.info(
                "Empty snapshot completed: %s | run_id=%s",
                target,
                run_id,
            )

            return

        # Load staged records into Bronze.
        self.load_bronze(
            source=source,
            load_mode=mode,
            database=database,
            name=name,
            selected_columns=selected_columns,
        )

        # Reconcile Bronze records against the source.
        self.validate_load(
            source_count=source_count,
            database=database,
            name=name,
            run_id=run_id,
            load_mode=mode,
        )

        self.logger.info(
            "Ingestion completed: %s | run_id=%s | records=%s",
            target,
            run_id,
            source_count,
        )
