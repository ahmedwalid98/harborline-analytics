import argparse
import logging
import os
from uuid import UUID, uuid4

import yaml
from databricks.sdk import WorkspaceClient
from dotenv import load_dotenv
from pg_ingestion import PostgresIngestion
from sf_ingestion import SalesForceIngestion


def load_config():
    with open("config.yaml", encoding="utf-8") as file:
        return yaml.safe_load(file)


def main():
    load_dotenv()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
    )

    logger = logging.getLogger(__name__)

    parser = argparse.ArgumentParser(description="Harborline ingestion pipeline")

    parser.add_argument(
        "--env",
        choices=["dev", "prod"],
        default="dev",
    )

    parser.add_argument(
        "--source",
        choices=["postgres", "salesforce", "all"],
        default="postgres",
    )

    parser.add_argument("--run-id", default=None)
    parser.add_argument("--table", default=None)

    args = parser.parse_args()

    run_id = args.run_id or uuid4().hex
    UUID(run_id)

    config = load_config()
    w = WorkspaceClient()

    logger.info(
        "Starting run %s | environment=%s | source=%s",
        run_id,
        args.env,
        args.source,
    )

    matched_tables = 0

    # PostgreSQL ingestion
    if args.source in ("postgres", "all"):
        tables = config["tables"]

        if args.table:
            tables = [table for table in tables if table["name"] == args.table]

        if tables:
            pg = PostgresIngestion(
                w=w,
                env=args.env,
                defaults=config["defaults"],
            )

            warehouses = None

            for table in tables:
                mode = table["load_mode"]

                if mode == "full":
                    pg.ingest_table(
                        table=table,
                        run_id=run_id,
                    )

                elif mode == "incremental":
                    if warehouses is None:
                        with pg.get_connection("wms") as conn:
                            warehouses = pg.get_warehouses(conn)

                    for warehouse in warehouses:
                        pg.ingest_table(
                            table=table,
                            run_id=run_id,
                            warehouse=warehouse,
                        )

                else:
                    raise ValueError(f"Unsupported load mode: {mode}")

                matched_tables += 1

    # Salesforce ingestion
    if args.source in ("salesforce", "all"):
        sf_config = config["salesforce"]
        objects = sf_config["objects"]

        if args.table:
            objects = [obj for obj in objects if obj["name"] == args.table]

        if objects:
            sf = SalesForceIngestion(
                w=w,
                env=args.env,
                defaults=config["defaults"],
                token_url=os.environ["SALESFORCE_TOKEN_URL"],
                client_id=os.environ["SALESFORCE_CLIENT_ID"],
                client_secret=os.environ["SALESFORCE_CLIENT_SECRET"],
                api_version=sf_config["api_version"],
            )

            sf.authenticate()

            for obj in objects:
                sf.ingest_table(
                    table=obj,
                    run_id=run_id,
                )

                matched_tables += 1

    if matched_tables == 0:
        raise ValueError("No matching tables or objects found")

    logger.info(
        "Run %s completed successfully",
        run_id,
    )


if __name__ == "__main__":
    main()
