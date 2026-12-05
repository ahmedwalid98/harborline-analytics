import os

import psycopg
import pytest
from dotenv import load_dotenv

load_dotenv()


def test_required_enviroments_variables():
    required = [
        "POSTGRES_HOST",
        "POSTGRES_PORT",
        "POSTGRES_DB",
        "POSTGRES_USER",
        "POSTGRES_PASSWORD",
    ]

    missing = [key for key in required if not os.getenv(key)]
    assert not missing, f"missng enviroment variables {missing}"


def test_postgres_connectivity():

    try:
        with (
            psycopg.connect(
                host=os.environ["POSTGRES_HOST"],
                port=os.environ["POSTGRES_PORT"],
                dbname=os.environ["POSTGRES_DB"],
                user=os.environ["POSTGRES_USER"],
                password=os.environ["POSTGRES_PASSWORD"],
                connect_timeout=10,
            ) as conn,
            conn.cursor() as cursor,
        ):
            cursor.execute("SELECT 1")
            assert cursor.fetchone() == (1,)
    except psycopg.Error:
        pytest.fail(
            "PostgreSQL connectivity failed.",
            pytrace=False,
        )
