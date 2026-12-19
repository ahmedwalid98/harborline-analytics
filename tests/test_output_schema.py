import pytest

from ingestion.pg_ingestion import build_output_schema


@pytest.fixture
def first_schema():
    return {
        "accountnum": {
            "data_type": "character varying",
            "nullable": False,
            "numeric_precision": None,
            "numeric_scale": None,
        },
        "party": {
            "data_type": "bigint",
            "nullable": False,
            "numeric_precision": 64,
            "numeric_scale": 0,
        },
    }


@pytest.fixture
def second_schema():
    return {
        "name": {
            "data_type": "character varying",
            "nullable": False,
            "numeric_precision": None,
            "numeric_scale": None,
        },
        "recid": {
            "data_type": "bigint",
            "nullable": False,
            "numeric_precision": 64,
            "numeric_scale": 0,
        },
    }


def test_left_join(first_schema, second_schema):
    result = build_output_schema(
        first_schema, second_schema, {"name": "customer_name"}, "left"
    )

    assert result["customer_name"]["nullable"] is True
    assert result["accountnum"]["nullable"] is False
    assert "recid" not in result
    assert "name" not in result


def test_right_join(first_schema, second_schema):
    result = build_output_schema(
        first_schema, second_schema, {"name": "customer_name"}, "right"
    )

    assert result["accountnum"]["nullable"] is True
    assert result["party"]["nullable"] is True
    assert result["customer_name"]["nullable"] is False


def test_inner_join(first_schema, second_schema):
    result = build_output_schema(
        first_schema, second_schema, {"name": "customer_name"}, "inner"
    )

    assert result["accountnum"]["nullable"] is False
    assert result["customer_name"]["nullable"] is False


def test_column_order(first_schema, second_schema):
    result = build_output_schema(
        first_schema,
        second_schema,
        {"recid": "party_recid", "name": "customer_name"},
        "left",
    )

    assert list(result.keys()) == [
        "accountnum",
        "party",
        "party_recid",
        "customer_name",
    ]
