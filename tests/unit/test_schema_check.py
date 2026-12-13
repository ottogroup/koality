# Copyright (c) 2026 koality maintainers
"""SchemaCheck's configuration and constructor validation."""

from typing import Any

import pytest
from pydantic import ValidationError

from koality.checks import SchemaCheck
from koality.exceptions import KoalityError
from koality.executor import create_checks
from koality.models import Config

pytestmark = pytest.mark.unit


def _config(*checks: dict[str, Any], defaults: dict[str, Any] | None = None) -> Config:
    return Config.model_validate(
        {
            "name": "schema",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {"table": "orders", **(defaults or {})},
            "check_bundles": [{"name": "b", "checks": list(checks)}],
        },
    )


@pytest.mark.parametrize(
    ("expected", "message"),
    [
        (None, "expected\n\\s+Field required"),
        ({}, "at least 1 item"),
        ({"a": " "}, "can't be blank"),
        ({" ": "INTEGER"}, "can't be blank"),
        ({"a": "INTEGER", "A": "VARCHAR"}, "names a column twice"),
    ],
)
def test_invalid_configuration(expected: dict[str, str] | None, message: str) -> None:
    """Expected columns are required, not blank and named once."""
    check = {"check_type": "SchemaCheck"} | ({} if expected is None else {"expected": expected})
    with pytest.raises(ValidationError, match=message):
        _config(check)


@pytest.mark.parametrize(
    ("expected", "message"),
    [({}, "at least one column"), ({"a": ""}, "can't be blank"), ({"a": "INTEGER", "A": "INTEGER"}, "twice")],
)
def test_the_check_class_validates_too(expected: dict[str, str], message: str) -> None:
    """Created in code, the check rejects the same settings."""
    with pytest.raises(KoalityError, match=message):
        SchemaCheck("", None, "orders", expected)


def test_a_default_check_column_does_not_apply() -> None:
    """A check_column from the defaults (for the other checks) isn't the schema check's, which reads no column."""
    config = _config(
        {"check_type": "SchemaCheck", "expected": {"a": "INTEGER"}, "upper_threshold": 0},
        {"check_type": "NullRatioCheck", "upper_threshold": 0.1},
        defaults={"check_column": "shop"},
    )

    schema, null_ratio = config.check_bundles[0].checks
    assert (schema.check_column, null_ratio.check_column) == (None, "shop")


def test_name_and_query_reads_no_rows() -> None:
    """The metric is schema_mismatches; the query reads the table's columns (DESCRIBE), and no rows are missing."""
    check = SchemaCheck("", None, "orders", {"order_id": "BIGINT", "O'Brien": "VARCHAR"})

    assert check.name == "schema_mismatches"
    assert '(DESCRIBE "orders")' in check.query
    assert "'O''Brien'" in check.query
    assert "FROM" not in check.assemble_data_exists_query()


def test_failure_message_lists_the_columns() -> None:
    """The message shows each column with its expected and actual type (NULL: missing)."""
    check = SchemaCheck("", None, "orders", {"a": "INTEGER"})
    check.diagnostics = {
        "description": "Columns missing or of another type (expected type, actual type)",
        "rows": [
            {"column": "a", "expected_type": "INTEGER", "actual_type": "VARCHAR"},
            {"column": "b", "expected_type": "DATE", "actual_type": None},
        ],
    }

    assert check._diagnostics_string() == (  # noqa: SLF001
        " Columns missing or of another type (expected type, actual type): 'a' ('INTEGER', 'VARCHAR'), "
        "'b' ('DATE', NULL)."
    )


@pytest.mark.parametrize(
    ("options", "message"),
    [
        ({"forbidden": [" "]}, "forbidden columns can't be blank"),
        ({"forbidden": ["ORDER_ID"]}, "expected columns can't be forbidden: order_id"),
        ({"forbidden": "email"}, "valid list"),
    ],
)
def test_invalid_forbidden(options: dict[str, Any], message: str) -> None:
    """Forbidden columns aren't blank or an expected column (https://github.com/ottogroup/koality/issues/540)."""
    with pytest.raises(ValidationError, match=message):
        _config({"check_type": "SchemaCheck", "expected": {"order_id": "BIGINT"}, "upper_threshold": 0, **options})


@pytest.mark.parametrize(
    ("forbidden", "message"),
    [
        ([""], "can't be blank"),
        (["Order_Id"], "can't be forbidden: order_id"),
        ("email", "is a list"),
        ([None], "is a list"),
    ],
)
def test_the_check_class_validates_forbidden(forbidden: Any, message: str) -> None:  # noqa: ANN401
    """Created in code, the check rejects the same forbidden columns."""
    with pytest.raises(KoalityError, match=message):
        SchemaCheck("", None, "orders", {"order_id": "BIGINT"}, forbidden=forbidden)


def test_extra_and_forbidden_columns_reach_the_check() -> None:
    """allow_extra_columns and forbidden (in lower case) reach the check; by default other columns don't count."""
    config = _config(
        {"check_type": "SchemaCheck", "expected": {"a": "INTEGER"}, "upper_threshold": 0},
        {
            "check_type": "SchemaCheck",
            "expected": {"a": "INTEGER"},
            "upper_threshold": 0,
            "allow_extra_columns": False,
            "forbidden": ["Email", "*_SSN", "email"],
            "metric_name": "strict_schema",
        },
    )

    default, strict = create_checks(config)
    assert (default.allow_extra_columns, default.forbidden) == (True, [])
    assert "UNION ALL" not in default.query
    assert (strict.allow_extra_columns, strict.forbidden) == (False, ["email", "*_ssn"])
    assert "NOT EXISTS" in strict.query
