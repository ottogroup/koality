# Copyright (c) 2026 koality maintainers
"""SchemaCheck on a table in DuckDB itself and on a fetched one."""

from typing import Any

import duckdb
import pytest

from koality.backends import DuckDBBackend
from koality.exceptions import DatabaseError
from koality.executor import CheckExecutor
from koality.explain import explain
from koality.models import Config

pytestmark = pytest.mark.integration

ORDERS = """
CREATE TABLE {p}orders (
    d DATE, order_id BIGINT, "Shop" VARCHAR, amount DECIMAL(18, 2), info STRUCT(shop VARCHAR, line INTEGER)
);
"""


def _config(accessor: str, *checks: dict[str, Any]) -> Config:
    return Config.model_validate(
        {
            "name": "schema",
            "database_setup": "",
            "database_accessor": accessor,
            "defaults": {"table": "orders", "filters": {"day": {"column": "d", "value": "2024-01-10", "type": "date"}}},
            "check_bundles": [{"name": "b", "checks": list(checks)}],
        },
    )


@pytest.fixture(params=["", "src"], ids=["direct", "fetched"])
def accessor(request: pytest.FixtureRequest) -> str:
    """Run without a database_accessor (the check reads DuckDB), and with one (koality fetches the column types)."""
    return request.param


def _connect(accessor: str) -> duckdb.DuckDBPyConnection:
    conn = duckdb.connect()
    if accessor:
        conn.execute(f"ATTACH ':memory:' AS {accessor}")
    conn.execute(ORDERS.format(p=f"{accessor}." if accessor else ""))
    return conn


def _run(accessor: str, *checks: dict[str, Any]) -> list[dict]:
    return CheckExecutor(_config(accessor, *checks), duckdb_client=_connect(accessor), send_alerts=False).run()


@pytest.mark.parametrize(
    ("expected", "value"),
    [
        # Names ignore case, types case and spaces
        (
            {
                "ORDER_ID": "bigint",
                "shop": "VARCHAR",
                "amount": "DECIMAL(18, 2)",
                "info": "struct(shop varchar, line integer)",
            },
            0,
        ),
        # Another type, another decimal scale, a missing column; the table's other columns don't count
        ({"order_id": "INTEGER", "amount": "DECIMAL(18,3)", "nope": "VARCHAR"}, 3),
    ],
)
def test_values(accessor: str, expected: dict[str, str], value: int) -> None:
    """The value counts the expected columns missing or of another type; a day without rows isn't missing data."""
    (result,) = _run(accessor, {"check_type": "SchemaCheck", "expected": expected, "upper_threshold": 0})

    assert (result["METRIC_NAME"], result["VALUE"], result["DATE"]) == ("schema_mismatches", value, "2024-01-10")
    assert result["RESULT"] == ("SUCCESS" if value == 0 else "FAIL")


def test_diagnostics(accessor: str) -> None:
    """A failed check lists the columns missing (without an actual type) or of another type, in expected's order."""
    (result,) = _run(
        accessor,
        {
            "check_type": "SchemaCheck",
            "expected": {"nope": "VARCHAR", "order_id": "BIGINT", "shop": "INTEGER"},
            "upper_threshold": 0,
            "diagnostics": True,
        },
    )

    assert result["DIAGNOSTICS"] == {
        "description": "Columns missing or of another type (expected type, actual type)",
        "rows": [
            {"column": "nope", "expected_type": "VARCHAR", "actual_type": None},
            {"column": "shop", "expected_type": "INTEGER", "actual_type": "VARCHAR"},
        ],
    }


@pytest.mark.parametrize(
    ("options", "value", "description", "others"),
    [
        # Each column not expected counts, in the order of their names
        (
            {"allow_extra_columns": False},
            4,
            "Columns missing, of another type or unexpected (expected type, actual type)",
            [("amount", "DECIMAL(18,2)"), ("d", "DATE"), ("info", "STRUCT(shop VARCHAR, line INTEGER)")],
        ),
        # Only the forbidden ones, their names ignoring case; a forbidden column the table lacks doesn't count
        (
            {"forbidden": ["AMOUNT", "i?fo", "email"]},
            3,
            "Columns missing, of another type or forbidden (expected type, actual type)",
            [("amount", "DECIMAL(18,2)"), ("info", "STRUCT(shop VARCHAR, line INTEGER)")],
        ),
        # A name with wildcards doesn't forbid the expected columns it matches (order_id, shop)
        (
            {"forbidden": ["*o*"]},
            3,
            "Columns missing, of another type or forbidden (expected type, actual type)",
            [("amount", "DECIMAL(18,2)"), ("info", "STRUCT(shop VARCHAR, line INTEGER)")],
        ),
        # A forbidden column that isn't expected either counts once
        (
            {"allow_extra_columns": False, "forbidden": ["amount"]},
            4,
            "Columns missing, of another type or unexpected (expected type, actual type)",
            [("amount", "DECIMAL(18,2)"), ("d", "DATE"), ("info", "STRUCT(shop VARCHAR, line INTEGER)")],
        ),
    ],
)
def test_unexpected_and_forbidden_columns(
    accessor: str,
    options: dict[str, Any],
    value: int,
    description: str,
    others: list[tuple[str, str]],
) -> None:
    """Other columns count without allow_extra_columns or when forbidden (https://github.com/ottogroup/koality/issues/540).

    The diagnostics list them after the expected ones, without an expected type.
    """
    (result,) = _run(
        accessor,
        {
            "check_type": "SchemaCheck",
            "expected": {"order_id": "BIGINT", "shop": "INTEGER"},
            "upper_threshold": 0,
            "diagnostics": True,
            **options,
        },
    )

    assert (result["VALUE"], result["RESULT"]) == (value, "FAIL")
    assert result["DIAGNOSTICS"] == {
        "description": description,
        "rows": [
            {"column": "shop", "expected_type": "INTEGER", "actual_type": "VARCHAR"},
            *({"column": column, "expected_type": None, "actual_type": type_} for column, type_ in others),
        ],
    }


def test_pseudo_columns_are_not_unexpected(monkeypatch: pytest.MonkeyPatch) -> None:
    """A backend's pseudo-columns (e.g. BigQuery's _PARTITIONTIME) are neither unexpected nor forbidden."""
    monkeypatch.setattr(DuckDBBackend, "pseudo_columns", frozenset({"D", "INFO"}))
    expected = {"order_id": "BIGINT", "shop": "VARCHAR", "amount": "DECIMAL(18,2)"}

    (strict, forbidding) = _run(
        "src",
        {"check_type": "SchemaCheck", "expected": expected, "allow_extra_columns": False, "upper_threshold": 0},
        {
            "check_type": "SchemaCheck",
            "expected": expected,
            "forbidden": ["d", "i*"],
            "upper_threshold": 0,
            "metric_name": "forbidden_schema",
        },
    )

    assert (strict["VALUE"], forbidding["VALUE"]) == (0, 0)


def test_checks_of_a_table_share_its_column_types() -> None:
    """With a database_accessor, the column types of a table are fetched once for all of its schema checks."""
    checks = [
        {"check_type": "SchemaCheck", "expected": {"order_id": "BIGINT"}, "upper_threshold": 0},
        {
            "check_type": "SchemaCheck",
            "expected": {"nope": "BIGINT"},
            "upper_threshold": 0,
            "monitor_only": True,
            "metric_name": "nope_schema",
        },
    ]
    executor = CheckExecutor(_config("src", *checks), duckdb_client=_connect("src"), send_alerts=False)

    results = executor.run()

    assert [result["VALUE"] for result in results] == [0, 1]
    assert {check.staged_table for check in executor.checks} == {"koality_schema_0"}


def test_a_missing_table() -> None:
    """In DuckDB itself, a missing table fails as table_exists; fetched, it fails the run, as for other checks."""
    check = {"check_type": "SchemaCheck", "table": "returns", "expected": {"a": "INTEGER"}, "upper_threshold": 0}

    (result,) = _run("", check)
    assert (result["METRIC_NAME"], result["RESULT"]) == ("table_exists", "FAIL")

    executor = CheckExecutor(_config("src", check), duckdb_client=_connect("src"), send_alerts=False)
    with pytest.raises(Exception, match="column types of returns"):
        executor.run()


def test_an_interruption_a_backend_wraps_stops_the_run(monkeypatch: pytest.MonkeyPatch) -> None:
    """As it is, not as a failure to load the column types (https://github.com/ottogroup/koality/issues/618)."""
    check = {"check_type": "SchemaCheck", "expected": {"a": "INTEGER"}, "upper_threshold": 0}
    executor = CheckExecutor(_config("src", check), duckdb_client=_connect("src"), send_alerts=False)

    def interrupted(_self: DuckDBBackend, _table: str) -> dict[str, str]:
        msg = "Could not read the types"
        raise DatabaseError(msg) from duckdb.InterruptException("INTERRUPT Error: Interrupted!")

    monkeypatch.setattr(DuckDBBackend, "column_types", interrupted)

    with pytest.raises(DatabaseError, match=r"^Could not read the types$") as raised:
        executor.run()
    assert isinstance(raised.value.__cause__, duckdb.InterruptException)


def test_explain_fetches_no_rows() -> None:
    """With a database_accessor, explain lists no fetch query for the table, and the check reads the staged types."""
    explanation = explain(
        _config("src", {"check_type": "SchemaCheck", "expected": {"a": "INTEGER"}, "upper_threshold": 0}),
    )

    assert explanation["fetch_queries"] == []
    assert "koality_schema_0" in explanation["checks"][0]["query"]


def test_explain_shows_the_pseudo_columns_left_out(monkeypatch: pytest.MonkeyPatch) -> None:
    """Explained, the query leaves out the backend's pseudo-columns as the run does."""
    monkeypatch.setattr(DuckDBBackend, "pseudo_columns", frozenset({"_PARTITIONTIME"}))
    check = {"check_type": "SchemaCheck", "expected": {"a": "INTEGER"}, "allow_extra_columns": False}

    explanation = explain(_config("src", {**check, "upper_threshold": 0}))

    assert "NOT IN ('_PARTITIONTIME')" in explanation["checks"][0]["query"]


@pytest.mark.parametrize("forbidden", ["KUNDE_İD", "kunde_*", "ΣΟΣ", "σοσ", "?Ο?"])  # noqa: RUF001
def test_a_forbidden_name_is_lower_cased_as_duckdb_lower_cases_the_columns(accessor: str, forbidden: str) -> None:
    """Both sides by DuckDB's LOWER, which differs from Python's lower() for İ or a final Σ.

    https://github.com/ottogroup/koality/issues/645
    """
    conn = duckdb.connect()
    if accessor:
        conn.execute(f"ATTACH ':memory:' AS {accessor}")
    table = f"{accessor}.orders" if accessor else "orders"
    conn.execute(f'CREATE TABLE {table} (d DATE, "KUNDE_İD" INTEGER, "ΣΟΣ" INTEGER)')
    check = {"check_type": "SchemaCheck", "expected": {"d": "DATE"}, "forbidden": [forbidden], "upper_threshold": 0}

    (result,) = CheckExecutor(_config(accessor, check), duckdb_client=conn, send_alerts=False).run()

    assert (result["VALUE"], result["RESULT"]) == (1, "FAIL")
