# Copyright (c) 2026 koality maintainers
"""A check's own error doesn't stop the run; tables named in two cases, and accessors in another case, are found."""

from typing import Any

import duckdb
import pytest

from koality.executor import CheckExecutor
from koality.models import Config

pytestmark = pytest.mark.integration


def _run(conn: duckdb.DuckDBPyConnection, accessor: str, *checks: dict[str, Any]) -> list[dict[str, Any]]:
    config = Config.model_validate(
        {
            "name": "tables",
            "database_setup": "",
            "database_accessor": accessor,
            "defaults": {"lower_threshold": 0, "upper_threshold": 1000},
            "check_bundles": [{"name": "b", "checks": list(checks)}],
        },
    )
    return CheckExecutor(config, duckdb_client=conn, send_alerts=False).run()


@pytest.mark.parametrize(
    ("filters", "column"),
    [
        ({"x": {"column": "nope", "value": "A"}}, "status"),
        ({"x": {"column": "amount", "value": "abc"}}, "status"),
        ({"d": {"column": "day_text", "value": "2024-01-10", "type": "date"}}, "status"),
    ],
    ids=["misspelled filter column", "value that can't be cast", "malformed date in the data"],
)
def test_a_filter_that_fails_errors_only_its_check(filters: dict[str, Any], column: str) -> None:
    """The others run (https://github.com/ottogroup/koality/issues/428)."""
    conn = duckdb.connect()
    conn.execute(
        "CREATE TABLE orders AS SELECT * FROM (VALUES ('A', 1.5, '2024-01-10', 'x'), ('B', 2.5, 'n/a', NULL)) "
        "AS t(shop, amount, day_text, status)",
    )
    results = _run(
        conn,
        "",
        {"check_type": "CountCheck", "table": "orders", "check_column": "*"},
        {"check_type": "NullRatioCheck", "table": "orders", "check_column": column, "filters": filters},
    )
    assert [result["RESULT"] for result in results] == ["SUCCESS", "ERROR"]


def test_a_misspelled_check_column_of_an_iqr_outlier_check_errors_only_it() -> None:
    """Its data-exists query reads the check column (https://github.com/ottogroup/koality/issues/428)."""
    conn = duckdb.connect()
    conn.execute("CREATE TABLE orders AS SELECT DATE '2024-01-10' AS d, 1 AS amount")
    date = {"d": {"column": "d", "value": "2024-01-10", "type": "date"}}
    results = _run(
        conn,
        "",
        {"check_type": "CountCheck", "table": "orders", "check_column": "*"},
        {
            "check_type": "IqrOutlierCheck",
            "table": "orders",
            "check_column": "nope",
            "filters": date,
            "iqr_factor": 1.5,
            "interval_days": 7,
            "how": "both",
            "min_history": 1,
        },
    )
    assert [result["RESULT"] for result in results] == ["SUCCESS", "ERROR"]


def test_a_table_named_in_two_cases_keeps_each_fetch() -> None:
    """Orders and Orders, fetched with other filters, don't replace each other (https://github.com/ottogroup/koality/issues/427)."""
    conn = duckdb.connect()
    conn.execute(
        "ATTACH ':memory:' AS src; CREATE TABLE src.orders AS "
        "SELECT * FROM (VALUES ('A', 'x'), ('A', 'y'), ('B', NULL)) AS t(shop, status)",
    )
    results = _run(
        conn,
        "src",
        {
            "check_type": "CountCheck",
            "table": "orders",
            "check_column": "*",
            "filters": {"s": {"column": "shop", "value": "A"}},
        },
        {
            "check_type": "NullRatioCheck",
            "table": "Orders",
            "check_column": "status",
            "filters": {"s": {"column": "shop", "value": "B"}},
        },
    )
    assert [(result["METRIC_NAME"], result["VALUE"]) for result in results] == [
        ("row_count", 2),
        ("status_null_ratio", 1.0),
    ]


def test_an_accessor_in_another_case_is_found() -> None:
    """DuckDB resolves a catalog's name in any case (https://github.com/ottogroup/koality/issues/431)."""
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src; CREATE TABLE src.orders AS SELECT 1 AS id")
    results = _run(conn, "SRC", {"check_type": "CountCheck", "table": "orders", "check_column": "*"})
    assert results[0]["VALUE"] == 1
