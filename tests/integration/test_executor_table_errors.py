# Copyright (c) 2026 koality maintainers
"""A check's own error doesn't stop the run; tables named in two cases, and accessors in another case, are found."""

from pathlib import Path
from typing import Any

import duckdb
import pytest

from koality.exceptions import DatabaseError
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
        ({"x": {"column": "amount > 0", "value": True}}, "status"),
        ({"x": {"column": "nope(amount)", "value": 1}}, "status"),
        ({"x": {"column": "CAST(amount AS decimla)", "value": 1}}, "status"),
        ({"d": {"column": "day_text", "value": "2024-01-10", "type": "date", "format": "%Y-%m-%d"}}, "status"),
    ],
    ids=[
        "misspelled filter column",
        "value that can't be cast",
        "malformed date in the data",
        "filter column that's a syntax error",
        "filter column calling a missing function",
        "filter column of a missing type",
        "date not matching the format",
    ],
)
def test_a_filter_that_fails_errors_only_its_check(filters: dict[str, Any], column: str) -> None:
    """The others run.

    https://github.com/ottogroup/koality/issues/428, https://github.com/ottogroup/koality/issues/747,
    https://github.com/ottogroup/koality/issues/749
    """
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


def _run_with_accessor(day: dict[str, Any]) -> list[dict[str, Any]]:
    conn = duckdb.connect()
    conn.execute(
        "ATTACH ':memory:' AS src; "
        "CREATE TABLE src.orders AS SELECT * FROM (VALUES (20240110, 1), (0, 2)) AS t(day_number, id); "
        "CREATE TABLE src.customers AS SELECT DATE '2024-01-10' AS day, 1 AS id",
    )
    return _run(
        conn,
        "src",
        {"check_type": "CountCheck", "table": "orders", "check_column": "*", "filters": {"d": day}},
        {
            "check_type": "CountCheck",
            "table": "customers",
            "check_column": "*",
            "filters": {"d": {"column": "day", "value": "2024-01-10", "type": "date"}},
        },
    )


def test_a_date_not_matching_its_format_in_a_fetch_errors_only_its_tables_checks() -> None:
    """With a database_accessor, the checks reading the table's rows; the other tables' run.

    https://github.com/ottogroup/koality/issues/749
    """
    day = {"column": "day_number", "value": "2024-01-10", "type": "date", "format": "%Y%m%d"}

    results = _run_with_accessor(day)

    assert [(result["TABLE"], result["RESULT"]) for result in results] == [
        ("orders", "ERROR"),
        ("customers", "SUCCESS"),
    ]


def test_an_sql_error_of_a_fetch_still_stops_the_run() -> None:
    """The table's checks share the fetch, so it can't tell whose filter it is.

    https://github.com/ottogroup/koality/issues/766
    """
    with pytest.raises(DatabaseError, match="Failed to load data for table orders"):
        _run_with_accessor({"column": "nope", "value": "2024-01-10", "type": "date"})


def test_a_broken_source_file_stops_the_run(tmp_path: Path) -> None:
    """Not the check's error: DuckDB raises it as invalid input, as a date not matching its format.

    https://github.com/ottogroup/koality/issues/749
    """
    path = (tmp_path / "orders.parquet").as_posix()
    conn = duckdb.connect()
    conn.execute(f"COPY (SELECT 1 AS id) TO '{path}' (FORMAT parquet)")
    conn.execute(f"CREATE VIEW orders AS SELECT * FROM read_parquet('{path}')")  # noqa: S608 - the test's own path
    Path(path).write_bytes(b"not parquet")

    with pytest.raises(DatabaseError, match="data check query on orders"):
        _run(conn, "", {"check_type": "CountCheck", "table": "orders", "check_column": "*", "filters": {}})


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


def test_a_custom_sql_check_not_reading_its_failing_filter_errors() -> None:
    """Its SQL without {where} would pass on every row: the data-exists query's error is its error, also when cached."""
    conn = duckdb.connect()
    conn.execute("CREATE TABLE orders AS SELECT 1.0 AS amount")
    broken = {"d": {"column": "order_date", "value": "2024-01-10", "type": "date"}}
    checks = [
        {
            "check_type": "CustomSqlCheck",
            "table": "orders",
            "name": name,
            "sql": "SELECT SUM(amount) FROM {table}",
            "filters": broken,
        }
        for name in ("a", "b")
    ]
    results = _run(conn, "", *checks)
    assert [result["RESULT"] for result in results] == ["ERROR", "ERROR"]


def test_an_io_error_of_the_data_exists_query_still_stops_the_run(tmp_path: Path) -> None:
    """Not a filter's or column's error: the source can't be read."""
    conn = duckdb.connect()
    parquet = tmp_path / "x.parquet"
    conn.execute(f"COPY (SELECT 1 AS id) TO '{parquet}'; CREATE VIEW v AS SELECT * FROM read_parquet('{parquet}')")  # noqa: S608
    parquet.unlink()
    with pytest.raises(DatabaseError):
        _run(conn, "", {"check_type": "CountCheck", "table": "v", "check_column": "*"})


def test_a_misspelled_check_column_of_a_drift_check_errors_only_it() -> None:
    """Its data-exists query reads the check column too."""
    conn = duckdb.connect()
    conn.execute("CREATE TABLE orders AS SELECT DATE '2024-01-10' AS d, 1.0 AS amount")
    date = {"d": {"column": "d", "value": "2024-01-10", "type": "date"}}
    results = _run(
        conn,
        "",
        {"check_type": "CountCheck", "table": "orders", "check_column": "*"},
        {
            "check_type": "DriftCheck",
            "table": "orders",
            "check_column": "nope",
            "filters": date,
            "reference_days": 7,
            "method": "psi",
        },
    )
    assert [result["RESULT"] for result in results] == ["SUCCESS", "ERROR"]


def test_a_checks_data_exists_error_isnt_kept_for_its_next_run() -> None:
    """Once the column exists, the check runs."""
    from koality.checks import NullRatioCheck  # noqa: PLC0415

    conn = duckdb.connect()
    conn.execute("CREATE TABLE orders AS SELECT 'x' AS status")
    check = NullRatioCheck(
        database_accessor="",
        database_provider=None,
        table="orders",
        check_column="status",
        upper_threshold=1,
        filters={"s": {"column": "shop", "value": "A"}},
    )
    assert check(conn)["RESULT"] == "ERROR"
    conn.execute("ALTER TABLE orders ADD COLUMN shop VARCHAR DEFAULT 'A'")
    assert check(conn)["RESULT"] == "SUCCESS"


def test_a_check_overriding_its_query_still_gets_the_data_exists_error() -> None:
    """Also one whose `_check` doesn't call the base class's: the error comes from `check`."""
    from koality.checks import CountCheck  # noqa: PLC0415

    class Everything(CountCheck):
        def _check(self, duckdb_client: duckdb.DuckDBPyConnection, query: str) -> tuple[list[dict], None]:  # noqa: ARG002
            return [{self.name: 1}], None

    conn = duckdb.connect()
    conn.execute("CREATE TABLE orders AS SELECT 1 AS id")
    check = Everything(
        database_accessor="",
        database_provider=None,
        table="orders",
        check_column="*",
        lower_threshold=0,
        filters={"s": {"column": "shop", "value": "A"}},
    )
    result = check(conn)
    assert result["RESULT"] == "ERROR"
    assert "query errored with Binder Error" in check.message


def test_a_mixed_case_tables_columns_can_be_qualified_by_its_name() -> None:
    """Staged in a schema of its own, it keeps its name, which user SQL may qualify columns with."""
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src; CREATE TABLE src.Orders AS SELECT 2.0 AS amount")
    results = _run(
        conn,
        "src",
        {
            "check_type": "CustomSqlCheck",
            "table": "Orders",
            "name": "total",
            "sql": "SELECT SUM(Orders.amount) FROM {table}",
        },
    )
    assert [(result["RESULT"], result["VALUE"]) for result in results] == [("SUCCESS", 2.0)]
