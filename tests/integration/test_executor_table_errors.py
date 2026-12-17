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


def test_an_sql_error_of_a_fetch_errors_only_its_check() -> None:
    """Also of a table's only check, as without a database_accessor (https://github.com/ottogroup/koality/issues/766)."""
    results = _run_with_accessor({"column": "nope", "value": "2024-01-10", "type": "date"})

    assert [(result["TABLE"], result["RESULT"]) for result in results] == [
        ("orders", "ERROR"),
        ("customers", "SUCCESS"),
    ]


def _shared_fetch(accessor: str, *, parses_like_duckdb: bool = True) -> tuple[list[dict[str, Any]], CheckExecutor]:
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src; CREATE TABLE src.orders AS SELECT 1 AS id, 'x' AS status, NULL AS note")
    if not accessor:
        conn.execute("CREATE TABLE orders AS FROM src.orders")
    config = Config.model_validate(
        {
            "name": "tables",
            "database_setup": "",
            "database_accessor": accessor,
            "defaults": {"table": "orders"},
            "check_bundles": [
                {
                    "name": "b",
                    "checks": [
                        {"check_type": "CountCheck", "check_column": "*", "lower_threshold": 1},
                        {"check_type": "NullRatioCheck", "check_column": "nope", "upper_threshold": 0},
                        {
                            "check_type": "NullRatioCheck",
                            "check_column": "note",
                            "upper_threshold": 1,
                            "filters": {"s": {"column": "statu", "value": "x"}},
                        },
                    ],
                },
            ],
        },
    )
    executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)
    if not parses_like_duckdb:
        executor.backend.parses_like_duckdb = False  # ty: ignore[invalid-assignment]
    return executor.run(), executor


@pytest.mark.parametrize("accessor", ["src", ""])
def test_a_checks_sql_error_in_a_shared_fetch_errors_only_it(accessor: str) -> None:
    """The other checks of its table get their rows, with a database_accessor as without.

    https://github.com/ottogroup/koality/issues/766
    """
    results, executor = _shared_fetch(accessor)

    assert [result["RESULT"] for result in results] == ["SUCCESS", "ERROR", "ERROR"]
    assert results[0]["VALUE"] == 1
    assert '"nope"' in str(executor.checks[1].message)
    assert '"statu"' in str(executor.checks[2].message)


def test_an_sql_error_of_every_check_at_a_source_in_its_own_sql_stops_the_run() -> None:
    """Such a source (e.g. BigQuery) may raise a denied permission as a binder error: not a check's own.

    https://github.com/ottogroup/koality/issues/766
    """
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src; CREATE TABLE src.orders AS SELECT 1 AS id")
    config = Config.model_validate(
        {
            "name": "tables",
            "database_setup": "",
            "database_accessor": "src",
            "defaults": {"table": "orders", "filters": {"s": {"column": "nope", "value": "x"}}, "lower_threshold": 0},
            "check_bundles": [{"name": "b", "checks": [{"check_type": "CountCheck", "check_column": "*"}]}],
        },
    )
    executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)
    executor.backend.parses_like_duckdb = False  # ty: ignore[invalid-assignment]

    with pytest.raises(DatabaseError, match="Failed to load data for table orders"):
        executor.run()
    # One check's own, with another's rows fetched: its error
    results, _ = _shared_fetch("src", parses_like_duckdb=False)
    assert [result["RESULT"] for result in results] == ["SUCCESS", "ERROR", "ERROR"]


def test_another_error_while_binding_a_checks_fetch_stops_the_run() -> None:
    """E.g. a lost connection: not a check's own (https://github.com/ottogroup/koality/issues/766)."""
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src; CREATE TABLE src.orders AS SELECT 1 AS id")
    config = Config.model_validate(
        {
            "name": "tables",
            "database_setup": "",
            "database_accessor": "src",
            "defaults": {"table": "orders", "lower_threshold": 0},
            "check_bundles": [
                {
                    "name": "b",
                    "checks": [
                        {"check_type": "CountCheck", "check_column": "*"},
                        {"check_type": "NullRatioCheck", "check_column": "nope"},
                    ],
                },
            ],
        },
    )
    executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)

    def lost(sql: str) -> None:
        msg = f"IO Error: Connection refused ({len(sql)})"
        raise duckdb.IOException(msg)

    executor.backend.bind = lost  # ty: ignore[invalid-assignment]

    with pytest.raises(DatabaseError, match="Failed to load data for table orders") as raised:
        executor.run()
    # Its own error, not the fetch's of the SQL
    assert isinstance(raised.value.__cause__, duckdb.IOException)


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


@pytest.mark.parametrize("accessor", ["src", ""])
def test_an_error_quoting_a_line_break_is_shown_whole(accessor: str) -> None:
    """Not cut at a value's line break (https://github.com/ottogroup/koality/issues/791)."""
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src; CREATE TABLE src.orders AS SELECT e'x\nLINE 9: y' AS day_text")
    conn.execute("CREATE TABLE orders AS FROM src.orders")
    day = {"d": {"column": "day_text", "value": "2024-01-10", "type": "date"}}
    (result,) = _run(
        conn,
        accessor,
        {"check_type": "CountCheck", "table": "orders", "check_column": "*", "filters": day},
    )
    error = result["DIAGNOSTICS"]["error"]
    # The value as its diagnostics would show it, its line break escaped
    assert '"x\\nLINE 9: y"' in error
    assert "expected format is (YYYY-MM-DD)" in error


def test_a_check_made_in_python_with_a_semicolon_errors() -> None:
    """A configuration rejects it; its second statement's result isn't the check's.

    https://github.com/ottogroup/koality/issues/792
    """
    from koality.checks import FreshnessCheck, NullRatioCheck  # noqa: PLC0415

    conn = duckdb.connect()
    conn.execute("CREATE TABLE orders AS SELECT 1 AS amount, DATE '2024-01-10' AS day")
    column = "amount; CREATE TABLE made AS SELECT 1 AS amount_null_ratio, 2"
    checks = [
        NullRatioCheck(
            database_accessor="",
            database_provider=None,
            table="orders",
            check_column="amount",
            upper_threshold=1,
            filters={"x": {"column": column, "value": 1}},
        ),
        FreshnessCheck(
            database_accessor="",
            database_provider=None,
            table="orders",
            check_column="day",
            unit="days",
            filters={"x": {"column": f"amount = 1 ) ); CREATE TABLE made AS SELECT 1 AS {column}", "value": 1}},
        ),
    ]

    for check in checks:
        assert check(conn)["RESULT"] == "ERROR"

    assert conn.execute("SELECT table_name FROM duckdb_tables()").fetchall() == [("orders",)]


@pytest.mark.parametrize("bindable", [True, False], ids=["bound", "not bindable"])
def test_a_sources_plain_error_in_a_shared_fetch_stops_the_run(bindable: bool) -> None:  # noqa: FBT001
    """At a source in its own SQL, whose extension raises e.g. Snowflake's SQL error as a plain duckdb.Error.

    Its type doesn't tell one check's SQL error from e.g. an outage, which binding each check's fetch would blame on
    those it hits; nor is a check blamed where the source can't bind a query without running it
    (https://github.com/ottogroup/koality/issues/766).
    """
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src; CREATE TABLE src.orders AS SELECT 1 AS id, NULL AS note")
    config = Config.model_validate(
        {
            "name": "tables",
            "database_setup": "",
            "database_accessor": "src",
            "defaults": {"table": "orders", "upper_threshold": 1},
            "check_bundles": [
                {
                    "name": "b",
                    "checks": [
                        {"check_type": "NullRatioCheck", "check_column": "note"},
                        {"check_type": "NullRatioCheck", "check_column": "nope" if bindable else "note"},
                    ],
                },
            ],
        },
    )
    executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)
    backend = executor.backend
    backend.parses_like_duckdb = False  # ty: ignore[invalid-assignment]
    query = backend.query

    def compiled(sql: str) -> duckdb.DuckDBPyRelation:
        if "nope" in sql:
            msg = "SQL compilation error: invalid identifier 'NOPE'"
            raise duckdb.Error(msg)
        return query(sql)

    backend.query = compiled  # ty: ignore[invalid-assignment]
    if not bindable:
        # A binder error of the fetch, then none to bind each check's
        def failing(sql: str) -> duckdb.DuckDBPyRelation:
            msg = f"Binder Error: Referenced column nope not found ({len(sql)})"
            raise duckdb.BinderException(msg)

        def unbindable(sql: str) -> None:
            raise NotImplementedError(sql)

        backend.query = failing  # ty: ignore[invalid-assignment]
        backend.bind = unbindable  # ty: ignore[invalid-assignment]

    with pytest.raises(DatabaseError, match="Failed to load data for table orders"):
        executor.run()


FORMATTED_DAY = {"d": {"column": "day_text", "value": "2024-01-10", "type": "date", "format": "%Y%m%d"}}


def _shared(accessor: str, *checks: dict[str, Any]) -> tuple[CheckExecutor, list[str]]:
    """Return the executor of `checks` of one table, and the queries it will have sent its source."""
    conn = duckdb.connect()
    conn.execute(
        "ATTACH ':memory:' AS src; CREATE TABLE src.raw AS "
        "SELECT range AS id, NULL AS note, '2024-01-10' AS day_text, 'x' AS amount_text FROM range(100); "
        "CREATE VIEW src.orders AS SELECT id, note, day_text, CAST(amount_text AS INT) AS amount FROM src.raw",
    )
    if not accessor:
        conn.execute("CREATE VIEW orders AS FROM src.orders")
    config = Config.model_validate(
        {
            "name": "tables",
            "database_setup": "",
            "database_accessor": accessor,
            "defaults": {"table": "orders", "lower_threshold": 0, "upper_threshold": 1000},
            "check_bundles": [{"name": "b", "checks": list(checks)}],
        },
    )
    executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)
    queries: list[str] = []
    query = executor.backend.query

    def counted(sql: str) -> duckdb.DuckDBPyRelation:
        queries.append(sql)
        return query(sql)

    executor.backend.query = counted  # ty: ignore[invalid-assignment]
    return executor, queries


def _of_id(value: int, **check: Any) -> dict[str, Any]:  # noqa: ANN401
    filters = {"i": {"column": "id", "value": value, "type": "identifier"}}
    return {"check_type": "NullRatioCheck", "check_column": "note", "filters": filters, **check}


@pytest.mark.parametrize("accessor", ["src", ""])
@pytest.mark.parametrize(
    ("failing", "message"),
    [
        (_of_id(1, filters=FORMATTED_DAY), "Could not parse string"),
        # Read by this check only
        (_of_id(1, check_column="amount"), "Could not convert string 'x' to INT32"),
    ],
    ids=["filter value", "column"],
)
def test_a_checks_data_error_in_a_shared_fetch_errors_only_it(
    accessor: str,
    failing: dict[str, Any],
    message: str,
) -> None:
    """With a database_accessor as without, also next to an SQL error (https://github.com/ottogroup/koality/issues/804)."""
    executor, _ = _shared(accessor, _of_id(1), failing, _of_id(2, check_column="nope"), _of_id(3))

    results = executor.run()

    assert [result["RESULT"] for result in results] == ["SUCCESS", "ERROR", "ERROR", "SUCCESS"]
    assert results[0]["VALUE"] == 1
    assert message in str(executor.checks[1].message)
    assert '"nope"' in str(executor.checks[2].message)


def test_a_data_error_of_one_check_of_many_takes_few_fetches() -> None:
    """Their rows are fetched by halves, not check by check (https://github.com/ottogroup/koality/issues/804)."""
    checks = [_of_id(value) for value in range(64)]
    checks[40] = _of_id(40, filters=FORMATTED_DAY)
    executor, queries = _shared("src", *checks)

    results = executor.run()

    assert [index for index, result in enumerate(results) if result["RESULT"] == "ERROR"] == [40]
    # All, two for each halving of 64, and the others'
    assert len(queries) == 1 + 2 * 6 + 1


def test_a_data_error_of_many_checks_takes_at_most_the_most_fetches() -> None:
    """Those not told apart by then have the error, the others don't (https://github.com/ottogroup/koality/issues/804)."""
    failing = [_of_id(value, filters={**_of_id(value)["filters"], **FORMATTED_DAY}) for value in range(50)]
    executor, queries = _shared("src", *(_of_id(value) for value in range(50, 100)), *failing)

    results = executor.run()

    assert [result["RESULT"] for result in results] == ["SUCCESS"] * 50 + ["ERROR"] * 50
    assert len(queries) == 1 + 16 + 1


def test_a_data_error_of_no_check_alone_is_that_of_all() -> None:
    """As DuckDB may read a filter's rows otherwise in another query (https://github.com/ottogroup/koality/issues/804)."""
    executor, _ = _shared(
        "src",
        _of_id(1),
        _of_id(2),
        {"check_type": "CountCheck", "table": "raw", "check_column": "*"},
    )
    query = executor.backend.query

    def together(sql: str) -> duckdb.DuckDBPyRelation:
        if "= 1" in sql and "= 2" in sql:
            msg = "Conversion Error: Could not convert string 'x' to INT32"
            raise duckdb.ConversionException(msg)
        return query(sql)

    executor.backend.query = together  # ty: ignore[invalid-assignment]

    assert [result["RESULT"] for result in executor.run()] == ["ERROR", "ERROR", "SUCCESS"]


def test_a_data_error_at_a_source_in_its_own_sql_isnt_told_apart() -> None:
    """It may bill each fetch, e.g. BigQuery (https://github.com/ottogroup/koality/issues/804)."""
    executor, queries = _shared("src", _of_id(1), _of_id(1, filters=FORMATTED_DAY))
    executor.backend.parses_like_duckdb = False  # ty: ignore[invalid-assignment]

    assert [result["RESULT"] for result in executor.run()] == ["ERROR", "ERROR"]
    assert len(queries) == 1


def test_a_lost_connection_while_telling_a_data_error_apart_stops_the_run() -> None:
    """Not a check's own (https://github.com/ottogroup/koality/issues/804)."""
    executor, queries = _shared("src", _of_id(1), _of_id(1, filters=FORMATTED_DAY))
    query = executor.backend.query

    def lost(sql: str) -> duckdb.DuckDBPyRelation:
        if queries:
            msg = "IO Error: Connection refused"
            raise duckdb.IOException(msg)
        return query(sql)

    executor.backend.query = lost  # ty: ignore[invalid-assignment]

    with pytest.raises(DatabaseError, match="Failed to load data for table orders") as raised:
        executor.run()
    assert isinstance(raised.value.__cause__, duckdb.IOException)
