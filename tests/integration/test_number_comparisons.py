# Copyright (c) 2026 koality maintainers
"""Columns compared with numbers, which DuckDB would round to the number's type.

https://github.com/ottogroup/koality/issues/838
"""

from typing import Any

import duckdb
import pytest

from koality.backends import DuckDBBackend
from koality.checks import IqrOutlierCheck, RangeRatioCheck
from koality.exceptions import DatabaseError
from koality.executor import CheckExecutor
from koality.explain import explain
from koality.models import Config
from koality.utils import BoundTypes

pytestmark = pytest.mark.integration

#: A number (n, as a DECIMAL) also as JSON, text, an ENUM, a DOUBLE and the JSON field of a struct
ROWS = """CREATE TABLE {table} AS SELECT DATE '2024-01-10' AS d, x::DECIMAL(6, 2) AS n, x::JSON AS j, x AS t,
    x::ENUM('9', '10', '10.4', '10.54', '1000') AS e, x::DOUBLE AS f, {{'j': x::JSON}} AS s
    FROM (VALUES ('9'), ('10'), ('10.4'), ('10.54'), ('1000')) v(x)"""
DAY = {"d": {"column": "d", "value": "2024-01-10", "type": "date"}}
#: How the checks read the table: without and with a database_accessor, and computed at the source
READS = pytest.mark.parametrize(
    ("accessor", "at_source"),
    [("", False), ("src", False), ("src", True)],
    ids=["direct", "fetched", "aggregated"],
)


def _executor(accessor: str, *checks: dict[str, Any], at_source: bool = False, rows: str = ROWS) -> CheckExecutor:
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    conn.execute(rows.format(table="src.t" if accessor else "t"))
    config = Config.model_validate(
        {
            "name": "numbers",
            "database_setup": "",
            "database_accessor": accessor,
            "defaults": {"aggregate_at_source": at_source, "filters": DAY},
            "check_bundles": [{"name": "b", "checks": [{"lower_threshold": 0, **check} for check in checks]}],
        },
    )
    return CheckExecutor(config, duckdb_client=conn, send_alerts=False)


def _values(executor: CheckExecutor) -> list[Any]:
    assert executor.find_missing_columns() == []
    results = executor.run()
    return [
        check.message if row["RESULT"] == "ERROR" else row["VALUE"]
        for row, check in zip(results, executor.checks, strict=True)
    ]


@READS
@pytest.mark.parametrize(
    ("bounds", "share"),
    [
        ({"max_value": 10}, 0.4),
        ({"min_value": 10, "max_value": 11}, 0.6),
        ({"min_value": 10.5}, 0.4),
        # Rounded to a DECIMAL(3,1), 10.54 is 10.5
        ({"max_value": 10.5}, 0.6),
        ({"max_value": 1e1}, 0.4),
        # Each bound is compared on its own: DuckDB compares the column with one with an exponent as a DOUBLE
        ({"min_value": 1e-05, "max_value": 10}, 0.4),
        # DuckDB can't convert 1000 to its DECIMAL(3,1)
        ({"min_value": 10.4, "max_value": 2**60}, 0.6),
    ],
)
def test_a_json_column_s_numbers_are_within_a_range_as_they_are(
    accessor: str,
    at_source: bool,  # noqa: FBT001
    bounds: dict[str, Any],
    share: float,
) -> None:
    """As a column of numbers' are, without a `cast`; so is a struct's JSON field."""
    columns = ("n", "f", "j", "s.j")
    checks = [{"check_type": "RangeRatioCheck", "table": "t", "check_column": column, **bounds} for column in columns]

    assert _values(_executor(accessor, *checks, at_source=at_source)) == pytest.approx([share] * len(columns))


@READS
def test_text_is_not_within_a_range_of_numbers(accessor: str, at_source: bool) -> None:  # noqa: FBT001
    """Its check is DuckDB's error, as before."""
    executor = _executor(
        accessor,
        *(
            {"check_type": "RangeRatioCheck", "table": "t", "check_column": column, "max_value": 10}
            for column in ("t", "e")
        ),
        at_source=at_source,
    )

    assert [row["RESULT"] for row in executor.run()] == ["ERROR", "ERROR"]
    assert all("Cannot compare values of type" in str(check.message) for check in executor.checks)


@READS
def test_a_failed_range_lists_the_values_outside_it(accessor: str, at_source: bool) -> None:  # noqa: FBT001
    """Its diagnostics and failing rows' keys are those of its value."""
    check = {
        "check_type": "RangeRatioCheck",
        "table": "t",
        "check_column": "j",
        "max_value": 10,
        "lower_threshold": 1,
        "diagnostics": {"key_columns": ["n"]},
    }
    executor = _executor(accessor, check, at_source=at_source)

    executor.run()

    diagnostics = executor.checks[0].diagnostics or {}
    assert sorted(row["value"] for row in diagnostics["rows"]) == ["10.4", "10.54", "1000"]
    assert [float(key["n"]) for key in diagnostics["keys"]] == [10.4, 10.54, 1000]


@READS
@pytest.mark.parametrize(
    ("operator", "value", "count"),
    [
        ("=", 10, 1),
        ("=", 10.5, 0),
        ("=", 10.4, 1),
        ("!=", 10, 4),
        ("IN", [10, 11], 1),
        ("IN", [10, 10.5, 1000], 2),
        # Compared as DECIMALs: a DOUBLE doesn't tell the long number from the next
        ("IN", [10, 2**60], 1),
        ("NOT IN", [10], 4),
        # A quoted number among numbers is one
        ("IN", ["10", 9], 2),
    ],
)
def test_a_filter_compares_numbers_as_they_are(
    accessor: str,
    at_source: bool,  # noqa: FBT001
    operator: str,
    value: Any,  # noqa: ANN401
    count: int,
) -> None:
    """Of a JSON, text or ENUM column as of one of numbers."""
    columns = ("n", "f", "j", "t", "e", "s.j")
    checks = [
        {
            "check_type": "CountCheck",
            "table": "t",
            "check_column": "*",
            "metric_name": f"of_{column.replace('.', '_')}",
            "missing_data": "pass",
            "filters": {"x": {"column": column, "operator": operator, "value": value}},
        }
        for column in columns
    ]

    assert _values(_executor(accessor, *checks, at_source=at_source)) == [count] * len(columns)


@READS
@pytest.mark.parametrize(("operator", "count"), [("<", 1), ("<=", 2), (">", 3), (">=", 4)])
def test_a_filter_orders_a_json_column_s_numbers_as_they_are(
    accessor: str,
    at_source: bool,  # noqa: FBT001
    operator: str,
    count: int,
) -> None:
    """10.4 is above 10."""
    checks = [
        {
            "check_type": "CountCheck",
            "table": "t",
            "check_column": "*",
            "metric_name": f"of_{column}",
            "filters": {"x": {"column": column, "operator": operator, "value": 10}},
        }
        for column in ("n", "j")
    ]

    assert _values(_executor(accessor, *checks, at_source=at_source)) == [count, count]


@READS
def test_an_identifier_s_value_per_result_selects_its_own_rows(accessor: str, at_source: bool) -> None:  # noqa: FBT001
    """With `each`, of a text column: 10.4 is no row of 10."""
    check = {
        "check_type": "CountCheck",
        "table": "t",
        "check_column": "*",
        "filters": {"x": {"column": "t", "value": [9, 10, 1000], "type": "identifier", "each": True}},
    }

    assert _values(_executor(accessor, check, at_source=at_source)) == [1, 1, 1]


@READS
def test_a_set_s_numbers_are_compared_as_they_are(accessor: str, at_source: bool) -> None:  # noqa: FBT001
    """Of a JSON column as of one of numbers, in both directions."""
    checks = [
        {
            "check_type": "ValueSetCheck",
            "table": "t",
            "check_column": column,
            "direction": direction,
            "value_set": [10, 11, 10.5],
            "lower_threshold": 1,
        }
        for direction in ("values_in_set", "set_in_values")
        for column in ("n", "j")
    ]
    executor = _executor(accessor, *checks, at_source=at_source)

    assert _values(executor) == pytest.approx([0.2, 0.2, 1 / 3, 1 / 3])
    listed = [{str(row["value"]) for row in (check.diagnostics or {})["rows"]} for check in executor.checks]
    assert listed[1] == {"9", "10.4", "10.54", "1000"}
    assert listed[2] == listed[3]


@READS
def test_a_set_s_values_are_found_each_on_its_own(accessor: str, at_source: bool) -> None:  # noqa: FBT001
    """Also next to a number with an exponent, with which DuckDB compares the column as a DOUBLE."""
    checks = [
        {
            "check_type": "ValueSetCheck",
            "table": "t",
            "check_column": column,
            "direction": "set_in_values",
            "value_set": [11, 1e20],
        }
        for column in ("n", "j")
    ]

    assert _values(_executor(accessor, *checks, at_source=at_source)) == [0, 0]


@READS
def test_long_ids_are_compared_exactly(accessor: str, at_source: bool) -> None:  # noqa: FBT001
    """As before: a DOUBLE holds 9007199254740993 as ...992; text with a leading zero or of a HUGEINT's size too."""
    rows = """CREATE TABLE {table} AS SELECT DATE '2024-01-10' AS d, x AS t, x::JSON AS j, lpad(x, 40, '0') AS z
        FROM (VALUES ('9007199254740992'), ('9007199254740993'), ('170141183460469231731687303715884105727')) v(x)"""
    checks = [
        {
            "check_type": "CountCheck",
            "table": "t",
            "check_column": "*",
            "metric_name": f"of_{column}_{index}",
            "filters": {"x": {"column": column, "value": value}},
        }
        for column in ("t", "z", "j")
        for index, value in enumerate((2**127 - 1,))
    ]
    assert _values(_executor(accessor, *checks, at_source=at_source, rows=rows)) == [1, 1, 1]
    rows = rows.replace(", ('170141183460469231731687303715884105727')", "")
    for check in checks:
        check["filters"]["x"]["value"] = 2**53 + 1
    assert _values(_executor(accessor, *checks, at_source=at_source, rows=rows)) == [1, 1, 1]


@pytest.mark.parametrize("accessor", ["", "src"])
def test_a_source_query_and_a_two_table_check_filter_numbers_as_they_are(accessor: str) -> None:
    """Their queries are written apart from the others'."""
    number = {"x": {"column": "j", "value": 10}}
    day = {"column": "day", "type": "date", "value": "2024-01-10"}
    rows = """CREATE TABLE {table} AS SELECT DATE '2024-01-10' - i::INT AS day, j::JSON AS j, 1 AS one, d
        FROM (VALUES (0, '10.4', DATE '2024-01-10'), (1, '10', DATE '2024-01-09')) v(i, j, d)"""
    checks: list[dict[str, Any]] = [
        {
            "check_type": "FreshnessCheck",
            "table": "t",
            "check_column": "d",
            "unit": "days",
            "reference": "date",
            "filters": {"d": day, **number},
        },
        {"check_type": "DateGapCheck", "table": "t", "window_days": 2, "filters": {"d": day, **number}},
        {
            "check_type": "ReconciliationCheck",
            "name": "rows",
            "left_table": "t",
            "right_table": "t",
            "aggregate": "COUNT(*)",
            "difference": "absolute",
            "filters_left": number,
            "filters_right": {"x": {"column": "j", "value": 10.4}},
            "drop_filters": ["d"],
        },
    ]
    executor = _executor(accessor, *checks, rows=rows)

    # The latest day of 10 is the day before, of two days only that one has it, and either number has one row
    assert _values(executor) == [2, 1, 0]


@pytest.mark.parametrize("accessor", ["", "src"])
def test_each_table_s_filters_compare_numbers_as_they_are(accessor: str) -> None:
    """Also where the two tables' columns are of other types, and only the right one's is text."""
    sides = [("t", "u"), ("u", "t")]
    checks = [
        {
            "check_type": "ReconciliationCheck",
            "name": f"rows_of_{left}_{right}",
            "left_table": left,
            "right_table": right,
            "aggregate": "COUNT(*)",
            "difference": "absolute",
            "filters_left": {"x": {"column": "v", "value": 10}},
            "filters_right": {"x": {"column": "v", "value": 10}},
        }
        for left, right in sides
    ]
    # Every row of both is staged
    checks += [{"check_type": "CountCheck", "table": table, "check_column": "*"} for table, _ in sides]
    rows = "CREATE TABLE {table} AS SELECT DATE '2024-01-10' AS d, unnest(['10', '10.4']) AS v"
    executor = _executor(accessor, *checks, rows=rows)
    catalog = f"{accessor}." if accessor else ""
    executor.duckdb_client.execute(f"CREATE TABLE {catalog}u AS SELECT d, v::DECIMAL(4, 1) AS v FROM {catalog}t")  # noqa: S608

    assert _values(executor) == [0, 0, 2, 2]


@READS
def test_text_an_integer_type_reads_is_still_a_number(accessor: str, at_source: bool) -> None:  # noqa: FBT001
    """E.g. hexadecimal text, which no DOUBLE is read from; text that isn't a number is an error."""
    rows = """CREATE TABLE {table} AS SELECT DATE '2024-01-10' AS d, t, to_json(t) AS j, 'a' AS a
        FROM (VALUES ('10'), ('0x0A'), ('10.4'), (NULL)) v(t)"""
    checks = [
        {
            "check_type": "CountCheck",
            "table": "t",
            "check_column": "*",
            "metric_name": f"of_{column}_{index}",
            "filters": {"x": {"column": column, "operator": "IN", "value": value}},
        }
        for index, (column, value) in enumerate([("t", [10]), ("t", [10, 2**60]), ("j", [10])])
    ]

    assert _values(_executor(accessor, *checks, at_source=at_source, rows=rows)) == [2, 2, 2]

    checks[0]["filters"]["x"]["column"] = "a"
    (result,) = _executor(accessor, checks[0], at_source=at_source, rows=rows).run()
    assert result["RESULT"] == "ERROR"


def test_a_later_run_compares_a_column_by_its_type_then() -> None:
    """An executor may run again after the table was created anew."""
    check = {
        "check_type": "CountCheck",
        "table": "t",
        "check_column": "*",
        "filters": {"x": {"column": "v", "value": 10}},
    }
    rows = "CREATE OR REPLACE TABLE {table} AS SELECT DATE '2024-01-10' AS d, 10 AS v"
    executor = _executor("src", check, at_source=True, rows=rows)
    executor.run()
    executor.duckdb_client.execute(rows.format(table="src.t").replace("10 AS v", "unnest(['10', '10.4']) AS v"))

    assert _values(executor) == [1]


def test_a_backend_sending_its_sql_elsewhere_compares_as_configured() -> None:
    """DuckDB's types of the columns aren't that engine's."""

    class Passthrough(DuckDBBackend):
        parses_like_duckdb = False

    conn = duckdb.connect()
    conn.execute(ROWS.format(table="t"))

    assert DuckDBBackend(conn, "", None).for_table("t").type_of("t") == "VARCHAR"
    assert Passthrough(conn, "", None).for_table("t").type_of("t") is None


def test_rows_filtered_again_in_duckdb_are_compared_as_they_are(monkeypatch: pytest.MonkeyPatch) -> None:
    """Where a source applies no filter as DuckDB does, the queries sent to it are computed on its rows in DuckDB."""
    monkeypatch.setattr(DuckDBBackend, "filter_at_source", lambda *_: "none")
    number = {"x": {"column": "j", "value": 10}}
    checks = [
        {"check_type": "CountCheck", "table": "t", "check_column": "*", "filters": number},
        {"check_type": "DateGapCheck", "table": "t", "window_days": 1, "min_rows": 2, "filters": number},
        {
            "check_type": "ReconciliationCheck",
            "name": "rows",
            "left_table": "t",
            "right_table": "t",
            "right_accessor": "other",
            "aggregate": "COUNT(*)",
            "difference": "absolute",
            "filters_right": number,
        },
    ]
    executor = _executor("src", *checks)
    executor.duckdb_client.execute("ATTACH ':memory:' AS other; CREATE TABLE other.t AS FROM src.t")

    assert _values(executor) == [1, 1, -4]


@pytest.mark.parametrize("type_", ["VARCHAR", "JSON"])
@pytest.mark.parametrize("column", ["x", "s.x"])
def test_an_outlier_of_text_is_listed(type_: str, column: str) -> None:
    """Its numbers are compared and ordered as the check's value is (https://github.com/ottogroup/koality/issues/839)."""
    conn = duckdb.connect()
    conn.execute(
        "CREATE TABLE t AS SELECT DATE '2024-01-01' + least(i, 19)::INT AS d, "  # noqa: S608
        f"(CASE i WHEN 19 THEN '100' WHEN 20 THEN '20' WHEN 21 THEN '3' ELSE i % 5 END)::{type_} AS x, {{'x': x}} AS s "
        "FROM range(22) r(i)",
    )
    day = {"d": {"column": "d", "value": "2024-01-20", "type": "date"}}
    check = IqrOutlierCheck("", None, column, "t", 15, "both", 1.5, min_history=5, filters=day)

    assert check(conn)["VALUE"] == 100
    assert (check.diagnostics or {})["rows"] == [{"value": "20", "count": 1}, {"value": "100", "count": 1}]


class _Failing:
    """A connection whose lookups of a column's type fail with an error, as of a lost connection."""

    def __init__(self, conn: duckdb.DuckDBPyConnection, error: duckdb.Error) -> None:
        self.conn, self.error = conn, error

    def query(self, sql: str) -> duckdb.DuckDBPyRelation:
        if sql.startswith("DESCRIBE"):
            raise self.error
        return self.conn.query(sql)


def test_a_type_that_cant_be_looked_up_is_an_error_not_rounded() -> None:
    """A lookup's passing failure would give a wrong value."""
    conn = duckdb.connect()
    conn.execute(ROWS.format(table="t"))
    failing: Any = _Failing(conn, duckdb.IOException("IO Error: Connection refused"))
    check = RangeRatioCheck("", None, "t", "j", max_value=10)

    assert check.check(failing)["RESULT"] == "ERROR"
    assert "Connection refused" in str(check.message)
    with pytest.raises(DatabaseError, match="Error while executing data check query on t"):
        check(failing)
    failing.error = duckdb.InterruptException("INTERRUPT Error: Interrupted!")
    with pytest.raises(duckdb.InterruptException):
        check.check(failing)


class _LostTypes(BoundTypes):
    """The types of a source's columns, which a lost connection can't look up."""

    def type_of(self, column: str, table_ref: str) -> str | None:
        msg = f"IO Error: Connection refused ({column} of {table_ref})"
        raise duckdb.IOException(msg)


def test_a_source_s_type_that_cant_be_looked_up_stops_the_run(monkeypatch: pytest.MonkeyPatch) -> None:
    """As its rows' fetch that can't read the table does; a value isn't computed there, but on its rows."""
    monkeypatch.setattr("koality.backends.duckdb_catalog.BoundTypes", _LostTypes)
    in_range = {"check_type": "RangeRatioCheck", "table": "t", "check_column": "j", "max_value": 10}
    of_number = {
        "check_type": "CountCheck",
        "table": "t",
        "check_column": "*",
        "filters": {"x": {"column": "t", "value": 10}},
    }

    assert _values(_executor("src", in_range, at_source=True)) == pytest.approx([0.4])
    with pytest.raises(DatabaseError) as raised:
        _executor("src", of_number, at_source=True).run()
    assert "Connection refused" in str(raised.value.__cause__)


def test_diagnostics_whose_types_cant_be_looked_up_are_left_out(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Of a check computed at the source, which has its value: the run goes on."""
    check = {"check_type": "RangeRatioCheck", "table": "t", "check_column": "j", "max_value": 10, "lower_threshold": 1}
    executor = _executor("src", check, at_source=True)
    read = RangeRatioCheck.read_column_types

    def lost(check: RangeRatioCheck, client: duckdb.DuckDBPyConnection) -> None:
        if check.value_known:  # ty: ignore[unresolved-attribute]
            msg = "IO Error: Connection refused"
            raise duckdb.IOException(msg)
        read(check, client)

    monkeypatch.setattr(RangeRatioCheck, "read_column_types", lost)
    monkeypatch.setattr(RangeRatioCheck, "value_known", property(lambda check: check.status == "FAIL"), raising=False)

    (result,) = executor.run()

    assert (result["RESULT"], result["VALUE"]) == ("FAIL", pytest.approx(0.4))
    assert "DIAGNOSTICS" not in result
    assert "Could not read the diagnostics of j_range_ratio" in caplog.text


def test_a_local_table_named_as_one_in_another_database_isnt_read(monkeypatch: pytest.MonkeyPatch) -> None:
    """Its lookup could fail, e.g. of a view over a file that's gone, or find another type."""
    looked_up: list[str] = []
    monkeypatch.setattr("koality.checks.bound_type", lambda _client, _column, table: looked_up.append(table))
    executor = _executor(
        "",
        {
            "check_type": "ReconciliationCheck",
            "name": "rows",
            "left_table": "t",
            "right_table": "orders",
            "right_accessor": "src",
            "aggregate": "COUNT(*)",
            "difference": "absolute",
            "filters_right": {"x": {"column": "j", "value": 10}},
        },
    )
    executor.duckdb_client.execute("CREATE TABLE src.orders AS FROM t; CREATE VIEW orders AS FROM t")

    assert _values(executor) == [-4]
    # The local left table's date column's, not that of the local right table's namesake
    assert "orders" not in str(looked_up)


@pytest.mark.parametrize("accessor", ["", "src"])
def test_explain_shows_the_comparison_a_run_makes(accessor: str) -> None:
    """With `--connect`; also of a struct's field, which is fetched under another name."""
    checks = [
        {
            "check_type": "RangeRatioCheck",
            "table": "t",
            "check_column": "s.j",
            "max_value": 10,
            "filters": {"x": {"column": "t", "value": [9, 10], "operator": "IN"}, "n": {"column": "n", "value": 10}},
        },
        {"check_type": "RangeRatioCheck", "table": "t", "check_column": "t", "cast": "DOUBLE", "max_value": 10},
    ]
    executor = _executor(accessor, *checks)

    executor.run()
    explained = explain(executor.config, executor)["checks"]

    for entry, check in zip(explained, executor.checks, strict=True):
        # But for the staged table's name
        for part in (check.in_range(), *check._where(check.filters).split("\nAND\n")):  # noqa: SLF001
            assert " ".join(part.removeprefix("WHERE").split()) in " ".join(entry["query"].split())
    assert explained[0]["query"].count("TRY_CAST") == 2
    assert explained[1]["query"].count("TRY_CAST") == 1


def test_explain_of_a_table_that_cant_be_read_says_so(monkeypatch: pytest.MonkeyPatch) -> None:
    """In its plan; the type of its column isn't known then."""
    monkeypatch.setattr("koality.backends.duckdb_catalog.BoundTypes", _LostTypes)
    filters = {"x": {"column": "t", "value": 10}}
    executor = _executor("src", {"check_type": "CountCheck", "table": "t", "check_column": "*", "filters": filters})

    explained = explain(executor.config, executor)

    assert "t = 10" in explained["checks"][0]["query"]
    assert "Connection refused" in explained["fetch_queries"][0]["plan_error"]


def test_a_column_s_second_statement_isnt_run_to_find_its_type() -> None:
    """Of a check made in Python (https://github.com/ottogroup/koality/issues/792)."""
    conn = duckdb.connect()
    conn.execute(ROWS.format(table="t"))
    column = "n) FROM t; DROP TABLE t; SELECT (1"

    RangeRatioCheck("", None, "t", column, max_value=10, filters={"x": {"column": column, "value": 10}})(conn)

    assert conn.execute("SELECT COUNT(*) FROM t").fetchall() == [(5,)]


def test_a_number_column_s_query_is_as_configured() -> None:
    """Only a column DuckDB would round is converted."""
    conn = duckdb.connect()
    conn.execute(ROWS.format(table="t"))
    filters = {"x": {"column": "n", "value": 10}, "t": {"column": "t", "value": "10"}}
    check = RangeRatioCheck("", None, "t", "n", max_value=10, filters=filters)

    check(conn)

    assert "CAST" not in check.query
