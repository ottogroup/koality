# Copyright (c) 2026 koality maintainers
"""SumCheck, StddevCheck, QuantileCheck, StringLengthCheck, RangeRatioCheck and DuplicateCheck's composite keys."""

import datetime as dt
import statistics
from typing import Any

import duckdb
import pytest

from koality.checks import DuplicateCheck, MaxCheck, StringLengthCheck
from koality.exceptions import CheckError
from koality.executor import CheckExecutor
from koality.models import Config

pytestmark = pytest.mark.integration

# The checked day (2024-01-10) has x 10, 20, 30 and a NULL; the day before isn't checked
ORDERS = """
CREATE TABLE {p}orders (
    d DATE, x DOUBLE, s VARCHAR, delivered DATE, a INTEGER, b VARCHAR, info STRUCT(shop VARCHAR, line INTEGER)
);
INSERT INTO {p}orders VALUES
    (DATE '2024-01-10', 10, 'ab', DATE '2024-01-11', 1, 'x', {{'shop': 'A', 'line': 1}}),
    (DATE '2024-01-10', 20, 'äöü', DATE '2024-01-12', 1, 'x', {{'shop': 'A', 'line': 1}}),
    (DATE '2024-01-10', 30, 'abcdefgh', DATE '2024-01-20', 1, NULL, {{'shop': 'A', 'line': 2}}),
    (DATE '2024-01-10', NULL, NULL, NULL, 1, NULL, {{'shop': 'B', 'line': 1}}),
    (DATE '2024-01-09', 1000, 'zzzzzzzzzzzzzzzzzzzz', DATE '2024-01-09', 2, 'y', {{'shop': 'C', 'line': 1}});
"""


def _config(accessor: str, *checks: dict[str, Any], defaults: dict[str, Any] | None = None) -> Config:
    return Config.model_validate(
        {
            "name": "statistics",
            "database_setup": "",
            "database_accessor": accessor,
            "defaults": {
                "table": "orders",
                "filters": {"day": {"column": "d", "value": "2024-01-10", "type": "date"}},
                # A check needs a threshold (https://github.com/ottogroup/koality/issues/409); every value here is >= 0
                "lower_threshold": 0,
                **(defaults or {}),
            },
            "check_bundles": [{"name": "b", "checks": list(checks)}],
        },
    )


@pytest.fixture(params=["", "src"], ids=["direct", "fetched"])
def accessor(request: pytest.FixtureRequest) -> str:
    """Run without a database_accessor (the checks read DuckDB), and with one (koality fetches the rows)."""
    return request.param


def _run(accessor: str, *checks: dict[str, Any], defaults: dict[str, Any] | None = None) -> list[dict]:
    conn = duckdb.connect()
    if accessor:
        conn.execute(f"ATTACH ':memory:' AS {accessor}")
    conn.execute(ORDERS.format(p=f"{accessor}." if accessor else ""))
    config = _config(accessor, *checks, defaults=defaults)
    return CheckExecutor(config, duckdb_client=conn, send_alerts=False).run()


@pytest.mark.parametrize(
    ("check", "name", "value"),
    [
        ({"check_type": "SumCheck", "check_column": "x"}, "x_sum", 60),
        ({"check_type": "StddevCheck", "check_column": "x"}, "x_stddev", statistics.stdev([10, 20, 30])),
        ({"check_type": "QuantileCheck", "check_column": "x", "quantile": 0.5}, "x_quantile_0_5", 20),
        # Interpolated between 20 and 30
        ({"check_type": "QuantileCheck", "check_column": "x", "quantile": 0.75}, "x_quantile_0_75", 25),
        ({"check_type": "QuantileCheck", "check_column": "x", "quantile": 1}, "x_quantile_1", 30),
        # In characters, not bytes
        ({"check_type": "StringLengthCheck", "check_column": "s", "aggregate": "min"}, "s_min_length", 2),
        ({"check_type": "StringLengthCheck", "check_column": "s", "aggregate": "max"}, "s_max_length", 8),
        ({"check_type": "StringLengthCheck", "check_column": "s", "aggregate": "avg"}, "s_avg_length", 13 / 3),
        # 10 and 20 of 10, 20, 30 and NULL
        (
            {"check_type": "RangeRatioCheck", "check_column": "x", "min_value": 10, "max_value": 20},
            "x_range_ratio",
            0.5,
        ),
        ({"check_type": "RangeRatioCheck", "check_column": "x", "min_value": 15}, "x_range_ratio", 0.5),
        ({"check_type": "RangeRatioCheck", "check_column": "x", "max_value": 30}, "x_range_ratio", 0.75),
        # Dates, as a YAML date or a text
        (
            {"check_type": "RangeRatioCheck", "check_column": "delivered", "max_value": dt.date(2024, 1, 12)},
            "delivered_range_ratio",
            0.5,
        ),
        (
            {"check_type": "RangeRatioCheck", "check_column": "delivered", "min_value": "2024-01-12"},
            "delivered_range_ratio",
            0.5,
        ),
        # (1, 'x') twice; (1, NULL) twice, whose NULLs compare as equal
        ({"check_type": "DuplicateCheck", "check_columns": ["a", "b"]}, "a_b_duplicates", 2),
        # Struct fields, which the executor fetches flattened
        ({"check_type": "DuplicateCheck", "check_columns": ["info.shop", "info.line"]}, "shop_line_duplicates", 1),
    ],
)
def test_values(accessor: str, check: dict[str, Any], name: str, value: float) -> None:
    """Each check's value on the checked day's rows, without its NULLs (except a range's share and keys)."""
    (result,) = _run(accessor, check)

    assert (result["METRIC_NAME"], result["VALUE"]) == (name, pytest.approx(value))


def test_a_stddev_of_one_value_is_null() -> None:
    """With fewer than two values, the standard deviation is NULL, which fails."""
    (result,) = _run(
        "",
        {"check_type": "StddevCheck", "check_column": "x", "filters": {"x": {"column": "x", "value": 10}}},
    )

    assert (result["VALUE"], result["RESULT"]) == (None, "FAIL")


@pytest.mark.parametrize(
    ("check", "description", "rows"),
    [
        (
            {"check_type": "StringLengthCheck", "check_column": "s", "aggregate": "max", "upper_threshold": 2},
            "Values longer than the upper threshold",
            [{"value": "abcdefgh", "count": 1}, {"value": "äöü", "count": 1}],
        ),
        (
            {"check_type": "StringLengthCheck", "check_column": "s", "aggregate": "min", "lower_threshold": 3},
            "Values shorter than the lower threshold",
            [{"value": "ab", "count": 1}],
        ),
        (
            {
                "check_type": "RangeRatioCheck",
                "check_column": "x",
                "min_value": 10,
                "max_value": 20,
                "lower_threshold": 1,
            },
            "Values outside the range",
            [{"value": None, "count": 1}, {"value": 30, "count": 1}],
        ),
        (
            {"check_type": "DuplicateCheck", "check_columns": ["a", "b"], "upper_threshold": 0},
            "Repeated combinations",
            [{"a": 1, "b": None, "count": 2}, {"a": 1, "b": "x", "count": 2}],
        ),
    ],
)
def test_diagnostics(accessor: str, check: dict[str, Any], description: str, rows: list[dict]) -> None:
    """A failed check lists what made it fail."""
    (result,) = _run(accessor, check)

    assert result["RESULT"] == "FAIL"
    assert result["DIAGNOSTICS"] == {"description": description, "rows": rows}


def test_a_composite_key_replaces_a_default_check_column() -> None:
    """With check_columns, the results' COLUMN lists them, also when the defaults set a check_column."""
    (result,) = _run("", {"check_type": "DuplicateCheck", "check_columns": ["a", "b"]}, defaults={"check_column": "x"})

    assert (result["METRIC_NAME"], result["COLUMN"]) == ("a_b_duplicates", "a, b")


def test_validate_looks_up_the_key_columns() -> None:
    """`koality validate --connect` reports a missing column of a composite key, as its query doesn't bind."""
    conn = duckdb.connect()
    conn.execute(ORDERS.format(p=""))
    config = _config("", {"check_type": "DuplicateCheck", "check_columns": ["a", "nope"]})

    problems = CheckExecutor(config, duckdb_client=conn, send_alerts=False).find_missing_columns()

    assert len(problems) == 1
    assert 'Referenced column "nope" not found' in problems[0]


def test_diagnostics_beside_a_value_column() -> None:
    """A table's own `value` or same-named struct fields don't break or merge the diagnostics' rows."""
    conn = duckdb.connect()
    conn.execute(
        "CREATE TABLE t AS SELECT * FROM (VALUES ('abcdef', 1, {'id': 1}, {'id': 2}),"
        " ('abcdef', 2, {'id': 1}, {'id': 2})) AS t(s, value, l, r)",
    )
    length = StringLengthCheck("", None, "t", "s", aggregate="max", upper_threshold=2, diagnostics=True)
    key = DuplicateCheck("", None, "t", check_columns=["l.id", "r.id"], upper_threshold=0, diagnostics=True)

    assert length(conn)["DIAGNOSTICS"]["rows"] == [{"value": "abcdef", "count": 2}]
    assert key(conn)["DIAGNOSTICS"]["rows"] == [{"l.id": 1, "r.id": 2, "count": 2}]


def test_a_value_that_is_no_number_errors() -> None:
    """The maximum of a date column is a date, which errors the check instead of stopping the run."""
    (result,) = _run("", {"check_type": "MaxCheck", "check_column": "delivered"})

    assert (result["RESULT"], result["VALUE"]) == ("ERROR", None)
    assert "is not a number" in result["DIAGNOSTICS"]["error"]
    # The check's own error: its query ran
    assert result["DIAGNOSTICS"]["description"] == "The check errored"


def test_the_quantile_of_a_date_column_errors() -> None:
    """A quantile is of numbers (as DOUBLEs: https://github.com/ottogroup/koality/issues/664): the query fails."""
    (result,) = _run("", {"check_type": "QuantileCheck", "check_column": "delivered", "quantile": 0.5})

    assert (result["RESULT"], result["VALUE"]) == ("ERROR", None)
    assert result["DIAGNOSTICS"]["description"] == "The check's query failed"


def test_a_value_that_is_no_number_errors_even_if_it_reads_not_found() -> None:
    """The check's own error isn't a missing table, whatever its message says, e.g. a value 'not found'."""
    conn = duckdb.connect()
    conn.execute("CREATE TABLE t AS SELECT {'a': 'not found'} AS s")
    check = MaxCheck("", None, "t", "s", upper_threshold=1)

    result = check(conn)

    assert (result["METRIC_NAME"], result["RESULT"]) == ("s_max", "ERROR")
    assert "errored: the value {'a': 'not found'} is not a number" in str(check.message)


def test_a_check_error_from_an_own_check_errors_the_check() -> None:
    """A check (e.g. an extension's) raising CheckError from its `_check` errors, as its own error."""

    class OwnCheck(MaxCheck):
        def _check(self, duckdb_client: duckdb.DuckDBPyConnection, query: str) -> tuple[list[dict], str | None]:  # noqa: ARG002
            msg = "the table does not exist in my reference"
            raise CheckError(msg)

    conn = duckdb.connect()
    conn.execute("CREATE TABLE t AS SELECT 1 AS x")
    check = OwnCheck("", None, "t", "x", upper_threshold=1, diagnostics=True)

    result = check(conn)

    assert (result["METRIC_NAME"], result["RESULT"], result["VALUE"]) == ("x_max", "ERROR", None)
    assert str(check.message).endswith("Metric x_max errored: the table does not exist in my reference")
    assert result["DIAGNOSTICS"]["description"] == "The check errored"


def test_a_key_column_named_count_keeps_its_values_in_the_diagnostics() -> None:
    """Shown as `count_1`, next to the rows' count (https://github.com/ottogroup/koality/issues/362)."""
    conn = duckdb.connect()
    conn.execute("CREATE TABLE t AS SELECT * FROM (VALUES (9, 'a'), (9, 'a'), (1, 'z'), (1, 'z')) v(count, b)")
    config = Config.model_validate(
        {
            "name": "count_column",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {"table": "t"},
            "check_bundles": [
                {
                    "name": "b",
                    "checks": [{"check_type": "DuplicateCheck", "check_columns": ["count", "b"], "upper_threshold": 0}],
                },
            ],
        },
    )

    (result,) = CheckExecutor(config, duckdb_client=conn, send_alerts=False).run()

    # Equally often repeated combinations ordered by their values, `count` first
    assert result["DIAGNOSTICS"]["rows"] == [{"count_1": 1, "b": "z", "count": 2}, {"count_1": 9, "b": "a", "count": 2}]


def _run_on(accessor: str, setup: str, *checks: dict[str, Any], defaults: dict[str, Any] | None = None) -> list[dict]:
    conn = duckdb.connect()
    if accessor:
        conn.execute(f"ATTACH ':memory:' AS {accessor}")
    conn.execute(setup.format(p=f"{accessor}." if accessor else ""))
    return CheckExecutor(_config(accessor, *checks, defaults=defaults), duckdb_client=conn, send_alerts=False).run()


@pytest.mark.parametrize(
    ("column", "value"),
    [("quantity", 2.5), ("price", 0.175), ("negative", -2.5), ("weight", 2.5)],
)
def test_the_quantile_of_a_decimal_or_float_column_is_interpolated_as_a_double(
    accessor: str,
    column: str,
    value: float,
) -> None:
    """Not cut off at a DECIMAL's scale (2.5, not 2), nor in 32 bits (https://github.com/ottogroup/koality/issues/664)."""
    setup = """
    CREATE TABLE {p}orders (
        d DATE, quantity DECIMAL(10, 0), price DECIMAL(10, 2), negative DECIMAL(10, 0), weight FLOAT
    );
    INSERT INTO {p}orders VALUES ('2024-01-10', 2, 0.10, -2, 2), ('2024-01-10', 3, 0.25, -3, 3);
    """
    check = {"check_type": "QuantileCheck", "check_column": column, "quantile": 0.5, "lower_threshold": -10}

    (result,) = _run_on(accessor, setup, check)

    assert result["VALUE"] == pytest.approx(value, abs=1e-15)


@pytest.mark.parametrize("column_type", ["DECIMAL(10, 2)", "DECIMAL(38, 10)", "HUGEINT", "DOUBLE"])
def test_an_average_is_the_same_at_the_source(column_type: str) -> None:
    """The fetched rows' AVG is of DOUBLEs, as at the source (https://github.com/ottogroup/koality/issues/666)."""
    values = "(1), (2), (4)" if column_type == "HUGEINT" else "(0.10), (0.20), (0.30)"
    setup = f"""
    CREATE TABLE {{p}}orders AS
    SELECT DATE '2024-01-10' AS d, CAST(v AS {column_type}) AS price FROM (VALUES {values}) t(v);
    """  # noqa: S608
    check = {"check_type": "AverageCheck", "check_column": "price"}

    (fetched,) = _run_on("src", setup, check)
    (at_source,) = _run_on("src", setup, check, defaults={"aggregate_at_source": True})

    assert fetched["VALUE"] == at_source["VALUE"]


@pytest.mark.parametrize(
    ("accessor", "at_source"),
    [("", False), ("src", False), ("src", True)],
    ids=["direct", "fetched", "aggregated"],
)
@pytest.mark.parametrize(
    ("value", "type_"),
    [
        ("[1, 2, 3]", "INTEGER[]"),
        ("'0101'::BIT", "BIT"),
        ("5::VARIANT", "VARIANT"),
        ("5", "INTEGER"),
        ("DATE '2024-01-10'", "DATE"),
    ],
)
def test_the_length_of_a_column_that_isnt_text_is_an_error(
    accessor: str,
    at_source: bool,  # noqa: FBT001
    value: str,
    type_: str,
) -> None:
    """Not a LIST's number of elements, nor a BIT's of bits (https://github.com/ottogroup/koality/issues/868)."""
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    table = "src.t" if accessor else "t"
    conn.execute(f"CREATE TABLE {table} AS SELECT {value} AS x, 'ä'::ENUM('ä') AS e")
    check = {"check_type": "StringLengthCheck", "table": "t", "aggregate": "max", "upper_threshold": 100}
    config = Config.model_validate(
        {
            "name": "length",
            "database_setup": "",
            "database_accessor": accessor,
            "defaults": {"aggregate_at_source": at_source},
            "check_bundles": [
                {
                    "name": "b",
                    "checks": [
                        {**check, "check_column": "x"},
                        {**check, "check_column": "x", "cast": "VARCHAR", "metric_name": "text"},
                        {**check, "check_column": "e"},
                    ],
                },
            ],
        },
    )
    executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)
    expected = f"x is {type_}, not text, whose length is checked: set `cast: VARCHAR`"

    (problem,) = executor.find_missing_columns()
    results = executor.run()

    assert expected in problem
    assert expected in str(executor.checks[0].message)
    assert [result["RESULT"] for result in results] == ["ERROR", "SUCCESS", "SUCCESS"]
    assert results[2]["VALUE"] == 1
