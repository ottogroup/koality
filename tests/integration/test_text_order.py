# Copyright (c) 2026 koality maintainers
"""Checks of a text column's order, which isn't that of the numbers it holds.

https://github.com/ottogroup/koality/issues/837
"""

from typing import Any, cast

import duckdb
import pytest

from koality.backends import DuckDBBackend
from koality.executor import CheckExecutor
from koality.models import Config

pytestmark = pytest.mark.integration

#: As text, the largest value is '9' and the smallest '10'
ROWS = """CREATE TABLE {table} AS SELECT DATE '2024-01-10' - day::INT AS d, x, x::DOUBLE AS n,
    x::ENUM('9', '10', '100') AS e, x::JSON AS j,
    x::BIGNUM AS big, CAST(DATE '2024-01-10' - x::INT AS VARCHAR) AS iso, (x::INT + 1000)::VARCHAR AS code
    FROM (VALUES ('9'), ('10'), ('100')) v(x), range(3) days(day)"""
DAY = {"d": {"column": "d", "value": "2024-01-10", "type": "date"}}
#: How the checks read the table: without and with a database_accessor, and computed at the source
READS = pytest.mark.parametrize(
    ("accessor", "at_source"),
    [("", False), ("src", False), ("src", True)],
    ids=["direct", "fetched", "aggregated"],
)


def _executor(accessor: str, *checks: dict[str, Any], at_source: bool = False) -> CheckExecutor:
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src; ATTACH ':memory:' AS other")
    for table in ("src.t" if accessor else "t", "other.t"):
        conn.execute(ROWS.format(table=table))
    config = Config.model_validate(
        {
            "name": "text-order",
            "database_setup": "",
            "database_accessor": accessor,
            "defaults": {"aggregate_at_source": at_source},
            "check_bundles": [{"name": "b", "checks": list(checks)}],
        },
    )
    return CheckExecutor(config, duckdb_client=conn, send_alerts=False)


def _of(check_type: str, column: str, **options: Any) -> dict[str, Any]:  # noqa: ANN401
    return {
        "check_type": check_type,
        "table": "t",
        "check_column": column,
        "filters": DAY,
        "upper_threshold": 50,
        **options,
    }


@READS
@pytest.mark.parametrize("check_type", ["MaxCheck", "MinCheck"])
@pytest.mark.parametrize(("column", "type_"), [("x", "VARCHAR"), ("e", "ENUM('9', '10', '100')"), ("j", "JSON")])
def test_the_largest_or_smallest_text_is_an_error_naming_the_cast(
    accessor: str,
    at_source: bool,  # noqa: FBT001
    check_type: str,
    column: str,
    type_: str,
) -> None:
    """Not its value, which passes though 100 is above the threshold; `validate --connect` reports it too."""
    executor = _executor(accessor, _of(check_type, column), at_source=at_source)

    (problem,) = executor.find_missing_columns()
    (result,) = executor.run()

    expected = f"{column} is {type_}, text, whose values aren't in the order of the numbers they hold"
    assert (result["RESULT"], result["VALUE"]) == ("ERROR", None)
    assert expected in str(executor.checks[0].message)
    assert "set `cast: DOUBLE` on the check" in str(executor.checks[0].message)
    assert expected in problem


@READS
@pytest.mark.parametrize(
    ("check", "value"),
    [
        (_of("MaxCheck", "x", cast="DOUBLE"), 100),
        (_of("MinCheck", "x", cast="DOUBLE"), 9),
        (_of("MaxCheck", "n"), 100),
        # A number Python gets as text
        (_of("MaxCheck", "big"), 100),
        (_of("RelChangeCheck", "n", aggregate="max", rolling_days=2), 0),
        (_of("RelChangeCheck", "x", aggregate="max", rolling_days=2, cast="DOUBLE"), 0),
        (_of("RelChangeCheck", "x", aggregate="distinct_count", rolling_days=2), 0),
    ],
)
def test_numbers_are_compared_as_before(
    accessor: str,
    at_source: bool,  # noqa: FBT001
    check: dict[str, Any],
    value: float,
) -> None:
    """Also those a `cast` makes of text."""
    executor = _executor(accessor, check, at_source=at_source)

    assert executor.find_missing_columns() == []
    (result,) = executor.run()

    assert result["VALUE"] == value


def test_a_metric_named_like_a_keyword_is_an_error_too() -> None:
    """Its name is the value's column."""
    executor = _executor("", _of("MaxCheck", "x", metric_name="end"), _of("MaxCheck", "n", metric_name="true"))

    text, number = executor.run()

    assert (text["RESULT"], number["VALUE"]) == ("ERROR", 100)


def test_a_cast_to_text_is_an_error_too() -> None:
    """The type the check reads is its cast's."""
    executor = _executor("", _of("MaxCheck", "n", cast="VARCHAR"))

    (result,) = executor.run()

    assert result["RESULT"] == "ERROR"
    assert "n cast to VARCHAR, text" in str(executor.checks[0].message)


def test_the_largest_blob_is_no_number() -> None:
    """Its bytes, which Python's float() reads as text, e.g. of a SQLite column without a type."""
    executor = _executor("", _of("MaxCheck", "x"))
    executor.duckdb_client.execute("CREATE OR REPLACE TABLE t AS SELECT DATE '2024-01-10' AS d, '9'::BLOB AS x")

    (result,) = executor.run()

    assert result["RESULT"] == "ERROR"
    assert "x is a BLOB, whose bytes" in str(executor.checks[0].message)


@pytest.mark.parametrize("accessor", ["", "src"])
@pytest.mark.parametrize("aggregate", ["min", "max"])
def test_a_text_s_extreme_of_a_day_isnt_compared_with_the_days_before(accessor: str, aggregate: str) -> None:
    """A RelChangeCheck's `min` and `max`, which would cast the text they found."""
    executor = _executor(accessor, _of("RelChangeCheck", "x", aggregate=aggregate, rolling_days=2))

    (problem,) = executor.find_missing_columns()
    (result,) = executor.run()

    assert result["RESULT"] == "ERROR"
    assert "x is VARCHAR, text" in str(executor.checks[0].message)
    assert "x is VARCHAR, text" in problem


@pytest.mark.parametrize("accessor", ["", "src"])
@pytest.mark.parametrize(
    ("column", "options", "errors"),
    [
        ("x", {}, True),
        ("x", {"cast": "DOUBLE"}, False),
        ("n", {}, False),
        # In the order of their text: ISO dates, numbers of one length
        ("iso", {}, False),
        ("code", {}, False),
        # In its own order
        ("e", {}, False),
        # PSI's categories have no order
        ("x", {"method": "psi"}, False),
    ],
)
def test_a_ks_statistic_of_numbers_in_another_order_as_text_is_an_error(
    accessor: str,
    column: str,
    options: dict[str, Any],
    errors: bool,  # noqa: FBT001
) -> None:
    """A DriftCheck's cumulative shares are over the values' order, which a text's can be."""
    executor = _executor(accessor, _of("DriftCheck", column, **{"reference_days": 2, "method": "ks", **options}))

    (result,) = executor.run()

    assert (result["RESULT"], result["VALUE"]) == (("ERROR", None) if errors else ("SUCCESS", 0))
    if errors:
        assert "x is VARCHAR, text" in str(executor.checks[0].message)


def _reconciled(aggregate: str, **options: Any) -> dict[str, Any]:  # noqa: ANN401
    return {
        "check_type": "ReconciliationCheck",
        "name": "m",
        "left_table": "t",
        "right_table": "t",
        "aggregate": "MAX(n)",
        "aggregate_right": aggregate,
        "difference": "absolute",
        "lower_threshold": -1000,
        **options,
    }


@pytest.mark.parametrize("options", [{}, {"right_accessor": "other"}], ids=["same", "another database"])
@pytest.mark.parametrize("accessor", ["", "src"])
@pytest.mark.parametrize(
    "aggregate",
    [
        "MAX(x)",
        "min({column:x}) -- the smallest",
        "CAST(MAX(x) AS DECIMAL(10, 2))",
        "COALESCE(MAX(DISTINCT x) FILTER (WHERE x <> ''), '0')::DOUBLE",
        "MAX(n) - MIN(x)::INT",
        "IFNULL(MAX(x), '0')::DOUBLE",
        "NULLIF((MAX(x)), '')::DOUBLE",
    ],
)
def test_a_reconciled_extreme_of_text_is_an_error(accessor: str, options: dict[str, Any], aggregate: str) -> None:
    """Of a side's aggregate that reads it as a number, also where its own database computes it."""
    executor = _executor(accessor, _reconciled(aggregate, **options))

    problems = executor.find_missing_columns()
    (result,) = executor.run()

    assert result["RESULT"] == "ERROR"
    assert "which is VARCHAR, text" in str(executor.checks[0].message)
    assert "cast it in the aggregate" in str(executor.checks[0].message)
    assert len(problems) == 1


@pytest.mark.parametrize("options", [{}, {"right_accessor": "other"}], ids=["same", "another database"])
@pytest.mark.parametrize(
    ("aggregate", "value"),
    [
        ("MAX(x::DOUBLE)", 0),
        ("MAX(CAST(x AS INT))", 0),
        ("MAX(n)", 0),
        # Its text is in the order it's used in
        ("length(MAX(x))", -99),
        ("year(MAX(iso)::DATE)", 1924),
        ("IF(MAX(x) = '9', 100, 0)", 0),
        # No order
        ("ANY_VALUE('100')", 0),
        ("COUNT(DISTINCT x)", -97),
        # Another table's column of the name
        ("MAX(n) + (SELECT MAX(x)::INT FROM (SELECT 5 AS x))", 5),
    ],
)
def test_a_reconciled_aggregate_compared_as_numbers_is_as_before(
    options: dict[str, Any],
    aggregate: str,
    value: float,
) -> None:
    """Also text that no MIN or MAX picked."""
    executor = _executor("src", _reconciled(aggregate, **options, upper_threshold=5000))

    assert executor.find_missing_columns() == []
    (result,) = executor.run()

    assert (result["RESULT"], result["VALUE"]) == ("SUCCESS", value)


class _OwnSql(DuckDBBackend):
    """A source in its own SQL, whose types DuckDB can't bind, giving the numbers of `big` as text."""

    parses_like_duckdb = False
    looked_up = 0

    def query(self, sql: str) -> duckdb.DuckDBPyRelation:
        """Return the largest value of `big` as text."""
        return super().query(sql.replace("MAX(big)", "MAX(big)::VARCHAR"))

    def column_types(self, table: str) -> dict[str, str]:
        """Return the types as the source names them, e.g. BigQuery."""
        assert table == "t"
        self.looked_up += 1
        return {"x": "STRING", "big": "BIGNUMERIC"}


@pytest.mark.parametrize("accessors", [{}, {"right_accessor": "other"}], ids=["rows", "another database"])
def test_a_source_s_own_value_is_judged_by_its_column(
    monkeypatch: pytest.MonkeyPatch,
    accessors: dict[str, Any],
) -> None:
    """Its largest text is an error, its largest number given as text isn't (e.g. a BigQuery BIGNUMERIC)."""
    monkeypatch.setattr("koality.executor.backend_for", lambda *args, **_: _OwnSql(*args))
    checks = (
        [_reconciled("MAX(x)", **accessors), _reconciled("MAX(big)", name="big", **accessors)]
        if accessors
        else [_of("MaxCheck", "x"), _of("MaxCheck", "big", upper_threshold=100)]
    )
    executor = _executor("src", *checks, at_source=True)

    text, number = executor.run()[:2]

    assert (text["RESULT"], number["RESULT"]) == ("ERROR", "SUCCESS")
    assert number["VALUE"] == (0 if accessors else 100)
    assert ("x, which is VARCHAR" if accessors else "x is VARCHAR, text") in str(executor.checks[0].message)


def test_a_source_s_text_values_need_one_lookup_of_their_column(monkeypatch: pytest.MonkeyPatch) -> None:
    """Not one per check, e.g. of an `each` with many values."""
    monkeypatch.setattr("koality.executor.backend_for", lambda *args, **_: _OwnSql(*args))
    shops = {"shop": {"column": "x", "value": ["9", "10", "100"], "type": "identifier", "each": True}}
    executor = _executor("src", _of("MaxCheck", "big", filters={**DAY, **shops}), at_source=True)

    results = executor.run()

    assert [result["VALUE"] for result in results] == [9, 10, 100]
    assert cast("_OwnSql", executor.backend).looked_up == 1


def test_a_source_s_number_as_text_is_one_if_the_aggregate_casts_it(monkeypatch: pytest.MonkeyPatch) -> None:
    """As the error says to, e.g. to a BigQuery BIGNUMERIC."""
    monkeypatch.setattr("koality.executor.backend_for", lambda *args, **_: _OwnSql(*args))
    aggregate = "MAX(CAST(x AS DECIMAL(10, 2)))"
    monkeypatch.setattr(
        _OwnSql,
        "query",
        lambda self, sql: DuckDBBackend.query(self, sql.replace(aggregate, f"{aggregate}::VARCHAR")),
    )
    executor = _executor("src", _reconciled(aggregate, right_accessor="other"))

    (result,) = executor.run()

    assert (result["RESULT"], result["VALUE"]) == ("SUCCESS", 0)


@READS
@pytest.mark.parametrize(
    "check",
    [
        {"check_type": "MaxCheck"},
        {"check_type": "MinCheck"},
        {"check_type": "RelChangeCheck", "aggregate": "max", "rolling_days": 2},
    ],
)
@pytest.mark.parametrize(
    ("column", "message"),
    [
        ("u", "whose values are in the order of its members, not of their numbers: check a member, e.g. u.num"),
        ("s.u", "whose values are in the order of its members, not of their numbers: check a member, e.g. s.u.num"),
        ("b", "b is BIT, whose digits ('100' of 4) aren't its number: set `cast: HUGEINT` on the check"),
    ],
)
def test_a_union_or_bit_column_s_extreme_is_an_error(
    accessor: str,
    at_source: bool,  # noqa: FBT001
    check: dict[str, Any],
    column: str,
    message: str,
) -> None:
    """DuckDB orders a UNION by its members, '9' above 100 (https://github.com/ottogroup/koality/issues/864)."""
    checks = [
        {**check, "check_column": name, "table": "odd", "filters": DAY, "upper_threshold": 10} for name in (column, "n")
    ]
    executor = _odd(accessor, *checks, at_source=at_source)

    (problem,) = executor.find_missing_columns()
    result, number = executor.run()

    assert (result["RESULT"], result["VALUE"]) == ("ERROR", None)
    assert message in str(executor.checks[0].message)
    assert message in problem
    assert number["RESULT"] != "ERROR"


ODD = """CREATE TABLE {table} AS SELECT *, {{'u': u}} AS s FROM (VALUES
    (DATE '2024-01-10', union_value(num := 100)::UNION(num INTEGER, txt VARCHAR), '0000000001100100'::BIT, 1),
    (DATE '2024-01-10', union_value(txt := '9')::UNION(num INTEGER, txt VARCHAR), '10000000'::BIT, 2),
    (DATE '2024-01-09', union_value(num := 60)::UNION(num INTEGER, txt VARCHAR), '1'::BIT, 3)) v(d, u, b, n)"""


def _odd(accessor: str, *checks: dict[str, Any], at_source: bool = False) -> CheckExecutor:
    executor = _executor(accessor, *checks, at_source=at_source)
    executor.duckdb_client.execute(ODD.format(table="src.odd" if accessor else "odd"))
    return executor


@READS
def test_the_error_s_fix_reads_the_numbers(accessor: str, at_source: bool) -> None:  # noqa: FBT001
    """A UNION's member, or a BIT as a HUGEINT."""
    options = {"check_type": "MaxCheck", "table": "odd", "filters": DAY, "lower_threshold": 0}
    checks = [{**options, "check_column": "u.num"}, {**options, "check_column": "b", "cast": "HUGEINT"}]

    results = _odd(accessor, *checks, at_source=at_source).run()

    assert [result["VALUE"] for result in results] == [100, 128]


@pytest.mark.parametrize("accessor", ["", "src"], ids=["direct", "fetched"])
@pytest.mark.parametrize("aggregate", ["MAX(u)", "CAST(MIN(b) AS DOUBLE)"])
def test_a_reconciled_extreme_of_a_union_or_bit_is_an_error(accessor: str, aggregate: str) -> None:
    """As of text (https://github.com/ottogroup/koality/issues/864)."""
    check = {
        "check_type": "ReconciliationCheck",
        "name": "odd",
        "left_table": "odd",
        "right_table": "odd",
        "aggregate": aggregate,
        "difference": "absolute",
        "upper_threshold": 0,
    }
    executor = _odd(accessor, check)

    (result,) = executor.run()

    assert result["RESULT"] == "ERROR"
    assert "convert it in the aggregate" in str(executor.checks[0].message)


@READS
@pytest.mark.parametrize(
    "check",
    [
        {"check_type": "RangeRatioCheck", "check_column": "u", "min_value": 10},
        {
            "check_type": "CountCheck",
            "check_column": "*",
            "filters": {"u": {"column": "u", "operator": "<", "value": 10}},
        },
    ],
)
def test_a_union_isnt_ordered_with_a_value(accessor: str, at_source: bool, check: dict[str, Any]) -> None:  # noqa: FBT001
    """'9' was above 10, as any text is above any number (https://github.com/ottogroup/koality/issues/864)."""
    executor = _odd(accessor, {"table": "odd", "lower_threshold": 0, **check}, at_source=at_source)

    (result,) = executor.run()

    assert result["RESULT"] == "ERROR"
    assert "in the order of its members" in str(executor.checks[0].message)


@READS
@pytest.mark.parametrize(
    "check",
    [
        {"check_type": "RangeRatioCheck", "check_column": "b", "min_value": 10},
        {"check_type": "ValueSetCheck", "check_column": "b", "value_set": [128], "direction": "values_in_set"},
        *(
            {"check_type": "CountCheck", "check_column": "*", "filters": {"b": {"column": "b", **condition}}}
            for condition in (
                {"value": 128},
                {"operator": "IN", "value": [128, 1]},
                {"operator": ">", "value": 10},
                {"value": True},
            )
        ),
    ],
)
def test_a_bit_column_isnt_compared_with_a_number(accessor: str, at_source: bool, check: dict[str, Any]) -> None:  # noqa: FBT001
    """DuckDB compares it with the number's 32 bits (a boolean's 8): `=` found none, `>` was a Binder Error.

    https://github.com/ottogroup/koality/issues/924
    """
    options = {"table": "odd", "lower_threshold": 0, "filters": DAY}
    executor = _odd(accessor, {**options, **check, "filters": {**DAY, **check.get("filters", {})}}, at_source=at_source)

    (result,) = executor.run()

    assert result["RESULT"] == "ERROR"
    message = "b is BIT, whose bits aren't compared with a number or a boolean: write them as text"
    assert message in str(executor.checks[0].message)


@READS
def test_a_bit_column_is_compared_with_its_bits_as_text(accessor: str, at_source: bool) -> None:  # noqa: FBT001
    """As before."""
    count = {"check_type": "CountCheck", "check_column": "*", "table": "odd", "lower_threshold": 0}
    executor = _odd(
        accessor,
        {**count, "filters": {**DAY, "b": {"column": "b", "value": "10000000"}}},
        at_source=at_source,
    )

    assert [result["VALUE"] for result in executor.run()] == [1]
