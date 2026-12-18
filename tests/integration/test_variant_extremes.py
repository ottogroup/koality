# Copyright (c) 2026 koality maintainers
"""Checks of the smallest or largest value, or the order, of a VARIANT column's numbers of several types.

DuckDB orders a VARIANT's values by their types, so a DOUBLE 9.5 is above an INTEGER 100
(https://github.com/ottogroup/koality/issues/850).
"""

from typing import Any

import duckdb
import pytest

from koality.checks import ReconciliationCheck
from koality.executor import CheckExecutor
from koality.explain import explain
from koality.models import Config

pytestmark = pytest.mark.integration

#: A day's numbers of several types (v) with a NULL, as DOUBLEs (n), of one type (i, as INTEGERs), and with a day (m)
ROWS = """CREATE TABLE {table} AS SELECT DATE '2024-01-10' - day::INT AS d, n, v, i::INTEGER::VARIANT AS i, i AS one,
    IF(i = 3, DATE '2024-01-01'::VARIANT, v) AS m, {{'v': v}} AS s,
    IF(i = 3, 'x'::VARIANT, v) AS t
    FROM range(3) days(day), (VALUES
        (9.5::DOUBLE, 9.5::DOUBLE::VARIANT, 2), (100, 100::INTEGER::VARIANT, 3),
        (-7, -7::BIGINT::VARIANT, 4), (-2.25, (-2.25)::DECIMAL(5, 2)::VARIANT, 5), (NULL, NULL, NULL)
    ) r(n, v, i)"""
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
            "name": "variant-extremes",
            "database_setup": "",
            "database_accessor": accessor,
            "defaults": {"aggregate_at_source": at_source, "filters": DAY},
            "check_bundles": [{"name": "b", "checks": list(checks)}],
        },
    )
    return CheckExecutor(config, duckdb_client=conn, send_alerts=False)


def _of(check_type: str, column: str, **options: Any) -> dict[str, Any]:  # noqa: ANN401
    return {"check_type": check_type, "table": "t", "check_column": column, "lower_threshold": -1000, **options}


def _values(executor: CheckExecutor) -> list[Any]:
    assert executor.find_missing_columns() == []
    results = executor.run()
    return [
        c.message if row["RESULT"] == "ERROR" else row["VALUE"] for row, c in zip(results, executor.checks, strict=True)
    ]


@READS
def test_the_largest_and_smallest_number_are_those_of_any_type(accessor: str, at_source: bool) -> None:  # noqa: FBT001
    """And of numbers of one type, or cast, as before."""
    checks = [_of(f"{name}Check", column) for name in ("Max", "Min") for column in ("v", "s.v", "n", "i")]
    checks += [_of("MaxCheck", "m", cast="DOUBLE")]

    assert _values(_executor(accessor, *checks, at_source=at_source)) == [100, 100, 100, 5, -7, -7, -7, 2, 9.5]


@READS
def test_a_failed_check_lists_the_numbers_beyond_its_threshold(accessor: str, at_source: bool) -> None:  # noqa: FBT001
    """As the column has them, the farthest first."""
    executor = _executor(
        accessor,
        _of("MaxCheck", "v", upper_threshold=9),
        _of("MinCheck", "v", lower_threshold=0),
        at_source=at_source,
    )

    executor.run()

    listed = [[float(row["value"]) for row in (check.diagnostics or {})["rows"]] for check in executor.checks]
    assert listed == [[100, 9.5], [-7, -2.25]]
    assert [repr(row["value"]) for row in (executor.checks[0].diagnostics or {})["rows"]] == ["100", "9.5"]


@READS
@pytest.mark.parametrize("check_type", ["MaxCheck", "MinCheck"])
@pytest.mark.parametrize(("column", "type_"), [("m", "DATE"), ("t", "VARCHAR")])
def test_a_value_that_is_no_number_is_an_error_naming_the_cast(
    accessor: str,
    at_source: bool,  # noqa: FBT001
    check_type: str,
    column: str,
    type_: str,
) -> None:
    """As of a text column; the other checks of the table run."""
    executor = _executor(accessor, _of(check_type, column), _of("MaxCheck", "v"), at_source=at_source)

    error, other = executor.run()

    message = str(executor.checks[0].message)
    assert error["RESULT"] == "ERROR"
    assert f"{column} is a VARIANT with a value of type {type_}, which isn't a number" in message
    assert "set `cast: DOUBLE` on the check" in message
    assert other["VALUE"] == 100


@pytest.mark.parametrize("accessor", ["", "src"])
def test_a_day_s_extreme_is_compared_with_those_before_by_number(accessor: str) -> None:
    """A RelChangeCheck's, an error too of a value that is no number."""
    change = {"rolling_days": 2, "lower_threshold": -1}
    checks = [_of("RelChangeCheck", column, aggregate="max", **change) for column in ("v", "n", "m")]
    executor = _executor(accessor, *checks)
    table = f"{accessor}.t" if accessor else "t"
    executor.duckdb_client.execute(f"UPDATE {table} SET v = 200::DOUBLE, n = 200 WHERE d = '2024-01-10' AND n = 100")  # noqa: S608

    by_type, as_number, error = _values(executor)

    assert by_type == as_number == 1
    assert "m is a VARIANT with a value of type DATE, which isn't a number" in error


@pytest.mark.parametrize("accessor", ["", "src"])
@pytest.mark.parametrize("options", [{}, {"right_accessor": "other"}], ids=["same", "another database"])
@pytest.mark.parametrize(
    "aggregate",
    [
        "MAX({})",
        "min({})",
        "CAST(MAX({}) AS DOUBLE)",
        "MAX({}) FILTER (WHERE one < 4)",
        "COALESCE(MIN(DISTINCT {}), 0)",
        "MAX({})::DOUBLE - MIN({})::DOUBLE",
        "MAX(CAST({} AS DOUBLE))",
        "MAX({} -- the largest\n) /* of all */ FILTER (WHERE -- few\n one < 4)",
    ],
)
def test_a_reconciled_extreme_is_that_of_the_numbers(accessor: str, options: dict[str, Any], aggregate: str) -> None:
    """Equal to the one of the DOUBLE column, in either table."""
    tables = {"check_type": "ReconciliationCheck", "left_table": "t", "right_table": "t", "difference": "absolute"}
    of_v, of_n = aggregate.replace("{}", "v"), aggregate.replace("{}", "n")
    checks = [
        {**tables, **options, "name": f"c{i}", "aggregate": left, "aggregate_right": right, "upper_threshold": 0}
        for i, (left, right) in enumerate([(of_v, of_n), (of_n, of_v)])
    ]

    assert _values(_executor(accessor, *checks)) == [0, 0]


@pytest.mark.parametrize("options", [{}, {"right_accessor": "other"}], ids=["same", "another database"])
def test_a_reconciled_extreme_of_no_number_is_an_error_naming_the_cast(options: dict[str, Any]) -> None:
    """In the aggregate, which has no `cast` option."""
    check = {"check_type": "ReconciliationCheck", "name": "c", "left_table": "t", "right_table": "t", **options}
    executor = _executor("", {**check, "aggregate": "MAX(n)", "aggregate_right": "MAX(m)", "upper_threshold": 0})

    (result,) = executor.run()

    assert result["RESULT"] == "ERROR"
    assert "cast it in the aggregate, e.g. MAX(CAST(m AS DOUBLE))" in str(executor.checks[0].message)


def test_a_long_id_is_above_the_double_below_it() -> None:
    """Whose text has fewer digits, and is above it."""
    conn = duckdb.connect()
    conn.execute(f"CREATE TABLE t AS SELECT unnest([{2**60}::DOUBLE::VARIANT, {2**60 + 14}::BIGINT::VARIANT]) AS v")
    check = ReconciliationCheck(
        "",
        None,
        "t",
        "t",
        name="c",
        aggregate="MAX(v)::HUGEINT - MIN(v)::HUGEINT",
        aggregate_right="MAX(0)",
        difference="absolute",
    )

    assert check(conn)["VALUE"] == -14


@pytest.mark.parametrize("options", [{}, {"right_accessor": "other"}], ids=["same", "another database"])
def test_a_filter_leaves_out_what_is_no_number(options: dict[str, Any]) -> None:
    """DuckDB computes an aggregate's arguments before its FILTER."""
    check = {"check_type": "ReconciliationCheck", "name": "c", "left_table": "t", "right_table": "t", **options}
    of_m = "MAX(m) FILTER (WHERE variant_typeof(m) <> 'DATE')"

    assert _values(
        _executor("", {**check, "aggregate": of_m, "aggregate_right": "MAX(9.5)", "upper_threshold": 0}),
    ) == [0]


@pytest.mark.parametrize("order", ["ASC", "DESC"])
@pytest.mark.parametrize(("type_", "first"), [("BIGINT", 2**53), ("BIGNUM", 2**53), ("HUGEINT", 10**32)])
def test_long_ids_are_told_apart(order: str, type_: str, first: int) -> None:
    """Which are one DOUBLE."""
    conn = duckdb.connect()
    ids = f"SELECT ({first} + i)::{type_}::VARIANT AS v FROM range(7) r(i) ORDER BY i {order}"  # noqa: S608
    conn.execute(f"CREATE TABLE t AS {ids}")
    check = ReconciliationCheck(
        "",
        None,
        "t",
        "t",
        name="c",
        aggregate="MAX(v)::HUGEINT - MIN(v)::HUGEINT",
        aggregate_right="MAX(0)",
        difference="absolute",
    )

    assert check(conn)["VALUE"] == -6


@pytest.mark.parametrize("accessor", ["", "src"])
@pytest.mark.parametrize("number", [5, 2**60])
def test_a_number_is_one_whatever_its_type_in_a_drift(accessor: str, number: int) -> None:
    """Of the KS statistic: the reference days' and the day's are equal."""
    executor = _executor(accessor, _of("DriftCheck", "v", reference_days=2, method="ks"))
    table = f"{accessor}.t" if accessor else "t"
    executor.duckdb_client.execute(
        f"UPDATE {table} SET v = CASE day(d) WHEN 10 THEN {number}::BIGNUM::VARIANT "  # noqa: S608
        f"WHEN 9 THEN {number}::VARIANT ELSE {number}::DOUBLE::VARIANT END",
    )

    assert _values(executor) == [0]


@pytest.mark.parametrize("accessor", ["", "src"])
def test_a_drift_s_order_is_that_of_the_numbers(accessor: str) -> None:
    """Of its KS statistic and its bins."""
    checks = [
        _of("DriftCheck", column, reference_days=2, **method)
        for method in ({"method": "ks"}, {"method": "psi", "bins": 2})
        for column in ("v", "n")
    ]
    executor = _executor(accessor, *checks)
    table = f"{accessor}.t" if accessor else "t"
    executor.duckdb_client.execute(f"DELETE FROM {table} WHERE d = '2024-01-10' AND n < 0")  # noqa: S608

    ks_by_type, ks, bins_by_type, bins = _values(executor)

    assert (ks_by_type, bins_by_type) == (pytest.approx(ks), pytest.approx(bins))


@pytest.mark.parametrize("accessor", ["", "src"])
def test_explain_shows_the_extreme_by_number(accessor: str) -> None:
    """With `--connect`, as a run computes it; any other column's is as before."""
    reconciled = {"check_type": "ReconciliationCheck", "name": "c", "left_table": "t", "right_table": "t"}
    checks = [_of("MaxCheck", "v"), {**reconciled, "aggregate": "MIN(v)", "upper_threshold": 0}, _of("MaxCheck", "n")]
    executor = _executor(accessor, *checks)

    queries = [entry["query"] for entry in explain(executor.config, executor)["checks"]]

    # A FLOAT as the DOUBLE of its text (https://github.com/ottogroup/koality/issues/924)
    assert "MAX_BY(IF(variant_typeof(v) = 'FLOAT'" in queries[0]
    assert queries[1].count("MIN_BY(IF(variant_typeof(v) = 'FLOAT'") == 2
    assert "MAX(n) AS n_max" in queries[2]


@pytest.mark.parametrize("accessor", ["", "src"])
def test_explain_shows_the_extreme_of_a_struct_s_field(accessor: str) -> None:
    """Which is fetched under another name, also next to a filter on it."""
    reconciled = {"check_type": "ReconciliationCheck", "name": "c", "left_table": "t", "right_table": "t"}
    filters = {"x": {"column": "s.v", "value": 10, "operator": ">"}}
    executor = _executor(
        accessor,
        {**reconciled, "aggregate": "MAX({column:s.v})", "upper_threshold": 0, "filters": filters},
    )
    assert _values(executor) == [0]

    (entry,) = explain(executor.config, executor)["checks"]

    name = "s_v" if accessor else "s.v"
    assert entry["query"].count(f"MAX_BY(IF(variant_typeof({name}) = 'FLOAT'") == 2
    assert entry["query"].count(f"variant_typeof({name})") > 4
    assert f"{name} > 10" not in entry["query"].replace(f"CAST({name} AS", "")
