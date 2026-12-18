# Copyright (c) 2026 koality maintainers
"""Every check type on a VARIANT column of numbers of several types, against a DOUBLE column of the same numbers.

DuckDB rounds a VARIANT's numbers to integers to calculate with them, and tells equal ones of two types apart
(https://github.com/ottogroup/koality/issues/851).
"""

import math
import time
from typing import Any

import duckdb
import pytest

from koality.checks import (
    AverageCheck,
    ConditionCheck,
    CountCheck,
    DuplicateCheck,
    MaxCheck,
    MinCheck,
    ReconciliationCheck,
    SumCheck,
)
from koality.comparison import Numbers, _connection, _variant_condition, distinct_key, numbers_query
from koality.executor import CHECK_MAP, CheckExecutor
from koality.explain import explain
from koality.models import Config
from koality.variant import reads_numbers

pytestmark = pytest.mark.integration

#: Ten days of twelve values, one NULL: v of INTEGERs, DECIMALs, DOUBLEs, FLOATs and BIGNUMs; n the same as DOUBLEs
ROWS = """CREATE TABLE {table} AS SELECT DATE '2024-01-01' + day::INT AS d, day * 100 + i AS id, i % 3 AS g,
    TIMESTAMP '2024-01-01' + INTERVAL (i) HOUR AS ts,
    CASE (i + day) % 5
        WHEN 0 THEN x::DOUBLE::VARIANT WHEN 1 THEN x::DECIMAL(8, 2)::VARIANT WHEN 2 THEN trunc(x)::INTEGER::VARIANT
        WHEN 3 THEN x::FLOAT::VARIANT ELSE trunc(x)::BIGNUM::VARIANT
    END AS v,
    CASE WHEN (i + day) % 5 IN (2, 4) THEN trunc(x) ELSE x END AS n,
    {{'v': v, 'n': n}} AS s
    FROM (
        SELECT
            day, i,
            (CASE WHEN i = 7 THEN NULL WHEN day = 9 AND i = 5 THEN 250.5 ELSE ((i * 7 + day * 3) % 11) * 2.5 - 3 END
            )::DOUBLE AS x
        FROM range(10) days(day), range(12) numbers(i)
    )"""
DAY = {"d": {"column": "d", "value": "2024-01-10", "type": "date"}}
#: How the checks read the table: without and with a database_accessor, and computed at the source
READS = pytest.mark.parametrize(
    ("accessor", "at_source"),
    [("", False), ("src", False), ("src", True)],
    ids=["direct", "fetched", "aggregated"],
)
AGGREGATES = [
    "SUM({})",
    "avg({})",
    "MAX({}) - MIN({})",
    "SUM({}) - MIN({})",
    "SUM({}) FILTER (WHERE g = 1 AND {} > 2.4)",
    "SUM({} * 2 + 0.5)",
    "SUM(ABS({}))",
    "SUM(-{}) -- negated",
    "SUM(CASE WHEN {} > 2.2 THEN {} ELSE 0 END)",
    "ROUND(SUM({}), 1) / COUNT({})",
    "COALESCE(SUM({}), 0)",
    "COUNT(DISTINCT {})",
    "STDDEV({})",
    "MEDIAN({})",
    "QUANTILE_CONT({}, 0.3)",
    "COUNT_IF({} = 9.5 OR {} IN (2, 4.5))",
    "COUNT_IF({} <> 9.5)",
    "COUNT_IF({} BETWEEN 2 AND 9.5)",
    "SUM(GREATEST({}, 4) - LEAST({}, 1.5, g))",
    "AVG(NULLIF({}, 9.5) / 2)",
    "SUM(GREATEST({}, ROUND({} + 0.25, 1)))",
    "SUM(GREATEST(LEAST({}, 9), GREATEST(LEAST({}, 4), 1)))",
    "CASE WHEN MEDIAN({}) > 1.5 THEN MEDIAN(ABS({})) / MEDIAN({}) ELSE 0 END",
    "SUM(IF({} > g, {}, POW(g, 2))) % 7",
]


def _checks(column: str) -> list[dict[str, Any]]:
    """Return checks of every type on `column`."""

    def of(check_type: str, **options: Any) -> dict[str, Any]:  # noqa: ANN401
        return {"check_type": check_type, "table": "t", "check_column": column, **options}

    tables = {"left_table": "t", "right_table": "u"}
    reference = {"value_set": [2, 4.5, 9.5, 77]}
    return [
        of("NullRatioCheck"),
        of("RegexMatchCheck", regex_to_match="[0-9]", cast="VARCHAR"),
        of("ValueSetCheck", **reference, direction="values_in_set"),
        of("ValueSetCheck", **reference, direction="set_in_values"),
        of("ValueSetCheck", reference_days=1, direction="values_in_set"),
        of("ValueSetCheck", reference_days=1, direction="set_in_values"),
        of("RollingValuesInSetCheck", value_set=[2, 4.5]),
        of("DuplicateCheck"),
        {"check_type": "DuplicateCheck", "table": "t", "check_columns": [column, "g"]},
        of("DistinctRatioCheck"),
        of("CountCheck"),
        of("CountCheck", distinct=True),
        of("AverageCheck"),
        of("MaxCheck"),
        of("MinCheck"),
        of("SumCheck"),
        of("StddevCheck"),
        of("QuantileCheck", quantile=0.3),
        of("RangeRatioCheck", min_value=-0.5, max_value=9.75),
        of("OccurrenceCheck", max_or_min="max"),
        of("OccurrenceCheck", max_or_min="min"),
        of("IqrOutlierCheck", interval_days=5, how="both", iqr_factor=1.5, min_history=3),
        of("RelCountChangeCheck", rolling_days=3),
        *(
            of("RelChangeCheck", rolling_days=3, aggregate=aggregate)
            for aggregate in ("count", "distinct_count", "sum", "avg", "min", "max")
        ),
        of("DriftCheck", reference_days=3, method="psi"),
        of("DriftCheck", reference_days=3, method="psi", bins=3),
        of("DriftCheck", reference_days=3, method="ks"),
        {"check_type": "ConditionCheck", "table": "t", "condition": f"{column} * 2 > 9.2", "columns": [column]},
        {"check_type": "ConditionCheck", "table": "t", "condition": f"{column} IN (9.5, 2) OR {column} <= -3"},
        *(
            {"check_type": "MatchRateCheck", **tables, "join_columns_left": [column], "join_columns_right": [right]}
            | {"check_column": "id"}
            for right in ("v", "n")
        ),
        {
            "check_type": "RowDiffCheck",
            **tables,
            "join_columns": ["id"],
            "compare_columns": [column],
        },
        *(
            {"check_type": "ReconciliationCheck", **tables, "difference": difference}
            | {"aggregate": aggregate.replace("{}", column), "aggregate_right": "SUM(n) + 1"}
            for aggregate in AGGREGATES
            for difference in ("absolute", "relative")
        ),
    ]


def _run(column: str, accessor: str, at_source: bool, threshold: dict[str, float]) -> list[tuple[Any, ...]]:  # noqa: FBT001
    """Return each check's result, value, and the values and counts its diagnostics list."""
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    catalog = "src." if accessor else ""
    conn.execute(ROWS.format(table=f"{catalog}t"))
    conn.execute(f"CREATE TABLE {catalog}u AS FROM {catalog}t")
    checks = []
    for index, check in enumerate(_checks(column)):
        named = "name" if check["check_type"] in ("ReconciliationCheck", "ConditionCheck") else "metric_name"
        # Which every check but an IqrOutlierCheck, which has its own, fails
        own = {} if check["check_type"] == "IqrOutlierCheck" else threshold
        checks.append({named: f"m{index}", **own, **check})
    config = {"name": "variant", "database_setup": "", "database_accessor": accessor}
    config |= {"defaults": {"aggregate_at_source": at_source, "filters": DAY}}
    executor = CheckExecutor(
        Config.model_validate({**config, "check_bundles": [{"name": "b", "checks": checks}]}),
        duckdb_client=conn,
        send_alerts=False,
    )
    assert executor.find_missing_columns() == []

    results = executor.run()

    return [
        (index, check.message if row["RESULT"] == "ERROR" else row["VALUE"], _listed(check.diagnostics))
        for index, (row, check) in enumerate(zip(results, executor.checks, strict=True))
    ]


def _listed(diagnostics: dict[str, Any] | None) -> list[list[Any]]:
    """Return the numbers the diagnostics list."""

    def number(value: object) -> object:
        try:
            return None if value is None else pytest.approx(float(value))  # ty: ignore[invalid-argument-type]
        except (TypeError, ValueError):
            return str(value)

    assert "error" not in (diagnostics or {})
    return [[number(value) for value in row.values()] for row in (diagnostics or {}).get("rows", [])]


@READS
@pytest.mark.parametrize("threshold", [{"lower_threshold": 1e6}, {"upper_threshold": -1e6}], ids=["low", "high"])
def test_every_check_of_a_variant_s_numbers_is_that_of_the_numbers(
    accessor: str,
    at_source: bool,  # noqa: FBT001
    threshold: dict[str, float],
) -> None:
    """Its value and what its diagnostics list."""
    for of_v, of_n in zip(
        _run("v", accessor, at_source, threshold),
        _run("n", accessor, at_source, threshold),
        strict=True,
    ):
        index, value, listed = of_v
        check = _checks("v")[index]
        assert (check, value) == (check, pytest.approx(of_n[1]))
        # As text, the types write a number otherwise
        if check.get("cast") != "VARCHAR":
            assert (check, listed) == (check, of_n[2])


def test_every_check_type_is_covered() -> None:
    """But those that read no numbers of a column: SQL of the user's, a schema, days, and a deprecated alias."""
    others = {"CustomSqlCheck", "SchemaCheck", "FreshnessCheck", "DateGapCheck", "LagCheck", "ValuesInSetCheck"}
    others |= {"StringLengthCheck"}

    assert {check["check_type"] for check in _checks("v")} | others == set(CHECK_MAP)


@pytest.mark.parametrize("accessor", ["", "src"])
def test_a_struct_s_variant_field_is_read_so_too(accessor: str) -> None:
    """Which is fetched under another name."""
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    conn.execute(ROWS.format(table="src.t" if accessor else "t"))
    tables = {"left_table": "t", "right_table": "t", "difference": "absolute", "upper_threshold": 0}
    checks = [
        {"check_type": "SumCheck", "table": "t", "check_column": "s.v", "upper_threshold": 1},
        {"check_type": "ConditionCheck", "name": "c", "table": "t", "condition": "{column:s.v} > 4.6"}
        | {"upper_threshold": 1},
        {"check_type": "ReconciliationCheck", "name": "r", **tables}
        | {"aggregate": "SUM({column:s.v} * 2)", "aggregate_right": "SUM({column:s.n} * 2)"},
    ]
    config = {"name": "v", "database_setup": "", "database_accessor": accessor, "defaults": {"filters": DAY}}
    executor = CheckExecutor(
        Config.model_validate({**config, "check_bundles": [{"name": "b", "checks": checks}]}),
        duckdb_client=conn,
    )
    expected = conn.execute(
        f"SELECT SUM(n), COUNT_IF(n > 4.6) / COUNT(*) FROM {'src.' if accessor else ''}t WHERE d = '2024-01-10'",  # noqa: S608
    ).fetchall()[0]

    assert [row["VALUE"] for row in executor.run()] == pytest.approx([*expected, 0])
    queries = [entry["query"] for entry in explain(executor.config, executor)["checks"]]
    assert all("variant_typeof" in query for query in queries)


@READS
def test_numbers_of_one_type_are_listed_as_they_are(accessor: str, at_source: bool) -> None:  # noqa: FBT001
    """A VARIANT's INTEGERs, not as DOUBLEs."""
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    conn.execute(f"CREATE TABLE {'src.' if accessor else ''}t AS SELECT unnest([7, 7, 3])::INTEGER::VARIANT AS v")
    checks = [
        {"check_type": "DuplicateCheck", "table": "t", "check_column": "v", "upper_threshold": 0},
        {"check_type": "OccurrenceCheck", "table": "t", "check_column": "v", "max_or_min": "max", "upper_threshold": 1},
    ]
    config = {"name": "v", "database_setup": "", "database_accessor": accessor}
    config |= {"defaults": {"aggregate_at_source": at_source}, "check_bundles": [{"name": "b", "checks": checks}]}
    executor = CheckExecutor(Config.model_validate(config), duckdb_client=conn)

    executor.run()

    assert [repr((check.diagnostics or {})["rows"]) for check in executor.checks] == ["[{'value': 7, 'count': 2}]"] * 2


@READS
def test_each_of_a_variant_s_values_is_one_result(accessor: str, at_source: bool) -> None:  # noqa: FBT001
    """An identifier's `value: "*"` finds equal numbers of two types once, with all their rows."""
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    rows = "unnest([1::INTEGER::VARIANT, 1::DOUBLE::VARIANT, 2.5::DECIMAL(3, 1)::VARIANT, 2::INTEGER::VARIANT])"
    conn.execute(f"CREATE TABLE {'src.' if accessor else ''}t AS SELECT DATE '2024-01-10' AS d, {rows} AS v")
    each = {"shop": {"column": "v", "type": "identifier", "value": "*", "each": True}}
    check = {"check_type": "CountCheck", "table": "t", "check_column": "*", "upper_threshold": 9, "filters": each}
    config = {"name": "v", "database_setup": "", "database_accessor": accessor}
    config |= {"defaults": {"aggregate_at_source": at_source, "filters": DAY}}
    executor = CheckExecutor(
        Config.model_validate({**config, "check_bundles": [{"name": "b", "checks": [check]}]}),
        duckdb_client=conn,
    )

    assert sorted(row["VALUE"] for row in executor.run()) == [1, 1, 2]


@READS
def test_each_of_a_variant_s_values_selects_its_rows_alone(accessor: str, at_source: bool) -> None:  # noqa: FBT001
    """A DOUBLE's value isn't a DECIMAL of a fraction more, which it equals as a DOUBLE.

    https://github.com/ottogroup/koality/issues/928
    """
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    numbers = [
        "1e20::DOUBLE",
        "100000000000000000000.25::DECIMAL(38, 2)",
        "100000000000000000000.25::DECIMAL(38, 2)",
        "1.2345678901234568e16::DOUBLE",
        "12345678901234567.9::DECIMAL(38, 1)",
        "1e-05::DOUBLE",
        "0.00001::DECIMAL(10, 5)",
    ]
    rows = f"unnest([{', '.join(f'{number}::VARIANT' for number in numbers)}])"
    conn.execute(f"CREATE TABLE {'src.' if accessor else ''}t AS SELECT DATE '2024-01-10' AS d, {rows} AS v")
    each = {"shop": {"column": "v", "type": "identifier", "value": "*", "each": True}}
    check = {"check_type": "CountCheck", "table": "t", "check_column": "*", "upper_threshold": 9, "filters": each}
    config = {"name": "v", "database_setup": "", "database_accessor": accessor}
    config |= {"defaults": {"aggregate_at_source": at_source, "filters": DAY}}
    executor = CheckExecutor(
        Config.model_validate({**config, "check_bundles": [{"name": "b", "checks": [check]}]}),
        duckdb_client=conn,
    )

    found = {row["IDENTIFIER"]: row["VALUE"] for row in executor.run()}

    assert found == {
        "v=100000000000000000000": 1,
        "v=100000000000000000000.25": 2,
        "v=12345678901234568": 1,
        "v=12345678901234567.9": 1,
        "v=1e-05": 2,
    }


def test_a_value_that_is_no_number_is_an_error_where_one_is_needed() -> None:
    """Of a sum; another value of a distinct count or an equality; left out by an aggregate's FILTER."""
    conn = duckdb.connect()
    conn.execute("CREATE TABLE t AS SELECT unnest([1::VARIANT, 2.5::DOUBLE::VARIANT, 'x'::VARIANT, NULL]) AS v")
    total = SumCheck("", None, "t", "v", upper_threshold=9)

    assert total(conn)["RESULT"] == "ERROR"
    assert "v is a VARIANT with a value of type VARCHAR, which isn't a number: set `cast: DOUBLE`" in str(total.message)

    def read(sql: str) -> Any:  # noqa: ANN401
        def type_of(column: str) -> str:
            return str(conn.execute(f"DESCRIBE SELECT ({column}) FROM t").fetchall()[0][1])  # noqa: S608

        return conn.execute(f"SELECT {reads_numbers(sql, type_of, 'cast it')} FROM t").fetchall()[0][0]  # noqa: S608

    assert read("SUM(v) FILTER (WHERE variant_typeof(v) <> 'VARCHAR')") == 3.5
    assert read("COUNT(DISTINCT v)") == 3
    assert (read("COUNT_IF(v <> 2.5)"), read("COUNT_IF(v = 2.5)"), read("COUNT_IF(v = 'x')")) == (2, 1, 1)
    with pytest.raises(duckdb.InvalidInputException, match="isn't a number: cast it"):
        read("COUNT_IF(v > 1)")


@pytest.mark.parametrize(
    "sql",
    [
        "SUM(n)",
        "SUM(CAST(v AS DOUBLE))",
        "STRING_AGG(v::VARCHAR, ',')",
        "COUNT(v)",
        "(SELECT SUM(v) FROM t)",
        "SUM(v) OVER ()",
        "not ( sql",
        "SUM(TRY_CAST(COALESCE(v, 0) AS DOUBLE))",
        "COUNT_IF(v = 'DE')",
        "MAX(day + v::INTEGER)",
    ],
)
def test_other_sql_is_as_written(sql: str) -> None:
    """E.g. with a cast, in a subquery, or of an id that a DOUBLE doesn't tell from the next."""
    types = {"v": "VARIANT", "n": "DOUBLE"}

    conn = duckdb.connect()
    conn.execute("CREATE TABLE t AS SELECT 1::VARIANT AS v, 1.5::DOUBLE AS n")

    def type_of(read: str) -> str | None:
        try:
            return types.get(read) or str(conn.execute(f"DESCRIBE SELECT ({read}) FROM t").fetchall()[0][1])  # noqa: S608
        except duckdb.Error:
            return None

    assert reads_numbers(sql, type_of, "cast it") == sql


@pytest.mark.parametrize(
    ("condition", "met"),
    [
        # A guard keeps out what is no number, whatever DuckDB evaluates
        ("variant_typeof(v) <> 'VARCHAR' AND v > 4", [2, 3, 5]),
        ("variant_typeof(v) = 'VARCHAR' OR v > 4", [2, 3, 4, 5]),
        # But what is no number meets no comparison with one, not even as the 0 of a NULL
        ("COALESCE(v, 0) <= 100 AND id > 0", [1, 2]),
        ("COALESCE(v, 0) = 9007199254740993", [3]),
        ("CASE WHEN id = 4 THEN FALSE ELSE v > 4 END", [2, 3, 5]),
        ("CASE v WHEN 9.5 THEN TRUE WHEN 2 THEN TRUE ELSE FALSE END", [1, 2]),
        ("CASE v WHEN w THEN TRUE WHEN 2 THEN FALSE WHEN 9007199254740993 THEN FALSE ELSE FALSE END", [1, 2, 3]),
        ("v = 9.5 OR v = 'x'", [2, 4]),
        # Of a column of any number type
        ("v > wide AND v <> 1e30", [3]),
        ("v > w * 0.5", [1, 2, 3]),
        ("v // 2 = 4 AND id < 4", [2]),
        ("id = 4 OR w // 2 = 1", [1, 4]),
        ("v // 2.0::DOUBLE = 4.75 AND id < 4", [2]),
        ("id < 4 AND v // (id + 2) = 2", [2]),
        ("variant_typeof(v) = 'VARCHAR' OR GREATEST(v, 1) > 9", [2, 3, 4, 5]),
        ("variant_typeof(v) = 'VARCHAR' AND LEAST(v, 1) < 2", []),
        ("GREATEST(w, 0) = 0 AND id > 0", [4, 5]),
        ("variant_typeof(v) <> 'VARCHAR' AND IF(id > 1, v > 100, FALSE)", [3, 5]),
        ("v = wide OR v = huge", [2, 5]),
        ("v = amount OR v = 2::HUGEINT", [1, 2]),
        ("GREATEST(v, w) = v AND v NOT IN (2, 1e30)", [2, 3, 4]),
        # A long id isn't the next one
        ("v = long", [3]),
        ("v <> long", [1, 2, 4, 5]),
        ("v >= 9007199254740994 AND id < 4", []),
        ("v = 9007199254740992", []),
        ("w = w AND w >= v", [1, 2, 3]),
        # Days are no numbers
        ("day - DATE '2024-01-01' >= 3", [4, 5]),
        ("day > DATE '2024-01-04'", [5]),
    ],
)
def test_a_condition_is_met_by_the_rows_whose_numbers_meet_it(condition: str, met: list[int]) -> None:
    """Of a VARIANT of an integer, a DOUBLE, a long id, text and a number beyond a DECIMAL, and one of days."""
    conn = duckdb.connect()
    conn.execute(
        """CREATE TABLE t AS SELECT id, v, w, 9007199254740993 AS long, (DATE '2023-12-31' + id)::VARIANT AS day,
            9.5::DECIMAL(38, 2) AS wide, 9.5::DECIMAL(38, 18) AS amount, 1e30::HUGEINT AS huge
        FROM (VALUES
            (1, 2::INTEGER::VARIANT, 2.0::DOUBLE::VARIANT), (2, 9.5::DOUBLE::VARIANT, 9.50::DECIMAL(5, 2)::VARIANT),
            (3, 9007199254740993::BIGINT::VARIANT, 9007199254740993::HUGEINT::VARIANT), (4, 'x'::VARIANT, NULL),
            (5, 1e30::DOUBLE::VARIANT, NULL)
        ) r(id, v, w)""",
    )

    for row in range(1, 6):
        filters = {"id": {"column": "id", "value": row}}
        check = ConditionCheck("", None, "t", "c", condition, filters=filters)
        # An error of the row of text, where no guard keeps it out
        assert (row, check(conn)["VALUE"]) == (row, float(row in met)), check.message


def test_sql_of_a_column_that_isnt_there_is_as_written() -> None:
    """Whose type isn't known, also next to a VARIANT."""
    types = {"v": "VARIANT"}

    assert reads_numbers("SUM(nope) * 2", types.get, "cast it") == "SUM(nope) * 2"
    assert "nope > 1" in reads_numbers("nope > 1 AND SUM(v) > 1", types.get, "cast it")


def test_a_number_of_hours_isnt_rounded() -> None:
    """Multiplied with an interval."""
    conn = duckdb.connect()
    conn.execute("CREATE TABLE t AS SELECT 9.5::DOUBLE::VARIANT AS v, TIMESTAMP '2024-01-01' AS ts")
    condition = "ts + v * INTERVAL 1 HOUR = TIMESTAMP '2024-01-01 09:30:00'"

    assert ConditionCheck("", None, "t", "c", condition)(conn)["VALUE"] == 1


@pytest.mark.parametrize(
    ("aggregate", "value"),
    [
        # Of days, not read as numbers
        ("epoch(MAX(day)::TIMESTAMP)", 1704326400),
        ("MAX(day)::DATE - DATE '2024-01-01'", 3),
        # DuckDB computes an aggregate's arguments before its FILTER
        ("COUNT_IF(v > 4) FILTER (WHERE variant_typeof(v) <> 'VARCHAR')", 3),
        ("SUM(v * 2) FILTER (WHERE variant_typeof(v) <> 'VARCHAR')", 2**62 + 21),
        ("SUM(CASE WHEN v > 1 THEN 1 END) FILTER (WHERE id < 4)", 3),
        ("MAX(v) FILTER (WHERE id = 1) - 0.5", 9),
        ("SUM(GREATEST(v, 0)) FILTER (WHERE id = 1)", 9.5),
        ("AVG(LEAST(v, 2)) FILTER (WHERE variant_typeof(v) <> 'VARCHAR')", 2),
        ("MAX(GREATEST(v, 0)) FILTER (WHERE id = 1) - 0.5", 9),
        ("SUM(v) FILTER (WHERE id = 1) // 2", 4),
        # Exactly, so whatever the rows' order
        ("SUM(v) FILTER (WHERE id IN (2, 3))", 2**61 + 1),
        ("AVG(id)", 2.5),
    ],
)
def test_an_aggregate_is_that_of_the_numbers(aggregate: str, value: float) -> None:
    """With values that are none, left out by it or read otherwise."""
    conn = duckdb.connect()
    conn.execute(
        f"""CREATE TABLE t AS SELECT id, v, (DATE '2024-01-04' - id + 1)::VARIANT AS day FROM (VALUES
            (1, 9.5::DOUBLE::VARIANT), (2, {2**60}::BIGINT::VARIANT), (3, {2**60 + 1}::BIGINT::VARIANT),
            (4, 'x'::VARIANT)
        ) r(id, v)""",  # noqa: S608
    )
    check = ReconciliationCheck(
        "",
        None,
        "t",
        "t",
        name="c",
        aggregate=aggregate,
        aggregate_right="MAX(0)",
        difference="absolute",
    )

    assert (check(conn)["VALUE"], check.message) == (-float(value), None)


def test_a_sum_of_integers_is_exact() -> None:
    """Whatever the rows' order."""
    conn = duckdb.connect()
    conn.execute(
        "CREATE TABLE t AS SELECT (1234567890123456789 + i * 7919)::BIGINT::VARIANT AS v, i FROM range(5000) r(i)",
    )
    conn.execute("CREATE TABLE u AS FROM t ORDER BY (i * 7919) % 5003")
    check = ReconciliationCheck("", None, "t", "u", name="c", aggregate="SUM(v)", difference="absolute")

    assert check(conn)["VALUE"] == 0


@pytest.mark.parametrize(
    ("values", "total"),
    [
        (["1e38::DOUBLE", "1e38::DOUBLE"], 2e38),
        (["1e38::HUGEINT", "1e38::HUGEINT"], 2e38),
        (["340282366920938463463374607431768211455::UHUGEINT", "1::INTEGER"], 2.0**128),
    ],
)
def test_a_sum_of_numbers_of_any_size(values: list[str], total: float) -> None:
    """Beyond a HUGEINT."""
    conn = duckdb.connect()
    conn.execute(f"CREATE TABLE t AS SELECT unnest([{', '.join(f'{value}::VARIANT' for value in values)}]) AS v")

    assert SumCheck("", None, "t", "v")(conn)["VALUE"] == pytest.approx(total)


@pytest.mark.parametrize("accessor", [None, "other"])
def test_sums_that_differ_by_their_rounding_error_only_are_equal(accessor: str | None) -> None:
    """As a DOUBLE column's, https://github.com/ottogroup/koality/issues/676."""
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS other")
    for table, numbers in (
        ("t", "0.1, 0.2, 0.3, -0.6"),
        ("u", "0.3, -0.6, 0.2, 0.1"),
        ("other.u", "0.3, -0.6, 0.2, 0.1"),
    ):
        conn.execute(f"CREATE TABLE {table} AS SELECT x::DOUBLE::VARIANT AS v FROM (SELECT unnest([{numbers}]) AS x)")  # noqa: S608
    check = {"check_type": "ReconciliationCheck", "name": "c", "left_table": "t", "right_table": "u"}
    check |= {"aggregate": "SUM(v)", "upper_threshold": 0, "lower_threshold": 0}
    check |= {"right_accessor": accessor} if accessor else {}
    config = {"name": "v", "database_setup": "", "database_accessor": ""}
    executor = CheckExecutor(
        Config.model_validate({**config, "check_bundles": [{"name": "b", "checks": [check]}]}),
        duckdb_client=conn,
    )

    assert [row["VALUE"] for row in executor.run()] == [0]


@pytest.mark.parametrize("accessor", [None, "other"])
@pytest.mark.parametrize("aggregate", ["SUM(v)", "COALESCE(SUM(v), 0)", "IFNULL(-SUM(v), 0)"])
def test_sums_of_integers_have_no_rounding_error(accessor: str | None, aggregate: str) -> None:
    """So a difference within that of DOUBLEs is one."""
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS other")
    for table, last in (("t", 0), ("u", 1), ("other.u", 1)):
        values = f"{10**16}, {-(10**16)}, {5 * 10**12}, {last}"
        conn.execute(f"CREATE TABLE {table} AS SELECT x::VARIANT AS v FROM (SELECT unnest([{values}]) AS x)")  # noqa: S608
    check = {"check_type": "ReconciliationCheck", "name": "c", "left_table": "t", "right_table": "u"}
    check |= {"aggregate": aggregate, "upper_threshold": 0} | ({"right_accessor": accessor} if accessor else {})
    config = {"name": "v", "database_setup": "", "database_accessor": ""}
    executor = CheckExecutor(
        Config.model_validate({**config, "check_bundles": [{"name": "b", "checks": [check]}]}),
        duckdb_client=conn,
    )

    assert [abs(float(row["VALUE"])) for row in executor.run()] == [2e-13]


def test_text_isnt_left_out_of_a_calculated_extreme() -> None:
    """Also in a COALESCE or a CASE."""
    conn = duckdb.connect()
    conn.execute("CREATE TABLE t AS SELECT unnest([10::VARIANT, 3.5::VARIANT, '1'::VARIANT]) AS v")
    for aggregate in ("ROUND(COALESCE(MIN(v), 0), 2)", "ROUND(CASE WHEN COUNT(*) > 0 THEN MIN(v) END, 2)"):
        check = ReconciliationCheck("", None, "t", "t", name="c", aggregate=aggregate, difference="absolute")

        assert check(conn)["RESULT"] == "ERROR"
        assert "which isn't a number: cast it in the aggregate" in str(check.message)


@pytest.mark.parametrize("accessor", ["", "src"])
def test_each_of_two_tables_values_is_one_result(accessor: str) -> None:
    """An identifier's of the left table's VARIANT."""
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    rows = "SELECT unnest([1::INTEGER::VARIANT, 1::DOUBLE::VARIANT, 2::INTEGER::VARIANT]) AS v"
    conn.execute(f"CREATE TABLE {'src.' if accessor else ''}t AS {rows}")
    each = {"shop": {"column": "v", "type": "identifier", "value": "*", "each": True}}
    check = {"check_type": "ReconciliationCheck", "name": "c", "left_table": "t", "right_table": "t", "filters": each}
    check |= {"aggregate": "COUNT(*)", "upper_threshold": 0}
    config = {"name": "v", "database_setup": "", "database_accessor": accessor}
    executor = CheckExecutor(
        Config.model_validate({**config, "check_bundles": [{"name": "b", "checks": [check]}]}),
        duckdb_client=conn,
    )

    assert len(executor.run()) == 2


@pytest.mark.parametrize(
    "condition",
    [
        "COALESCE(GREATEST(v, 0), 0) < 2 AND id < 4",
        "GREATEST(LEAST(v, 10), 0) >= 0 AND id < 4",
        "CASE WHEN v > 100 THEN v ELSE 0 END < 1 AND id < 4",
        "CASE WHEN v > 100 THEN FALSE ELSE TRUE END AND id < 4",
        "COALESCE(v > 100, TRUE) AND id < 4",
        "GREATEST(v, 1) IS NOT DISTINCT FROM NULL::INTEGER AND id < 4",
    ],
)
def test_text_isnt_another_number_in_a_joined_condition(condition: str) -> None:
    """Where its comparison's NULL would be read as something else."""
    conn = duckdb.connect()
    conn.execute("CREATE TABLE t AS SELECT 'abc'::VARIANT AS v, 3 AS id")
    check = ConditionCheck("", None, "t", "c", condition)

    assert check(conn)["RESULT"] == "ERROR"
    assert "which isn't a number: cast it in the condition" in str(check.message)


def test_totals_added_up_have_a_rounding_error() -> None:
    """As they're added as DOUBLEs."""
    conn = duckdb.connect()
    conn.execute("CREATE TABLE t AS SELECT (2::BIGINT**53)::BIGINT::VARIANT AS a, 1::VARIANT AS b")
    check = ReconciliationCheck("", None, "t", "t", name="c", aggregate="SUM(a) + SUM(b) + SUM(b)")
    check.aggregate_right = f"MAX({2**53 + 2})"

    assert check(conn)["VALUE"] == 0


def test_a_sum_in_a_condition_isnt_of_the_numbers_only() -> None:
    """A condition joined with another leaves no single row out of it, so text is an error."""
    conn = duckdb.connect()
    conn.execute("CREATE TABLE t AS SELECT unnest([60::VARIANT, 'x'::VARIANT, 50::VARIANT]) AS v")
    for condition in ("SUM(v) > 100", "BOOL_AND(v > 4)"):
        aggregate = f"CASE WHEN {condition} AND COUNT(*) > 0 THEN 1 ELSE 0 END"
        check = ReconciliationCheck("", None, "t", "t", name="c", aggregate=aggregate, difference="absolute")
        assert check(conn)["RESULT"] == "ERROR"
        assert "v is a VARIANT with a value of type VARCHAR, which isn't a number: cast it in the agg" in str(
            check.message,
        )


def test_amounts_of_two_types_are_one_value() -> None:
    """Also large ones with decimals, whose DOUBLE has other digits than the DECIMAL."""
    conn = duckdb.connect()
    conn.execute(
        "CREATE TABLE t AS SELECT unnest([x::DOUBLE::VARIANT, x::DECIMAL(18, 2)::VARIANT]) AS v "
        "FROM (SELECT 1234567000.11 + i * 1000.37 AS x FROM range(500) r(i))",
    )

    conn.execute("INSERT INTO t SELECT unnest([9007199254740994::DOUBLE::VARIANT, 9007199254740994::BIGINT::VARIANT])")

    assert CountCheck("", None, "t", "v", distinct=True)(conn)["VALUE"] == 501


def test_decimals_that_are_one_double_are_two_values() -> None:
    """As in a DECIMAL column."""
    conn = duckdb.connect()
    numbers = (
        "123456789.123456789::VARIANT, 123456789.123456788::VARIANT, 123456789.123456788::DECIMAL(20, 10)::VARIANT"
    )
    conn.execute(f"CREATE TABLE t AS SELECT unnest([{numbers}]) AS v")

    assert CountCheck("", None, "t", "v", distinct=True)(conn)["VALUE"] == 2


def test_a_sum_counts_booleans_and_text_that_is_a_number_as_before() -> None:
    """As DuckDB reads them, but text not rounded."""
    conn = duckdb.connect()
    conn.execute(
        "CREATE TABLE t AS SELECT unnest([TRUE::VARIANT, FALSE::VARIANT, TRUE::VARIANT]) AS flag, '9.5'::VARIANT AS x",
    )

    assert SumCheck("", None, "t", "flag")(conn)["VALUE"] == 2
    assert SumCheck("", None, "t", "x")(conn)["VALUE"] == 28.5


#: A typed column n, and its values
_TYPED = {
    "INTEGER": "(i * 7) % 11 - 3",
    "BIGINT": "1234567890123456789 + i % 9",
    "HUGEINT": "1234567890123456789012345678::HUGEINT + i % 9",
    "DECIMAL(18, 2)": "1234567890123.11 + i * 0.1",
    "DECIMAL(8, 1)": "i * 0.1",
    "DOUBLE": "i * 0.1",
}
_CONDITIONS = [
    "{} - 1234567890123456789 = i % 9",
    "{} % 2 = 0",
    "{} % 3 * 10 = 10 AND {} + 1 > {}",
    "CAST({} + 1 AS VARCHAR) LIKE '%.%'",
    "CAST({} AS VARCHAR) = CAST(n AS VARCHAR)",
    "concat('n', {} + 1) = 'n2'",
    "{} + 0.2 = 0.3",
    "{} IN (0.1, 1234567890123456790, 2)",
    "{} IN (SELECT 2) OR {} = ANY([1, 3])",
    "{} BETWEEN 1 AND 1234567890123456791",
    "CASE WHEN {} > 1 THEN {} < 1234567890123456792 ELSE {} = 0 END",
    "{} = n AND GREATEST({}, n) = n",
    "list_sum([{}, {}]) = 2 * n",
]
_AGGREGATES = [
    "SUM({})",
    "SUM({}) / 3",
    "SUM({} + 1)",
    "SUM(DISTINCT {})",
    "AVG({})",
    "MAX({}) - MIN({})",
    "MEDIAN({})",
    "QUANTILE_DISC({}, 0.3)",
    "STDDEV({})",
    "COUNT(DISTINCT {})",
    "COUNT(DISTINCT {} + 1)",
    "COUNT(DISTINCT ({}, i % 3))",
    "ARG_MAX(i, {})",
    "SUM({}) FILTER (WHERE {} <> 2)",
    "LENGTH(STRING_AGG(CAST({} AS VARCHAR), ',' ORDER BY {}, i))",
    "geomean(abs({}) + 1)",
    "weighted_avg({}, 1)",
    "BOOL_AND({} = n)",
]


def _condition(sql: str) -> dict[str, Any]:
    return {"check_type": "ConditionCheck", "table": "t", "condition": sql}


def _aggregate(sql: str) -> dict[str, Any]:
    # The value is that of the difference: the aggregate's
    tables = {"left_table": "t", "right_table": "t", "aggregate": "MAX(0)"}
    return {"check_type": "ReconciliationCheck", **tables, "aggregate_right": sql, "difference": "absolute"}


def _values(
    columns: str,
    checks: list[dict[str, Any]],
    *,
    accessor: str = "",
    at_source: bool = False,
) -> list[float | None]:
    """Return each check's value on a table t of `columns` (SQL) of the rows i, NaN for an error."""
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    conn.execute(f"CREATE TABLE {'src.' if accessor else ''}t AS SELECT i, {columns} FROM range(40) r(i)")  # noqa: S608
    named = [{"name": f"m{index}", "lower_threshold": 0, **check} for index, check in enumerate(checks)]
    config = {"name": "v", "database_setup": "", "database_accessor": accessor}
    config |= {"defaults": {"aggregate_at_source": at_source}, "check_bundles": [{"name": "b", "checks": named}]}
    executor = CheckExecutor(Config.model_validate(config), duckdb_client=conn)
    return [math.nan if row["RESULT"] == "ERROR" else row["VALUE"] for row in executor.run()]


@READS
@pytest.mark.parametrize("type_", _TYPED)
def test_numbers_of_one_type_are_read_as_a_column_of_it(type_: str, accessor: str, at_source: bool) -> None:  # noqa: FBT001
    """Whatever the SQL does with them: https://github.com/ottogroup/koality/issues/857 and its siblings."""
    sqls = [*_CONDITIONS, *_AGGREGATES]
    checks = [
        (_condition if sql in _CONDITIONS else _aggregate)(sql.replace("{}", column)) for sql in sqls for column in "nv"
    ]
    columns = f"IF(i = 7, NULL, {_TYPED[type_]})::{type_} AS n, n::VARIANT AS v"

    values = _values(columns, checks, accessor=accessor, at_source=at_source)

    of_n, of_v = values[::2], values[1::2]
    assert dict(zip(sqls, of_v, strict=True)) == pytest.approx(dict(zip(sqls, of_n, strict=True)), rel=1e-12, abs=0)


#: Of the numbers i % 4, also of several types, or next to text
_OF_SMALL_INTEGERS = {
    "chr(65 + v) = 'B'": 0.25,
    "left('abcd', v + 1) = 'ab'": 0.25,
    "repeat('x', v) = 'xx'": 0.25,
    "[10, 20, 30, 40][v + 1] = 20": 0.25,
    "len(range(v + 1)) = 2": 0.25,
    "(v + 1) & 1 = 0": 0.5,
    "v << 1 = 2": 0.25,
    "to_days(v) = INTERVAL 2 DAY": 0.25,
    "DATE '2024-01-01' + (v + 1) > DATE '2024-01-03'": 0.5,
    "DATE '2024-01-01' + v = DATE '2024-01-02'": 0.25,
    "gcd(v, 4) = 2": 0.25,
    "v > 1 AND chr(65 + v) = 'C'": 0.25,
    "list_transform([1, 2], lambda y: y + v)[1] = 3": 0.25,
}


@READS
@pytest.mark.parametrize(
    ("value", "guard"),
    [
        ("(i % 4)::INTEGER::VARIANT", "TRUE"),
        ("(i % 4)::UBIGINT::VARIANT", "TRUE"),
        ("(i % 4)::DOUBLE::VARIANT", "TRUE"),
        ("(i % 4)::DECIMAL(8, 2)::VARIANT", "TRUE"),
        ("CASE WHEN i % 8 < 4 THEN (i % 4)::INTEGER::VARIANT ELSE (i % 4)::DOUBLE::VARIANT END", "TRUE"),
        ("CASE WHEN i < 40 THEN (i % 4)::INTEGER::VARIANT ELSE 'x'::VARIANT END", "variant_typeof(v) <> 'VARCHAR'"),
    ],
    ids=["integer", "ubigint", "double", "decimal", "mixed", "text"],
)
def test_a_whole_number_is_an_argument_that_takes_an_integer(
    value: str,
    guard: str,
    accessor: str,
    at_source: bool,  # noqa: FBT001
) -> None:
    """Also calculated with: https://github.com/ottogroup/koality/issues/858."""
    checks = [_condition(f"CASE WHEN {guard} THEN {sql} END") for sql in _OF_SMALL_INTEGERS]

    values = _values(f"{value} AS v", checks, accessor=accessor, at_source=at_source)

    assert dict(zip(_OF_SMALL_INTEGERS, values, strict=True)) == _OF_SMALL_INTEGERS


@READS
def test_numbers_of_several_types_are_exact(accessor: str, at_source: bool) -> None:  # noqa: FBT001
    """Ids, read as the type that holds all of them, also of DOUBLEs or with fractions."""
    columns = """1234567890123456789 + i AS id,
        CASE i % 3 WHEN 0 THEN id::VARIANT WHEN 1 THEN id::HUGEINT::VARIANT ELSE id::DECIMAL(19, 0)::VARIANT END AS v,
        CASE i % 4 WHEN 0 THEN 0.1::DECIMAL(5, 1)::VARIANT WHEN 1 THEN 0.1::DOUBLE::VARIANT WHEN 2
            THEN 0.1::FLOAT::VARIANT ELSE 1::VARIANT END AS x,
        CASE WHEN i % 2 = 0 THEN id::VARIANT ELSE 'x'::VARIANT END AS w,
        CASE WHEN i % 2 = 0 THEN id::VARIANT ELSE i::DOUBLE::VARIANT END AS y,
        CASE WHEN i % 2 = 0 THEN id::VARIANT ELSE 1.1::DOUBLE::VARIANT END AS z,
        0.5::DECIMAL(2, 1)::VARIANT AS half"""
    expected = [
        (_condition("v - 1234567890123456789 = i"), 1),
        (_condition("v + 1 = id + 1 AND v = id"), 1),
        (_aggregate("COUNT(DISTINCT v + 1)"), 40),
        (_aggregate("SUM(DISTINCT v) - SUM(id)"), 0),
        (_condition("y - 1234567890123456789 = i"), 0.5),
        (_condition("z - 1234567890123456789 = i"), 0.5),
        (_condition("z % 2 = 1.1"), 0.5),
        (_aggregate("COUNT(DISTINCT z + 0.5)"), 21),
        # As DOUBLEs
        (_condition("x + 0.2 = 0.3"), 0),
        (_condition("x * 10 = 1"), 0.75),
        (_aggregate("COUNT(DISTINCT x)"), 2),
        (_aggregate("COUNT(DISTINCT x * 10)"), 2),
        # Next to text
        (_condition("variant_typeof(w) <> 'VARCHAR' AND w - 1234567890123456789 = i"), 0.5),
        (_condition("CASE WHEN variant_typeof(w) <> 'VARCHAR' THEN w - 1234567890123456789 = i END"), 0.5),
        (_aggregate("COUNT(DISTINCT w + 1) FILTER (WHERE variant_typeof(w) <> 'VARCHAR')"), 20),
        (_aggregate("SUM(w - id) FILTER (WHERE variant_typeof(w) <> 'VARCHAR')"), 0),
        (_aggregate("COUNT(DISTINCT w + half) FILTER (WHERE variant_typeof(w) <> 'VARCHAR')"), 20),
        (_condition("variant_typeof(w) = 'VARCHAR' OR w % 2 = 1"), 1),
    ]

    values = _values(columns, [check for check, _ in expected], accessor=accessor, at_source=at_source)

    assert values == pytest.approx([value for _, value in expected])


@pytest.mark.parametrize(
    ("sql", "is_error"),
    [
        # A fraction has no place in a string
        ("COUNT_IF(chr(65 + v) = 'B')", True),
        ("COUNT_IF(v < 1 AND chr(65 + v) = 'A')", True),
        ("COUNT_IF(CASE WHEN v = trunc(v) THEN chr(65 + v::INTEGER) = 'A' END)", False),
        # No type holds both the ids and 1e-30
        ("VAR_POP(w)", False),
        ("COUNT(DISTINCT w)", False),
        ("COUNT(DISTINCT w + 0.5)", True),
        ("SUM(DISTINCT w)", True),
    ],
)
def test_a_number_that_no_type_holds_is_an_error(sql: str, is_error: bool) -> None:  # noqa: FBT001
    """Rather than rounded."""
    columns = "(i * 0.5)::DOUBLE::VARIANT AS v, "
    columns += "CASE WHEN i % 2 = 0 THEN (1234567890123456789 + i)::VARIANT ELSE 1e-30::DOUBLE::VARIANT END AS w"

    (value,) = _values(columns, [_aggregate(sql)])

    assert (value is not None and math.isnan(value)) == is_error


def test_a_float_is_the_double_of_its_text() -> None:
    """As in a filter: https://github.com/ottogroup/koality/issues/861."""
    conn = duckdb.connect()
    conn.execute("CREATE TABLE t AS SELECT unnest([0.1::FLOAT::VARIANT, 0.1::DOUBLE::VARIANT]) AS v")
    filters = {"v": {"column": "v", "value": 0.1}}

    assert CountCheck("", None, "t", "*", filters=filters)(conn)["VALUE"] == 2
    assert CountCheck("", None, "t", "v", distinct=True)(conn)["VALUE"] == 1
    assert DuplicateCheck("", None, "t", "v")(conn)["VALUE"] == 1
    # But a large whole one its own value, not that of its rounded text
    conn.execute("CREATE TABLE u AS SELECT unnest([123456792::FLOAT::VARIANT, 123456792::INTEGER::VARIANT]) AS v")
    assert CountCheck("", None, "u", "v", distinct=True)(conn)["VALUE"] == 1


def test_the_largest_and_smallest_float_are_the_doubles_of_their_text() -> None:
    """As they're compared, also in a FLOAT column: 29.62, not 29.6200008392334.

    https://github.com/ottogroup/koality/issues/924
    """
    conn = duckdb.connect()
    conn.execute("CREATE TABLE t AS SELECT x::VARIANT AS v, x AS f FROM (SELECT unnest([29.62, -0.1]::FLOAT[]) AS x)")
    thresholds = {"lower_threshold": -0.1, "upper_threshold": 29.62}

    for column in ("v", "f"):
        largest, smallest = MaxCheck("", None, "t", column, **thresholds), MinCheck("", None, "t", column, **thresholds)
        assert [(r["VALUE"], r["RESULT"]) for r in (largest(conn), smallest(conn))] == [
            (29.62, "SUCCESS"),
            (-0.1, "SUCCESS"),
        ]


def test_a_sum_of_decimals_is_exact() -> None:
    """As that of a DECIMAL column, also of long ones and next to integers."""
    conn = duckdb.connect()
    conn.execute(
        "CREATE TABLE t AS SELECT unnest([0.1::DECIMAL(3, 1), 0.2::DECIMAL(3, 1), NULL]) AS n, n::VARIANT AS v, "
        "unnest([1234567890123456789::VARIANT, 0.000000000000000001::DECIMAL(38, 18)::VARIANT, "
        "(-1234567890123456789)::VARIANT]) AS w",
    )

    assert SumCheck("", None, "t", "v")(conn)["VALUE"] == 0.3
    assert AverageCheck("", None, "t", "v")(conn)["VALUE"] == AverageCheck("", None, "t", "n")(conn)["VALUE"]
    assert SumCheck("", None, "t", "w")(conn)["VALUE"] == 1e-18


def test_a_config_s_validation_reads_no_rows() -> None:
    """Nor shows its explain the kinds of numbers there are, but SQL that binds."""
    conn = duckdb.connect()
    conn.execute("CREATE TABLE t AS SELECT 1::VARIANT AS v, error('read')::INTEGER AS n WHERE FALSE")
    conn.execute("CREATE VIEW u AS SELECT CASE WHEN random() >= 0 THEN error('read') END::VARIANT AS v FROM range(1)")
    checks = [{"name": "c", "lower_threshold": 1, **_condition("chr(65 + v) = 'B'")}]
    checks += [{"name": "r", "lower_threshold": 1, **_aggregate("SUM(v) / MAX(ascii(chr(65 + v)))")}]
    checks = [{**check, **{key: "u" for key in check if "table" in key}} for check in checks]
    config = {"name": "v", "database_setup": "", "database_accessor": "", "defaults": {}}
    executor = CheckExecutor(
        Config.model_validate({**config, "check_bundles": [{"name": "b", "checks": checks}]}),
        duckdb_client=conn,
    )

    assert executor.find_missing_columns() == []
    assert len(explain(executor.config, executor)["checks"]) == 2
    assert [row["RESULT"] for row in executor.run()] == ["ERROR", "ERROR"]


def test_the_kinds_are_those_of_the_filtered_rows() -> None:
    """Other days' text leaves the day's integers what they are."""
    conn = duckdb.connect()
    conn.execute(
        "CREATE TABLE t AS SELECT DATE '2024-01-10' AS d, 1::INTEGER::VARIANT AS v "
        "UNION ALL SELECT DATE '2024-01-09', 'x'::VARIANT",
    )

    check = ConditionCheck("", None, "t", "c", "chr(65 + v) = 'B'", filters=DAY)

    assert check(conn)["VALUE"] == 1


def test_two_tables_in_other_databases_have_each_their_kinds() -> None:
    """Whose aggregates are computed there (`left_accessor`)."""
    conn = duckdb.connect()
    for name, type_ in (("one", "BIGINT"), ("two", "HUGEINT")):
        conn.execute(f"ATTACH ':memory:' AS {name}")
        conn.execute(
            f"CREATE TABLE {name}.t AS SELECT (1234567890123456789 + i)::{type_}::VARIANT AS v FROM range(9) r(i)",  # noqa: S608
        )
    sides = {"left_table": "t", "right_table": "t", "left_accessor": "one", "right_accessor": "two"}
    sides |= {"difference": "absolute", "upper_threshold": 0}
    checks = [
        {"check_type": "ReconciliationCheck", "name": name, **sides, "aggregate": left, "aggregate_right": right}
        for name, left, right in (
            ("one", "SUM(v - 1234567890123456789)", "SUM(v % 1234567890123456789)"),
            ("two", "MAX(27)", "SUM(v) % 99"),
        )
    ]
    config = {"name": "v", "database_setup": "", "database_accessor": "", "defaults": {}}
    executor = CheckExecutor(
        Config.model_validate({**config, "check_bundles": [{"name": "b", "checks": checks}]}),
        duckdb_client=conn,
    )

    assert [row["VALUE"] for row in executor.run()] == [0, 0]


@READS
@pytest.mark.parametrize("text", [False, True], ids=["numbers", "text"])
def test_every_function_reads_numbers_of_several_types(accessor: str, at_source: bool, text: bool) -> None:  # noqa: FBT001
    """Also one whose argument isn't the first, or an ORDER BY: https://github.com/ottogroup/koality/issues/859."""
    aggregates = [
        *("SUM(add({}, 1))", "SUM(subtract({}, 1))", "SUM(multiply({}, 2))", "SUM(divide({}, 2))", "SUM(@{})"),
        *("SUM(mod(7, {}))", "SUM(roundbankers({}, 1))", "SUM(list_sum([{}, {}]))", "LIST_SUM(LIST({} * 2))"),
        *("ARG_MIN(i, {})", "MIN_BY(i, {})", "FIRST(i ORDER BY {}, i)", "COUNT(DISTINCT ({}, i % 2))"),
        *("APPROX_COUNT_DISTINCT({})", "ENTROPY({})", "len(map_keys(HISTOGRAM({})))", "SUM(DISTINCT {})"),
        *("regr_slope({}, i)", "geomean({} + 2)"),
    ]
    number = "((i % 5) * 0.75 - 1.25)"
    of_v = f"CASE i % 3 WHEN 0 THEN {number}::DOUBLE::VARIANT WHEN 1 THEN {number}::DECIMAL(8, 2)::VARIANT "
    of_v += f"ELSE {number}::FLOAT::VARIANT END"
    columns = f"IF(i % 7 = 6 AND {text}, NULL, {number})::DOUBLE AS n, IF(n IS NULL, 'x'::VARIANT, {of_v}) AS v"
    checks = [
        _aggregate(aggregate.replace("{}", "(CASE WHEN variant_typeof(v) <> 'VARCHAR' THEN v END)" if text else "v"))
        for aggregate in aggregates
    ]

    values = _values(columns, checks, accessor=accessor, at_source=at_source)

    expected = _values(columns, [_aggregate(aggregate.replace("{}", "n")) for aggregate in aggregates])
    assert dict(zip(aggregates, values, strict=True)) == pytest.approx(dict(zip(aggregates, expected, strict=True)))


@READS
def test_a_guard_keeps_text_out_of_a_function_of_integers(accessor: str, at_source: bool) -> None:  # noqa: FBT001
    """In conditions joined by AND or OR, of which DuckDB evaluates both."""
    columns = "CASE WHEN i % 4 = 0 THEN 'x'::VARIANT ELSE (i % 4)::VARIANT END AS v"
    expected = {
        "variant_typeof(v) <> 'VARCHAR' AND chr(64 + v) = 'C'": 0.25,
        "variant_typeof(v) = 'VARCHAR' OR chr(64 + v) = 'C'": 0.5,
        "variant_typeof(v) <> 'VARCHAR' AND DATE '2024-01-01' + (v + 1) > DATE '2024-01-03'": 0.5,
        "variant_typeof(v) <> 'VARCHAR' AND gcd(v, 2) = 2": 0.25,
    }

    values = _values(columns, [_condition(sql) for sql in expected], accessor=accessor, at_source=at_source)

    assert dict(zip(expected, values, strict=True)) == expected


def test_aggregates_between_decimals_and_their_products_arent_cut() -> None:
    """DuckDB interpolates within a DECIMAL's digits, and multiplies within its width."""
    columns = """IF(i < 2, (0.1 * (i + 1))::DECIMAL(3, 1)::VARIANT, NULL) AS v,
        IF(i < 2, v, 'x'::VARIANT) AS w, 99999999.99::DECIMAL(10, 2)::VARIANT AS p"""
    expected = {
        "MEDIAN(v)": 0.15,
        "QUANTILE_CONT(v, 0.5)": 0.15,
        "MAD(v)": 0.05,
        "MEDIAN(v * 2)": 0.3,
        "MEDIAN(w) FILTER (WHERE i < 2)": 0.15,
        "MAX(p * p)": 99999999.99**2,
    }

    values = _values(columns, [_aggregate(sql) for sql in expected])

    assert dict(zip(expected, values, strict=True)) == pytest.approx(expected)


def test_many_variants_are_read_by_one_query() -> None:
    """Whatever the combinations of their values' types."""
    names = [f"c{index}" for index in range(12)]
    kinds = "CASE (hash(i) // {n}) % 4 WHEN 0 THEN 1::VARIANT WHEN 1 THEN 0.5::DOUBLE::VARIANT "
    kinds += "WHEN 2 THEN 0.1::DECIMAL(3, 1)::VARIANT ELSE 'x'::VARIANT END AS {name}"
    conn = duckdb.connect()
    columns = ", ".join(kinds.format(n=4**index, name=name) for index, name in enumerate(names))
    conn.execute(f"CREATE TABLE t AS SELECT i, {columns} FROM range(2000) r(i)")  # noqa: S608
    guards = " AND ".join(f"variant_typeof({name}) <> 'VARCHAR'" for name in names)
    check = ConditionCheck("", None, "t", "c", f"NOT ({guards}) OR {' + '.join(names)} > 1")

    assert check(conn)["VALUE"] == 1
    ((_, row),) = check.variant_kinds.items()
    assert len(row) == 12 * len(Numbers._fields)


@pytest.mark.parametrize(
    ("numbers", "added"),
    [
        ("BIGINT", "2.5::DOUBLE"),
        ("DECIMAL(3, 1)", "2.55::DOUBLE"),
        ("DECIMAL(3, 1)", "1.2500::DECIMAL(10, 4)"),
        ("INTEGER", "'x'"),
        # Which the DOUBLEs that the check compares would round (https://github.com/ottogroup/koality/issues/923)
        ("BIGINT", "12345678901234567.5::DECIMAL(18, 1)"),
        ("DOUBLE", "9007199254740993::BIGINT"),
    ],
)
def test_a_value_added_since_its_type_was_looked_up_is_an_error(numbers: str, added: str) -> None:
    """Rather than rounded: the lookup is another query than the check's."""
    conn = duckdb.connect()
    conn.execute(f"CREATE TABLE t AS SELECT 2::{numbers}::VARIANT AS v")
    check = ReconciliationCheck("", None, "t", "t", name="c", aggregate="SUM(v + 1)", difference="absolute")
    check.read_rows = lambda query: conn.execute(query).fetchall()
    check.read_column_types(conn)
    check.read_rows = None
    assert conn.execute(check.query).fetchall()[0][0] == 0

    conn.execute(f"INSERT INTO t SELECT {added}::VARIANT")

    with pytest.raises(duckdb.InvalidInputException, match="Not comparable: v is a VARIANT"):
        conn.execute(check.query)


@pytest.mark.parametrize("sql", ["v > 2", "isnan(v)"])
def test_a_nan_next_to_a_long_id_is_an_error_that_names_it(sql: str) -> None:
    """Which no type of the long id holds (https://github.com/ottogroup/koality/issues/924)."""
    conn = duckdb.connect()
    conn.execute("CREATE TABLE t AS SELECT unnest([9007199254740993::VARIANT, 3::VARIANT, 'nan'::DOUBLE::VARIANT]) v")
    check = ConditionCheck("", None, "t", "c", sql)

    assert check(conn)["RESULT"] == "ERROR"
    assert "v is a VARIANT with a value of type DOUBLE, nan, which HUGEINT doesn't hold" in str(check.message)


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        # Text that is a number is one, also of the type of the others
        ("SUM(tx) FILTER (WHERE i < 3)", 8.5),
        ("SUM(tx * 2) FILTER (WHERE i < 3)", 17),
        ("SUM(td) FILTER (WHERE i < 2)", 1.75),
        # Sums that the type of the numbers wouldn't hold: of ids and 0.30000000000000004, which a DOUBLE would round,
        # and of 30 decimals
        ("SUM(a) FILTER (WHERE i < 2000) / 1234567890123456789", math.nan),
        ("SUM(b)", 3703500),
        # Of a DECIMAL(38, 18) and an id, as DECIMALs of one decimal
        ("SUM(ld) FILTER (WHERE i < 2) - 123456789012345678901", 1.5),
        # A sum of numbers that no type holds, which a DOUBLE would round
        ("SUM(odd) FILTER (WHERE i < 2)", math.nan),
        ("SUM(w) FILTER (WHERE i < 2)", math.nan),
        ("AVG(w) FILTER (WHERE i < 2)", math.nan),
        # A product with more than 38 decimals, which a DOUBLE would round
        ("SUM(d * d)", math.nan),
        ("COUNT_IF(d * d > 1)", math.nan),
    ],
)
def test_numbers_are_read_as_a_type_that_holds_them_and_their_sums(sql: str, expected: float) -> None:
    """Or it's an error, not a rounded result."""
    columns = """[1::VARIANT, 2::VARIANT, '5.5'::VARIANT][i % 3 + 1] AS tx,
        [1.5::DECIMAL(4, 1)::VARIANT, '0.25'::VARIANT][i % 2 + 1] AS td,
        IF(i = 0, 0.30000000000000004::DOUBLE::VARIANT, 1234567890123456789::VARIANT) AS a,
        1234.5::DECIMAL(38, 30)::VARIANT AS b,
        IF(i = 0, 1.5::DECIMAL(38, 18)::VARIANT, 123456789012345678901::VARIANT) AS ld,
        IF(i = 0, 1e-30::DOUBLE::VARIANT, 1234567890123456789::VARIANT) AS w,
        IF(i = 0, 1e-30::DOUBLE::VARIANT, 9007199254740993::VARIANT) AS odd,
        1.00000000000000000001::DECIMAL(22, 20)::VARIANT AS d"""
    conn = duckdb.connect()
    conn.execute(f"CREATE TABLE t AS SELECT i, {columns} FROM range(3000) r(i)")  # noqa: S608
    check = ReconciliationCheck(
        "",
        None,
        "t",
        "t",
        name="c",
        aggregate="MAX(0)",
        aggregate_right=sql,
        difference="absolute",
    )

    value = check(conn)["VALUE"]

    assert (math.nan if value is None else value) == pytest.approx(expected, nan_ok=True)


@pytest.mark.parametrize(
    ("sql", "typed"),
    [
        # A // is whole, as DuckDB divides the integers it reads VARIANTs as, also of DECIMALs and DOUBLEs
        ("SUM(v // 2)", "SUM(trunc(n / 2))"),
        ("SUM(w // 2)", "SUM(trunc(n / 2))"),
        # A DECIMAL column next to a VARIANT is read as it is
        ("MEDIAN(d) + 0 * SUM(x) FILTER (WHERE variant_typeof(x) <> 'VARCHAR')", "MEDIAN(d)"),
        # The FLOAT and the DOUBLE 0.1 are one value, also next to text
        ("cardinality(histogram(f))", "COUNT(DISTINCT f)"),
        # The text of DECIMALs, with the decimals of their type
        ("COUNT_IF(concat('x', dv) = concat('x', nd2))", "COUNT(*)"),
        # An ORDER BY that calculates
        ("quantile_cont(0.5 ORDER BY v + 0)", "quantile_cont(0.5 ORDER BY n + 0)"),
        ("quantile_cont(0.5 ORDER BY tn + 0)", "quantile_cont(0.5 ORDER BY n::DOUBLE + 0)"),
        # Integers from 2^53, which a DOUBLE doesn't tell from the next
        ("COUNT_IF(big + 1 > nb)", "COUNT_IF(nb + 1 > nb)"),
        ("SUM(big) - SUM(nb)", "SUM(nb) - SUM(nb)"),
        # Compared with a UHUGEINT, which DuckDB compares with a HUGEINT as DOUBLEs
        ("COUNT_IF(id = u)", "COUNT_IF((1152921504606846976 + i)::BIGINT = u)"),
        # A sum of exact DECIMALs next to text, of which the DOUBLEs' sum isn't taken
        ("SUM(dec) + SUM(x) FILTER (WHERE i > 0) - SUM(nd)", "SUM(x::INTEGER) FILTER (WHERE i > 0)"),
        # Integers that a DOUBLE holds next to numbers that no other type holds
        ("COUNT_IF(us * 2 > 1)", "COUNT_IF(IF(i = 0, 1e-05, 1700000000123456) * 2 > 1)"),
        ("SUM(us) - 39 * 1700000000123456", "SUM(IF(i = 0, 1e-05, 1700000000123456)) - 39 * 1700000000123456"),
        # Integers next to a NaN, which a DOUBLE holds
        ("COUNT_IF(nan > 0)", "COUNT_IF(IF(i = 0, 'nan'::DOUBLE, i) > 0)"),
        # The largest of VARIANTs that aren't a column, by their numbers
        (
            "MAX(m['k']) FILTER (WHERE variant_typeof(m['k']) <> 'VARCHAR')",
            "MAX(IF(i % 3 = 0, n::INTEGER, n)) FILTER (WHERE i % 3 <> 2)",
        ),
    ],
)
def test_functions_of_variants_are_those_of_their_type(sql: str, typed: str) -> None:
    """And of other columns as they are."""
    columns = """(i * 0.5)::DECIMAL(6, 1) AS n, n::VARIANT AS v, n::DOUBLE::VARIANT AS w,
        IF(i % 2 = 0, 1.5, 2.0)::DECIMAL(3, 1) AS d, IF(i = 0, 'x'::VARIANT, i::VARIANT) AS x,
        [0.1::FLOAT::VARIANT, 0.1::DOUBLE::VARIANT, 'x'::VARIANT][i % 3 + 1] AS f,
        (10::HUGEINT ** 24 * (i % 2 + 1))::HUGEINT AS nb, nb::VARIANT AS big,
        (1152921504606846976 + i)::BIGINT::VARIANT AS id, (1152921504606846976 + i + 1)::UHUGEINT AS u,
        (12345678901234.11 + i)::DECIMAL(20, 2) AS nd, nd::VARIANT AS dec,
        (i * 0.5)::DECIMAL(8, 2) AS nd2, nd2::VARIANT AS dv, CAST(n AS VARCHAR)::VARIANT AS tn,
        IF(i = 0, 1e-05::DOUBLE::VARIANT, 1700000000123456::VARIANT) AS us,
        IF(i = 0, 'nan'::DOUBLE::VARIANT, i::VARIANT) AS nan,
        MAP {'k': [n::INTEGER::VARIANT, n::DOUBLE::VARIANT, 'x'::VARIANT][i % 3 + 1]} AS m"""

    assert _values(columns, [_aggregate(sql)]) == pytest.approx(_values(columns, [_aggregate(typed)]))


@pytest.mark.parametrize(
    ("number", "digits"),
    [("1.5e20::DOUBLE", 21), ("1e-05::DOUBLE", 1), ("12345.5::DOUBLE", 5), ("1234567890123456789", 19)],
)
def test_the_digits_of_a_number_are_those_of_its_value(number: str, digits: int) -> None:
    """Also of a float that DuckDB writes with an exponent."""
    conn = duckdb.connect()
    conn.execute(f"CREATE TABLE t AS SELECT {number}::VARIANT AS v")

    (row,) = conn.execute(numbers_query(["v"], "t")).fetchall()

    assert Numbers(*row).digits == digits


@pytest.mark.parametrize(("at_source", "accessor"), [(False, ""), (False, "src"), (True, "src")])
def test_numbers_from_1e19_that_differ_by_a_fraction_are_different_values(at_source: bool, accessor: str) -> None:  # noqa: FBT001
    """Not rounded to the next integer (https://github.com/ottogroup/koality/issues/922)."""
    numbers = "100000000000000000007::HUGEINT, 100000000000000000006.75::DECIMAL(38, 2)"
    columns = f"[{numbers}, 100000000000000000007.25::DECIMAL(38, 2), 5][i % 4 + 1]::VARIANT AS v"
    counts = [
        {"check_type": check_type, "table": "t", "check_column": "v", "metric_name": f"c{index}", "lower_threshold": 0}
        for index, check_type in enumerate(["DistinctRatioCheck", "DuplicateCheck"])
    ]
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    conn.execute(f"CREATE TABLE {'src.' if accessor else ''}t AS SELECT {columns} FROM range(40) r(i)")  # noqa: S608
    checks = [
        *counts,
        *(
            {**_condition(sql), "name": f"m{n}", "lower_threshold": 0.1}
            for n, sql in enumerate(["v = 100000000000000000007", "v >= 100000000000000000007"])
        ),
    ]
    config = {"name": "v", "database_setup": "", "database_accessor": accessor}
    config |= {"defaults": {"aggregate_at_source": at_source}, "check_bundles": [{"name": "b", "checks": checks}]}

    rows = CheckExecutor(Config.model_validate(config), duckdb_client=conn).run()

    # 4 values of 10 rows each, 36 of which repeat one
    assert [row["VALUE"] for row in rows] == pytest.approx([0.1, 36, 0.25, 0.5])


def test_a_filter_selects_the_numbers_told_apart_as_its_value() -> None:
    """As an identifier filter's `each` of its distinct values does: by 18 decimals, also next to a long id."""
    conn = duckdb.connect()
    conn.execute("CREATE TABLE t AS SELECT unnest([2::VARIANT, 2.00000000000000000001::DECIMAL(38, 20)::VARIANT]) AS v")
    selected = _variant_condition("v", "IN", [9007199254740993, 2])

    found = conn.execute(f"SELECT COUNT(DISTINCT {distinct_key('v')}), COUNT_IF({selected}) FROM t").fetchone()  # noqa: S608

    assert found == (1, 2)


def test_a_set_s_numbers_are_constants() -> None:
    """Computed once, not per row: a set of many isn't a query of many times its size."""
    for numbers in ([2**60 + index for index in range(1000)], [index * 10**8 for index in range(1000)]):
        assert len(_variant_condition("v", "IN", numbers)) < 150 * len(numbers)


def test_a_number_s_key_mentions_its_column_a_few_times() -> None:
    """Which a nested GREATEST or LEAST repeats (https://github.com/ottogroup/koality/issues/899)."""
    assert distinct_key("qq").count("qq") <= 24


@pytest.mark.parametrize("column", ["v", "w"])
def test_a_nested_greatest_or_least_is_written_once_per_argument(column: str) -> None:
    """Its SQL grows with its depth, not exponentially, and is the numbers' (https://github.com/ottogroup/koality/issues/899)."""
    numbers = "CASE WHEN i % 3 = 0 THEN (i * 1.5)::DOUBLE::VARIANT ELSE i::VARIANT END"
    columns = f"{numbers} AS v, IF(i % 4 = 0, 'x'::VARIANT, {numbers}) AS w, i * IF(i % 3 = 0, 1.5, 1) AS n"
    nested = "GREATEST(LEAST(GREATEST(LEAST(GREATEST(LEAST({}, 50), 0), 40), 1), 30), 2)"
    condition = f"i % 4 <> 0 AND {nested} > 3"
    started = time.monotonic()

    of_variant, of_double = _values(columns, [_condition(condition.format(column)), _condition(condition.format("n"))])

    assert time.monotonic() - started < 20
    assert of_variant == of_double == pytest.approx(0.7)
    conn = duckdb.connect()
    conn.execute(f"CREATE TABLE t AS SELECT {columns} FROM range(40) r(i)")  # noqa: S608

    def type_of(sql: str) -> str | None:
        try:
            return str(conn.execute(f"DESCRIBE SELECT {sql} FROM t").fetchall()[0][1])  # noqa: S608
        except duckdb.Error:
            return None

    shallow = len(reads_numbers(f"GREATEST(LEAST({column}, 50), 0) > 3", type_of, "cast it"))
    # 3 times as deep
    assert len(reads_numbers(f"{nested.format(column)} > 3", type_of, "cast it")) < 4 * shallow


@pytest.mark.parametrize(
    ("operator", "value", "expected"),
    [
        ("=", [5], [False, True, False]),
        ("IN", [5, 7], [False, True, False]),
        (">", [5], [True, False, False]),
        # Of more digits than a DECIMAL has: as a DOUBLE, as before
        ("<", ["0.1234567890123456789012345678901234567890"], [False, False, False]),
    ],
)
def test_a_number_beyond_a_double_or_a_decimal_is_compared_as_before(
    operator: str,
    value: list[object],
    expected: list[bool],
) -> None:
    """A BIGNUM beyond a DOUBLE isn't an error, nor a value of more digits than a DECIMAL's cut to a DOUBLE's."""
    conn = duckdb.connect()
    big = "('1' || repeat('0', 400))::BIGNUM::VARIANT"
    conn.execute(
        f"CREATE TABLE t AS SELECT unnest([{big}, 5::VARIANT, 0.123456789012345679::DECIMAL(18, 18)::VARIANT]) v",
    )

    found = conn.execute(f"SELECT list({_variant_condition('v', operator, value)}) FROM t").fetchone()  # noqa: S608

    assert found == (expected,)


def test_the_numbers_of_conditions_are_computed_on_one_connection() -> None:
    """Not a connection of each, which takes time to open, e.g. for each value of an `each`."""
    _variant_condition("v", "=", [1])
    connection = _connection()
    _variant_condition("v", "=", [2])

    assert _connection() is connection


def test_a_number_beyond_a_double_is_compared_as_before() -> None:
    """Whose key can't be computed: the SQL is still made, soon, also of many others."""
    started = time.monotonic()

    assert str(10**400) in _variant_condition("v", "IN", [*range(5000), 10**400])
    assert time.monotonic() - started < 3


def test_a_float_beyond_a_hugeint_is_the_double_of_it() -> None:
    """Not told apart by the digits of its text (https://github.com/ottogroup/koality/issues/922)."""
    conn = duckdb.connect()
    floats = "2e38::FLOAT::VARIANT, (2e38::FLOAT)::DOUBLE::VARIANT"
    conn.execute(f"CREATE TABLE t AS SELECT unnest([{floats}, 5::VARIANT]) AS v")

    assert conn.execute(f"SELECT COUNT(DISTINCT {distinct_key('v')}) FROM t").fetchone() == (2,)  # noqa: S608


def test_a_lookup_that_fails_is_the_check_s_error() -> None:
    """E.g. of a lost connection, rather than a result of rounded ids."""
    conn = duckdb.connect()
    conn.execute("CREATE TABLE t AS SELECT (1234567890123456789 + i)::VARIANT AS v FROM range(9) r(i)")
    check = ConditionCheck("", None, "t", "c", "v - 1234567890123456789 < 9")

    class Lost:
        """A connection that is lost while the numbers are looked up."""

        def __getattr__(self, name: str) -> Any:  # noqa: ANN401
            return getattr(conn, name)

        def execute(self, query: str, *args: Any) -> Any:  # noqa: ANN401
            if "koality_kind_0" in query:
                message = "IO Error: connection reset"
                raise duckdb.IOException(message)
            return conn.execute(query, *args)

        sql = query = execute

    result = check(Lost())  # ty: ignore[invalid-argument-type]

    assert (result["RESULT"], "connection reset" in str(check.message)) == ("ERROR", True)


def test_a_value_the_condition_leaves_out_is_no_error_of_the_lookup() -> None:
    """Which would end the caller's transaction."""
    conn = duckdb.connect()
    conn.execute("CREATE TABLE t AS SELECT unnest(['1', '{bad']) AS x")
    conn.execute("BEGIN")
    condition = "CASE WHEN x = '1' THEN CAST(x AS JSON)::VARIANT + 1 = 2 ELSE TRUE END"

    assert ConditionCheck("", None, "t", "c", condition)(conn)["VALUE"] == 1


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        # A CASE's VARIANT that is compared with text, whose conditions compare numbers
        ("COUNT_IF(CASE WHEN v > 4.6 THEN 'high' ELSE v END = 'high')", 30),
        ("COUNT_IF(COALESCE(NULLIF(v, 2), 'none') = 'none')", 1),
        ("COUNT_IF(lower(CASE WHEN v > 4.6 THEN v END) IS NULL)", 10),
        # An ordered-set aggregate's ORDER BY is its value
        ("percentile_disc(0.5) WITHIN GROUP (ORDER BY v DESC)", 10),
        ("percentile_cont(0.5) WITHIN GROUP (ORDER BY h) - 10000000000", 19.5),
        # Integers whose product a BIGINT doesn't hold, and those next to an infinity, which is an error
        ("SUM(h * h) - SUM((10000000000 + i)::HUGEINT * (10000000000 + i))", 0),
        ("SUM(f - id) FILTER (WHERE i > 0)", 0),
        ("COUNT_IF(i > 0 AND f - id = 0)", 39),
        ("COUNT_IF(f - id = 0)", math.nan),
        # FLOATs as their text, also next to DOUBLEs, as a SumCheck sums them
        ("SUM(fl) - SUM(fo) + 40", 0),
        ("COUNT_IF(fl * 10 = i * 2 OR fl * 10 = i)", 40),
        # The most frequent of ids next to text and DOUBLEs, by their own values
        ("MODE(w) FILTER (WHERE i < 6) - 1234567890123456789", 1),
        # Next to a VARIANT that can't be looked up, e.g. of a volatile function
        ("COUNT_IF(i > 0 AND f - id = 0 OR (CASE WHEN random() >= 0 THEN i END)::VARIANT = w)", 39),
    ],
)
def test_sql_that_reads_variants_otherwise_is_as_of_their_numbers(sql: str, expected: float) -> None:
    """Of numbers of one type, of several, next to text, or that no one type holds."""
    columns = """(i * 0.5)::DOUBLE::VARIANT AS v, (10000000000 + i)::HUGEINT::VARIANT AS h,
        1234567890123456789 + i AS id, IF(i = 0, 'inf'::DOUBLE::VARIANT, id::VARIANT) AS f,
        IF(i % 2 = 0, (0.2 * i)::FLOAT::VARIANT, (0.1 * i)::DOUBLE::VARIANT) AS fl, (0.2 * i)::FLOAT::VARIANT AS fo,
        CASE WHEN i = 0 THEN 'x'::VARIANT WHEN i IN (1, 2) THEN 1.5::DOUBLE::VARIANT
            ELSE (id - i + 1)::VARIANT END AS w"""

    (value,) = _values(columns, [_aggregate(sql)])

    # NaN for an error: of an infinity read as an integer
    assert value == pytest.approx(expected, nan_ok=True)
