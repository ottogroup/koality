# Copyright (c) 2026 koality maintainers
"""Every check type on a VARIANT column of numbers of several types, against a DOUBLE column of the same numbers.

DuckDB rounds a VARIANT's numbers to integers to calculate with them, and tells equal ones of two types apart
(https://github.com/ottogroup/koality/issues/851).
"""

from typing import Any

import duckdb
import pytest

from koality.checks import ConditionCheck, CountCheck, ReconciliationCheck, SumCheck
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
