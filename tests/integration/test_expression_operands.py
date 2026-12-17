# Copyright (c) 2026 koality maintainers
"""A column that is an expression with an operator is read as one value, next to a check's own operators.

As the same table's column with its values is, in each place a check reads a column
(https://github.com/ottogroup/koality/issues/871).
"""

from typing import Any

import duckdb
import pytest

from koality.executor import CheckExecutor
from koality.models import Config

pytestmark = pytest.mark.integration

#: Each expression with the name of the column that has its values
EXPRESSIONS = {
    "NOT a": "not_a",
    "a OR b": "a_or_b",
    "a IS NULL": "a_is_null",
    "a IS DISTINCT FROM false": "a_distinct",
    "id - 5": "less",
    "id % 4": "rest",
    "id > 4": "above",
    "-amount": "negative",
    "shop || '-x'": "shop_x",
    "CASE WHEN id > 2 THEN id END": "some",
    "ts + INTERVAL 1 HOUR": "later",
    "day_before + 1": "d",
}
_COMPUTED = ", ".join(f"({expression}) AS {name}" for expression, name in EXPRESSIONS.items())
ORDERS = f"""
CREATE TABLE src.orders AS SELECT *, {_COMPUTED}
FROM (
    SELECT DATE '2024-01-10' - CAST(i // 10 AS INTEGER) - 1 AS day_before, i AS id, i * 1.5 AS amount,
           'S' || (i % 3) AS shop,
           CASE WHEN i % 4 > 0 THEN i % 3 = 0 END AS a, i % 5 = 0 AS b,
           TIMESTAMP '2024-01-10 08:00:00' - INTERVAL (i) HOUR AS ts
    FROM range(20) t(i)
);
CREATE TABLE src.others AS SELECT * REPLACE (amount + (id % 2) AS amount, -amount - (id % 2) AS negative)
FROM src.orders WHERE id % 7 > 0;
"""  # noqa: S608
FAILING = {"lower_threshold": 100, "upper_threshold": 200}
CROSSED = {"lower_threshold": -200, "upper_threshold": -100}
_TABLES = {"left_table": "orders", "right_table": "others"}

CHECKS: list[dict[str, Any]] = [
    *(
        {"check_type": "NullRatioCheck", "check_column": column}
        for column in ("NOT a", "a OR b", "a IS NULL", "id - 5")
    ),
    *({"check_type": "DuplicateCheck", "check_column": column} for column in ("a OR b", "id % 4", "-amount")),
    {"check_type": "DuplicateCheck", "check_column": "k", "check_columns": ["NOT a", "id % 4"]},
    *({"check_type": "DistinctRatioCheck", "check_column": column} for column in ("a OR b", "id % 4")),
    *({"check_type": "CountCheck", "check_column": column} for column in ("a OR b", "CASE WHEN id > 2 THEN id END")),
    {"check_type": "CountCheck", "check_column": "id % 4", "distinct": True},
    *(
        {"check_type": check_type, "check_column": column}
        for check_type in ("AverageCheck", "SumCheck", "MinCheck", "MaxCheck", "StddevCheck")
        for column in ("id - 5", "-amount")
    ),
    {"check_type": "IqrOutlierCheck", "check_column": "id - 5", "interval_days": 1, "how": "both"}
    | {"iqr_factor": 1.5, "min_history": 1},
    {"check_type": "QuantileCheck", "check_column": "id - 5", "quantile": 0.3},
    {"check_type": "StringLengthCheck", "check_column": "shop || '-x'", "aggregate": "max"},
    {"check_type": "RegexMatchCheck", "check_column": "shop || '-x'", "regex_to_match": "S1-x"},
    {"check_type": "RangeRatioCheck", "check_column": "id - 5", "min_value": -2, "max_value": 3},
    {"check_type": "OccurrenceCheck", "check_column": "a OR b", "max_or_min": "max"},
    *(
        {"check_type": "ValueSetCheck", "check_column": column, "direction": direction, **values}
        for column, value_set in (("a OR b", [True]), ("id % 4", [1, 2]), ("shop || '-x'", ["S1-x"]))
        for direction in ("values_in_set", "set_in_values")
        for values in ({"value_set": value_set}, {"reference_days": 2})
    ),
    {"check_type": "RollingValuesInSetCheck", "check_column": "id % 4", "value_set": [1, 2]},
    {"check_type": "RelCountChangeCheck", "check_column": "a OR b", "rolling_days": 2},
    {"check_type": "RelChangeCheck", "check_column": "id - 5", "rolling_days": 2, "aggregate": "avg"},
    {"check_type": "DriftCheck", "check_column": "a OR b", "reference_days": 2, "method": "psi"},
    {"check_type": "DriftCheck", "check_column": "id - 5", "reference_days": 2, "method": "ks"},
    {"check_type": "FreshnessCheck", "check_column": "ts + INTERVAL 1 HOUR", "unit": "hours"},
    {
        "check_type": "LagCheck",
        "start_column": "ts",
        "end_column": "ts + INTERVAL 1 HOUR",
        "quantile": 0.5,
        "unit": "minutes",
    },
    {"check_type": "ConditionCheck", "name": "c", "condition": "{column:id - 5} * 2 > 4 AND NOT {column:a OR b}"},
    {"check_type": "ConditionCheck", "name": "c", "condition": "id >= 4", "columns": ["a OR b", "id % 4"]},
    {"check_type": "CustomSqlCheck", "name": "c", "sql": "SELECT SUM({column:id - 5} * 2) FROM {table} {where}"},
    {"check_type": "ReconciliationCheck", "name": "r", "aggregate": "SUM({column:id - 5} * 2)", **_TABLES},
    *(
        {"check_type": "MatchRateCheck", "check_column": "id", "join_columns": columns, **_TABLES}
        for columns in (["id - 5"], ["-amount"], ["id - 5", "shop || '-x'"], ["a OR b", "id"])
    ),
    {"check_type": "RowDiffCheck", "join_columns": ["id - 5"], "compare_columns": ["-amount", "a OR b"], **_TABLES},
]
MODES = [("", False), ("src", False), ("src", True)]


def _result(check: dict[str, Any], accessor: str, filters: dict[str, Any], *, at_source: bool) -> tuple[Any, ...]:
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    conn.execute(ORDERS)
    if not accessor:
        conn.execute("USE src")
    config = Config.model_validate(
        {
            "name": "operands",
            "database_accessor": accessor,
            "defaults": {"filters": filters, "aggregate_at_source": at_source},
            "check_bundles": [
                {"name": "b", "checks": [check if "left_table" in check else {"table": "orders", **check}]},
            ],
        },
    )
    results = CheckExecutor(config, duckdb_client=conn, send_alerts=False).run()
    return [(r["IDENTIFIER"], r["RESULT"], r["VALUE"], _values(r.get("DIAGNOSTICS"))) for r in results]


def _values(diagnostics: Any) -> Any:  # noqa: ANN401
    """Return the `diagnostics`' rows and keys without their names, which are the configured columns'."""
    if not isinstance(diagnostics, dict):
        return diagnostics
    return [
        [[_named(value) for value in row.values()] for row in diagnostics.get(part) or []] for part in ("rows", "keys")
    ]


def _named(value: Any) -> Any:  # noqa: ANN401
    """Return the configuration `value` with the column of each expression's values instead of it."""
    if isinstance(value, dict):
        return {key: _named(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_named(item) for item in value]
    if isinstance(value, str):
        for expression, name in EXPRESSIONS.items():
            value = name if value == expression else value.replace(f"{{column:{expression}}}", f"{{column:{name}}}")
    return value


def _id(check: dict[str, Any]) -> str:
    return "-".join(str(value) for value in check.values() if value not in ("orders", "others"))


@pytest.mark.parametrize("thresholds", [FAILING, CROSSED], ids=["below", "above"])
@pytest.mark.parametrize("check", CHECKS, ids=_id)
def test_a_check_of_an_expression_is_that_of_a_column_with_its_values(
    check: dict[str, Any],
    thresholds: dict[str, float],
) -> None:
    """Its value, its diagnostics and failing rows' keys, however it's computed."""
    day = {"day": {"column": "d", "value": "2024-01-10", "type": "date"}}
    # An expression isn't a name's part
    check = {**({} if "name" in check else {"metric_name": "m"}), **check, **thresholds}
    if "left_table" not in check:
        check["diagnostics"] = {"key_columns": ["id", "a OR b", "id - 5"]}

    for accessor, at_source in MODES:
        expected = _result(_named(check), accessor, day, at_source=at_source)
        assert expected[0][1] != "ERROR"
        assert _result(check, accessor, day, at_source=at_source) == expected


@pytest.mark.parametrize(
    ("column", "settings"),
    [
        ("a OR b", {"value": True}),
        ("a OR b", {"value": None, "operator": "!="}),
        ("a IS NULL", {"value": False}),
        ("NOT a", {"value": [True, False], "operator": "IN"}),
        ("id > 4", {"value": True}),
        # Weaker than the filter's own comparison (https://github.com/ottogroup/koality/issues/915)
        ("a IS DISTINCT FROM false", {"value": False}),
        ("id > 4", {"value": [False], "operator": "IN"}),
        ("id % 4", {"value": [1, 2], "operator": "NOT IN"}),
        ("shop || '-x'", {"value": "%1-x", "operator": "LIKE"}),
        ("shop || '-x'", {"value": "S1-x"}),
        ("shop || '-x'", {"value": ["S1-x", "S2-x"], "each": True}),
        ("shop || '-x'", {"value": "*", "each": True}),
        ("a OR b", {"value": "*", "each": True}),
        ("CASE WHEN id > 2 THEN id END", {"value": 3, "operator": ">"}),
        ("day_before + 1", {"value": "2024-01-10", "type": "date"}),
    ],
)
def test_a_filter_on_an_expression_is_that_of_a_column_with_its_values(column: str, settings: dict[str, Any]) -> None:
    """Next to another filter, also an identifier's, of which each value is a result."""
    check = {"check_type": "SumCheck", "check_column": "amount", **FAILING}
    type_ = "identifier" if "each" in settings else "other"
    filters = {
        "low": {"column": "id", "value": 16, "operator": "<"},
        "f": {"column": column, "type": type_, **settings},
    }

    for accessor, at_source in MODES:
        expected = _result(check, accessor, _named(filters), at_source=at_source)
        assert expected
        names = [name.replace("a_or_b", "a OR b").replace("shop_x", "shop || '-x'") for name, *_ in expected]
        found = _result(check, accessor, filters, at_source=at_source)
        assert [result[1:] for result in found] == [result[1:] for result in expected]
        assert [name.split("=")[-1] for name, *_ in found] == [name.split("=")[-1] for name in names]


_COMMENTED = "SELECT SUM( -- shifted ids.\n{column:id - 5} * 2) FROM {table} WHERE id < 20"
_ORDERED = "SELECT id FROM {table} ORDER BY {column:id + 1 DESC NULLS FIRST} LIMIT 1"
_ALIASED = "SELECT COUNT(*) FROM {table} x JOIN {table} y ON x.{column:id::VARCHAR} = y.{column:id::VARCHAR}"


@pytest.mark.parametrize("accessor", ["", "src"])
@pytest.mark.parametrize(
    ("check", "expected"),
    [
        ({"check_type": "SumCheck", "check_column": "DISTINCT id"}, ("SUCCESS", 190)),
        ({"check_type": "CustomSqlCheck", "name": "m", "sql": _ALIASED}, ("FAIL", 20)),
        # Not after a comment's dot, but after a dot before a comment
        ({"check_type": "CustomSqlCheck", "name": "m", "sql": _COMMENTED}, ("SUCCESS", 180)),
        ({"check_type": "CustomSqlCheck", "name": "m", "sql": _ALIASED.replace("x.", "x. /* id */ ")}, ("FAIL", 20)),
        ({"check_type": "CustomSqlCheck", "name": "m", "sql": _ORDERED}, ("FAIL", 19)),
        ({"check_type": "NullRatioCheck", "check_column": "a, b"}, ("ERROR", None)),
    ],
)
def test_what_is_not_a_value_or_is_after_a_dot_stays_as_written(
    accessor: str,
    check: dict[str, Any],
    expected: tuple[str, float | None],
) -> None:
    """In parentheses it would be another value, or an error (https://github.com/ottogroup/koality/issues/871)."""
    check = {**({} if "name" in check else {"metric_name": "m"}), **check, **FAILING}

    ((_, *result, _),) = _result(check, accessor, {}, at_source=False)

    assert tuple(result) == expected


@pytest.mark.parametrize("accessor", ["", "src"])
def test_a_left_join_expression_of_a_column_named_as_the_right_table_s(accessor: str) -> None:
    """Is computed in the left table's rows, not the right one's (https://github.com/ottogroup/koality/issues/871)."""
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    conn.execute("CREATE TABLE src.l AS SELECT 1 AS in_right_table, 2 AS koality_join_0")
    conn.execute("CREATE TABLE src.r AS SELECT 2 AS k")
    if not accessor:
        conn.execute("USE src")
    check = {
        "check_type": "MatchRateCheck",
        "check_column": "k",
        "left_table": "l",
        "right_table": "r",
        "join_columns_left": ["in_right_table + 1"],
        "join_columns_right": ["k"],
        "lower_threshold": 1,
    }
    config = Config.model_validate(
        {"name": "m", "database_accessor": accessor, "check_bundles": [{"name": "b", "checks": [check]}]},
    )

    (result,) = CheckExecutor(config, duckdb_client=conn, send_alerts=False).run()

    assert (result["RESULT"], result["VALUE"]) == ("SUCCESS", 1.0)


@pytest.mark.parametrize(("column", "name"), [("upper(shop)", "upper_shop"), ("id::VARCHAR", "id_VARCHAR")])
def test_an_expression_s_check_is_named_by_its_words(column: str, name: str) -> None:
    """Without a `metric_name`, as a name of the query (https://github.com/ottogroup/koality/issues/916)."""
    check = {"check_type": "NullRatioCheck", "check_column": column, "upper_threshold": 0.5}
    day = {"day": {"column": "d", "value": "2024-01-10", "type": "date"}}

    for accessor, at_source in MODES:
        conn = duckdb.connect()
        conn.execute("ATTACH ':memory:' AS src")
        conn.execute(ORDERS)
        if not accessor:
            conn.execute("USE src")
        config = Config.model_validate(
            {
                "name": "named",
                "database_accessor": accessor,
                "defaults": {"filters": day, "aggregate_at_source": at_source},
                "check_bundles": [{"name": "b", "checks": [{"table": "orders", **check}]}],
            },
        )
        (result,) = CheckExecutor(config, duckdb_client=conn, send_alerts=False).run()
        assert (result["METRIC_NAME"], result["RESULT"], result["VALUE"]) == (f"{name}_null_ratio", "SUCCESS", 0)
