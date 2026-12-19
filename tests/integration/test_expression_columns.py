# Copyright (c) 2026 koality maintainers
"""Expressions as columns, on fetched rows as in DuckDB itself (https://github.com/ottogroup/koality/issues/860)."""

from typing import Any

import duckdb
import pytest

from koality.executor import CheckExecutor, create_checks, data_requirements
from koality.models import Config

pytestmark = pytest.mark.integration

ORDERS = """
CREATE TABLE src.orders AS
SELECT DATE '2024-01-10' AS d, i AS id, 'S' || (i % 2) AS shop, 'DE' AS country, i * 1.5 AS amount,
       {'x': i} AS info, [i, i + 1] AS items, i AS "my-col", i AS "Größe",
       i AS "user"
FROM range(10) t(i);
INSERT INTO src.orders BY NAME SELECT * REPLACE (d - 1 AS d) FROM src.orders;
"""

EXPRESSIONS = [
    ("id % 2", 0),
    ("id%2", 1),
    ("ID + 1", 2),
    ("-id", -3),
    ("CASE WHEN id > 3 THEN 1 ELSE 0 END", 1),
    ("id IS NULL", False),
    ("shop LIKE 'S0'", True),
    ("id BETWEEN 1 AND 3", True),
    ("shop || country", "S1DE"),
    ("shop || '.x'", "S1.x"),
    ("amount * 1.5", 4.5),
    ("info.x % 2", 1),
    ("info['x']", 3),
    ("items[1] % 2", 1),
    ('"my-col" % 2', 1),
    ("Größe % 2", 1),
    ("(id)", 3),
    ("CAST(id AS INT) % 2", 1),
    # Not the session's user, which DuckDB reads where there's no such column
    ("\"user\" || '-' || shop", "3-S1"),
    ("user || '-' || shop", "3-S1"),
    # Not `id = 1 OR (id = 2 = TRUE)`, of all days
    ("id < 2 OR id > 8", True),
    ("id > 2 and id < 8", False),
]


def _run(check: dict[str, Any], accessor: str, *, aggregate_at_source: bool = False) -> tuple[Any, ...]:
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    conn.execute(ORDERS)
    if not accessor:
        conn.execute("USE src")
    day = {"column": "d", "value": "2024-01-10", "type": "date"}
    config = Config.model_validate(
        {
            "name": "expressions",
            "database_accessor": accessor,
            "defaults": {"table": "orders", "filters": {"day": day}, "aggregate_at_source": aggregate_at_source},
            "check_bundles": [{"name": "b", "checks": [check]}],
        },
    )
    executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)
    (result,) = executor.run()
    return result["RESULT"], result["VALUE"], result.get("DIAGNOSTICS"), executor.checks[0].keys_error


@pytest.mark.parametrize(("column", "value"), EXPRESSIONS)
def test_a_filter_column_that_is_an_expression(column: str, value: object) -> None:
    """Selects the same rows of the fetched table, whichever columns the other checks read."""
    check = {
        "check_type": "SumCheck",
        "check_column": "amount",
        "lower_threshold": 0.5,
        "filters": {"f": {"column": column, "value": value}},
    }

    direct = _run(check, "")

    assert direct[0] == "SUCCESS"
    assert _run(check, "src") == direct
    assert _run(check, "src", aggregate_at_source=True) == direct


@pytest.mark.parametrize(("accessor", "at_source"), [("", False), ("src", False), ("src", True)])
def test_an_expression_with_and_is_compared_by_its_type(accessor: str, at_source: bool) -> None:  # noqa: FBT001
    """A DATE is before noon of its day, not cut to it: as without parentheses around the expression."""
    column = "CASE WHEN id > 3 AND id < 6 THEN d ELSE d END"
    check = {
        "check_type": "SumCheck",
        "check_column": "amount",
        "lower_threshold": 0.5,
        "filters": {"f": {"column": column, "operator": "<", "value": "2024-01-10 12:00:00"}},
    }

    assert _run(check, accessor, aggregate_at_source=at_source)[:2] == ("SUCCESS", 67.5)


@pytest.mark.parametrize("column", [*(column for column, _ in EXPRESSIONS), "id > 3", "id = 1 OR id = 2"])
def test_a_key_column_that_is_an_expression(column: str) -> None:
    """Also a comparison, which a filter column can't be."""
    check = {
        "check_type": "RangeRatioCheck",
        "check_column": "amount",
        "max_value": 12,
        "lower_threshold": 1,
        "diagnostics": {"key_columns": ["id", column]},
    }

    direct = _run(check, "")

    assert direct[0] == "FAIL"
    assert direct[2]["keys"][0]["id"] == 9
    assert _run(check, "src") == direct


def test_a_quoted_column_named_like_a_function_is_fetched_quoted() -> None:
    """As BigQuery reads `current_date` as the function, also of a table with such a column; plain, it is meant so."""
    filters = {
        "a": {"column": '"current_date" || \'-\' || "user"', "value": "x"},
        "b": {"column": "id + day(current_date)", "value": 1},
    }
    check = {"check_type": "CountCheck", "table": "orders", "check_column": "*", "lower_threshold": 1}
    config = Config.model_validate(
        {
            "name": "expressions",
            "database_accessor": "src",
            "check_bundles": [{"name": "b", "checks": [{**check, "filters": filters}]}],
        },
    )

    requirements = data_requirements(create_checks(config))

    # Each quoted as written (https://github.com/ottogroup/koality/issues/972)
    assert requirements["orders"]["columns"] == {'"current_date"', '"user"', "id"}


def test_the_fetch_selects_the_columns_an_expression_reads() -> None:
    """Not the expression, nor every column of the table."""
    check = {
        "check_type": "NullRatioCheck",
        "check_column": "amount",
        "upper_threshold": 0,
        "filters": {"even": {"column": "id % 2", "value": 0}},
    }
    config = Config.model_validate(
        {
            "name": "expressions",
            "database_accessor": "src",
            "defaults": {"table": "orders"},
            "check_bundles": [{"name": "b", "checks": [check]}],
        },
    )

    assert data_requirements(create_checks(config))["orders"]["columns"] == {"amount", "id"}
