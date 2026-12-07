# Copyright (c) 2026 koality maintainers
"""ReconciliationCheck: the difference of an aggregate between two tables, e.g. a load's target against its source."""

from typing import Any

import duckdb
import pytest

from koality.executor import CheckExecutor
from koality.explain import explain
from koality.models import Config

pytestmark = pytest.mark.integration

TABLES = """
CREATE TABLE {p}staging AS SELECT * FROM (VALUES
    (DATE '2024-01-10', 'A', 10.0),
    (DATE '2024-01-10', 'A', 30.0),
    (DATE '2024-01-10', 'B', 0.0),
    (DATE '2024-01-11', 'A', 99.0)
) v(d, shop, amount);
CREATE TABLE {p}mart AS SELECT * FROM (VALUES
    (DATE '2024-01-10', 'A', 10.0),
    (DATE '2024-01-10', 'A', 32.0),
    (DATE '2024-01-10', 'B', 0.0)
) v(day, shop, revenue);
"""


@pytest.fixture(params=["", "src"], ids=["direct", "fetched"])
def accessor(request: pytest.FixtureRequest) -> str:
    """Run without a database_accessor (the check reads DuckDB), and with one (koality fetches the rows)."""
    return request.param


def _check(**options: Any) -> dict[str, Any]:  # noqa: ANN401
    return {
        "check_type": "ReconciliationCheck",
        "left_table": "staging",
        "right_table": "mart",
        "name": "amount_difference",
        "aggregate": "SUM(amount)",
        "aggregate_right": "SUM(revenue)",
        "filters_left": {"day": {"column": "d", "value": "2024-01-10", "type": "date"}},
        "filters_right": {"day": {"column": "day", "value": "2024-01-10", "type": "date"}},
        **options,
    }


def _config(accessor: str, *checks: dict[str, Any]) -> Config:
    return Config.model_validate(
        {
            "name": "reconciliation",
            "database_setup": "",
            "database_accessor": accessor,
            "defaults": {},
            "check_bundles": [{"name": "b", "checks": list(checks)}],
        },
    )


def _run(accessor: str, *checks: dict[str, Any]) -> list[dict]:
    conn = duckdb.connect()
    if accessor:
        conn.execute(f"ATTACH ':memory:' AS {accessor}")
    conn.execute(TABLES.format(p=f"{accessor}." if accessor else ""))
    return CheckExecutor(_config(accessor, *checks), duckdb_client=conn, send_alerts=False).run()


@pytest.mark.parametrize(("difference", "value"), [("relative", 0.05), ("absolute", 2.0)])
def test_difference_of_the_right_aggregate_from_the_left(accessor: str, difference: str, value: float) -> None:
    """The day's sums, 40 and 42: relative (42 - 40) / 40, absolute 42 - 40; the result's DATE is the left's day."""
    (result,) = _run(accessor, _check(difference=difference, lower_threshold=-1, upper_threshold=5))

    assert (result["METRIC_NAME"], result["VALUE"], result["RESULT"]) == (
        "amount_difference",
        pytest.approx(value),
        "SUCCESS",
    )
    assert (result["TABLE"], result["DATE"], result["COLUMN"]) == ("staging_VS_mart", "2024-01-10", "*")


@pytest.mark.parametrize(
    ("aggregate_right", "value", "result"),
    [
        # Both 0: no difference
        ("SUM(revenue) FILTER (WHERE shop = 'B')", 0.0, "SUCCESS"),
        # A left aggregate of 0 against another: no relative difference, which fails
        ("SUM(revenue)", None, "FAIL"),
    ],
)
def test_a_left_aggregate_of_zero(aggregate_right: str, value: float | None, result: str) -> None:
    """0 if the right one is 0 too, else NULL."""
    check = _check(
        aggregate="SUM(amount) FILTER (WHERE shop = 'B')",
        aggregate_right=aggregate_right,
        upper_threshold=1,
    )

    (row,) = _run("", check)

    assert (row["VALUE"], row["RESULT"]) == (value, result)


def test_a_failed_check_shows_both_aggregates(accessor: str) -> None:
    """Its diagnostics are the left and right aggregates."""
    (result,) = _run(accessor, _check(upper_threshold=0.01))

    assert result["RESULT"] == "FAIL"
    assert result["DIAGNOSTICS"] == {
        "description": "The left (right) aggregate",
        "rows": [{"left": 40.0, "right": 42.0}],
    }


def test_an_aggregate_of_more_than_one_row_errors() -> None:
    """A column that isn't aggregated has a value per row: an error, not one of them compared."""
    (result,) = _run("", _check(aggregate="amount", aggregate_right="revenue", upper_threshold=1))

    assert result["RESULT"] == "ERROR"


def test_missing_data_of_either_table(accessor: str) -> None:
    """A day without rows in the right table is its missing data."""
    check = _check(filters_right={"day": {"column": "day", "value": "2024-01-11", "type": "date"}}, upper_threshold=1)

    (result,) = _run(accessor, check)

    assert (result["METRIC_NAME"], result["TABLE"]) == ("data_exists", "mart")


def test_shared_filters_and_the_same_table(accessor: str) -> None:
    """A table against itself with other filters, e.g. a shop's share of the day's sum: (40 - 40) / 40."""
    check = {
        "check_type": "ReconciliationCheck",
        "left_table": "staging",
        "right_table": "staging",
        "name": "shop_a_difference",
        "aggregate": "COUNT(*)",
        "filters": {"day": {"column": "d", "value": "2024-01-10", "type": "date"}},
        "filters_right": {"shop": {"column": "shop", "value": "A"}},
        "upper_threshold": 0,
    }

    (result,) = _run(accessor, check)

    assert result["VALUE"] == pytest.approx((2 - 3) / 3)


def test_fetches_the_named_columns_or_all() -> None:
    """With an accessor, each table's `columns_left`/`columns_right` (and filter columns), or all of them."""
    named = explain(_config("src", _check(columns_left=["amount"], columns_right=["revenue"])))
    queries = {entry["table"]: entry["query"] for entry in named["fetch_queries"]}
    assert "SELECT amount, d\n" in queries["staging"]
    assert "SELECT day, revenue\n" in queries["mart"]

    every = explain(_config("src", _check()))
    assert all("SELECT *\n" in entry["query"] for entry in every["fetch_queries"])


def test_a_struct_field_by_placeholder(accessor: str) -> None:
    """`{column:info.amount}` is the field however it's fetched, also without `columns_left` listing it."""
    conn = duckdb.connect()
    p = f"{accessor}." if accessor else ""
    if accessor:
        conn.execute(f"ATTACH ':memory:' AS {accessor}")
    conn.execute(f"CREATE TABLE {p}l AS SELECT {{'amount': 4.0}} AS info, 1.0 AS info_amount")
    conn.execute(f"CREATE TABLE {p}r AS SELECT 5.0 AS amount")
    check = {
        "check_type": "ReconciliationCheck",
        "left_table": "l",
        "right_table": "r",
        "name": "d",
        "aggregate": "SUM({column:info.amount})",
        "aggregate_right": "SUM(amount)",
        "columns_left": ["info_amount"],
        "difference": "absolute",
        "upper_threshold": 10,
    }

    (result,) = CheckExecutor(_config(accessor, check), duckdb_client=conn, send_alerts=False).run()

    assert result["VALUE"] == 1.0
