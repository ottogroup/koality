# Copyright (c) 2026 koality maintainers
"""RelChangeCheck's values on DuckDB data (https://github.com/ottogroup/koality/issues/451)."""

import datetime as dt
import math
from typing import Any

import duckdb
import pytest

from koality.executor import CheckExecutor
from koality.models import Config

pytestmark = pytest.mark.integration

DAY = "2024-01-29"  # a Monday

# 4 weeks before the checked day: shop A sells 100 on Mondays and 10 on every other day; shop B 1 a day. The checked
# Monday, A sells 150 in two orders (one without a customer); B has a NULL amount.
ORDERS = """
CREATE TABLE {p}orders (d DATE, shop VARCHAR, customer VARCHAR, amount DOUBLE);
INSERT INTO {p}orders
    SELECT DATE '2024-01-01' + CAST(i AS INTEGER), 'A', 'c' || (i % 3), IF(i % 7 = 0, 100, 10)
    FROM range(28) t(i);
INSERT INTO {p}orders SELECT DATE '2024-01-01' + CAST(i AS INTEGER), 'B', 'b', 1 FROM range(28) t(i);
INSERT INTO {p}orders VALUES
    (DATE '{day}', 'A', 'c0', 50), (DATE '{day}', 'A', NULL, 100), (DATE '{day}', 'B', 'b', NULL);
"""


def _run(accessor: str, check: dict[str, Any], sql: str = ORDERS) -> dict[str, Any]:
    conn = duckdb.connect()
    if accessor:
        conn.execute(f"ATTACH ':memory:' AS {accessor}")
    conn.execute(sql.format(p=f"{accessor}." if accessor else "", day=DAY))
    config = Config.model_validate(
        {
            "name": "rel_change",
            "database_setup": "",
            "database_accessor": accessor,
            "defaults": {
                "table": "orders",
                "filters": {"day": {"column": "d", "value": DAY, "type": "date"}},
                "lower_threshold": -0.5,
                "upper_threshold": 0.5,
                "rolling_days": 28,
            },
            "check_bundles": [{"name": "b", "checks": [{"check_type": "RelChangeCheck", **check}]}],
        },
    )
    (result,) = CheckExecutor(config, duckdb_client=conn, send_alerts=False).run()
    return result


@pytest.fixture(params=["", "src"], ids=["direct", "fetched"])
def accessor(request: pytest.FixtureRequest) -> str:
    """Run without a database_accessor (the check reads DuckDB), and with one (koality fetches the window's rows)."""
    return request.param


SHOP_A = {"shop": {"column": "shop", "value": "A", "type": "identifier"}}
# Shop A's sums of the 28 days before: 4 Mondays of 100, 24 days of 10
A_AVERAGE = (4 * 100 + 24 * 10) / 28


@pytest.mark.parametrize(
    ("check", "value"),
    [
        # 150 against the average of every day
        ({"check_column": "amount", "aggregate": "sum", "filters": SHOP_A}, (150 - A_AVERAGE) / A_AVERAGE),
        # Against the 4 Mondays before only
        ({"check_column": "amount", "aggregate": "sum", "period": 7, "filters": SHOP_A}, 0.5),
        # The same weekday of the last 2 weeks
        ({"check_column": "amount", "aggregate": "sum", "period": 7, "rolling_days": 14, "filters": SHOP_A}, 0.5),
        ({"check_column": "amount", "aggregate": "max", "period": 7, "filters": SHOP_A}, 0.0),
        ({"check_column": "amount", "aggregate": "min", "period": 7, "filters": SHOP_A}, -0.5),
        ({"check_column": "amount", "aggregate": "avg", "period": 7, "filters": SHOP_A}, -0.25),
        # 1 customer (NULL isn't counted) against 1 a day; 2 rows, 1 customer value against 1 a day
        ({"check_column": "customer", "aggregate": "distinct_count", "filters": SHOP_A}, 0.0),
        ({"check_column": "customer", "aggregate": "count", "filters": SHOP_A}, 0.0),
        ({"check_column": "*", "aggregate": "count", "filters": SHOP_A}, 1.0),
        # Both shops: 3 rows against 2 a day
        ({"check_column": "*", "aggregate": "count"}, 0.5),
    ],
)
def test_values(accessor: str, check: dict[str, Any], value: float) -> None:
    """The day's aggregate's change from the average of the days compared with, rounded to 9 decimals."""
    result = _run(accessor, check)

    assert result["VALUE"] == pytest.approx(value, abs=1e-9)


def test_a_null_aggregate_of_the_day_fails(accessor: str) -> None:
    """Shop B's only amount of the day is NULL: no sum to compare, which fails (not a change of -1)."""
    filters = {"shop": {"column": "shop", "value": "B", "type": "identifier"}}
    result = _run(accessor, {"check_column": "amount", "aggregate": "sum", "filters": filters})

    assert (result["VALUE"], result["RESULT"]) == (None, "FAIL")


# Sums per day: 0 on the days before, then the checked day's
ZERO = """
CREATE TABLE {p}orders (d DATE, amount DOUBLE);
INSERT INTO {p}orders SELECT DATE '{day}' - CAST(i AS INTEGER), 0 FROM range(1, 8) t(i);
INSERT INTO {p}orders VALUES (DATE '{day}', {amount});
"""


@pytest.mark.parametrize(
    ("amount", "value", "result"),
    [(0, 0.0, "SUCCESS"), (5, math.inf, "FAIL"), (-5, -math.inf, "FAIL")],
)
def test_from_an_average_of_0(accessor: str, amount: float, value: float, result: str) -> None:
    """From 0 to something isn't no change (https://github.com/ottogroup/koality/issues/443): infinite, signed."""
    outcome = _run(
        accessor,
        {"check_column": "amount", "aggregate": "sum", "rolling_days": 7},
        ZERO.replace("{amount}", str(amount)),
    )

    assert (outcome["VALUE"], outcome["RESULT"]) == (value, result)


def test_an_increase_from_a_negative_average_is_positive(accessor: str) -> None:
    """Divided by the average's absolute value: from -10 to -5 is +50%, not -50%."""
    sql = """
    CREATE TABLE {p}orders (d DATE, amount DOUBLE);
    INSERT INTO {p}orders VALUES (DATE '2024-01-28', -10), (DATE '{day}', -5);
    """
    result = _run(accessor, {"check_column": "amount", "aggregate": "sum", "rolling_days": 1}, sql)

    assert result["VALUE"] == 0.5


def test_without_history_the_value_is_null(accessor: str) -> None:
    """No day to compare with (e.g. a new table): NULL, which fails until there is history."""
    sql = "CREATE TABLE {p}orders (d DATE, amount DOUBLE); INSERT INTO {p}orders VALUES (DATE '{day}', 5);"
    result = _run(accessor, {"check_column": "amount", "aggregate": "sum"}, sql)

    assert (result["VALUE"], result["RESULT"]) == (None, "FAIL")


def test_diagnostics_list_the_days_compared(accessor: str) -> None:
    """A failed check lists the day's aggregate and those of the days it was compared with, the latest first."""
    check = {"check_column": "amount", "aggregate": "sum", "period": 7, "filters": SHOP_A, "upper_threshold": 0.1}

    result = _run(accessor, check)

    assert result["RESULT"] == "FAIL"
    days = [dt.date(2024, 1, day) for day in (29, 22, 15, 8, 1)]
    values = [150.0, 100.0, 100.0, 100.0, 100.0]
    assert result["DIAGNOSTICS"] == {
        "description": "The sum per day",
        "rows": [{"day": day, "value": value} for day, value in zip(days, values, strict=True)],
    }


def test_diagnostics_leave_out_days_without_an_aggregate(accessor: str) -> None:
    """A day before whose sum is NULL isn't listed: the average left it out."""
    sql = """
    CREATE TABLE {p}orders (d DATE, amount DOUBLE);
    INSERT INTO {p}orders VALUES (DATE '2024-01-27', 10), (DATE '2024-01-28', NULL), (DATE '{day}', 30);
    """
    result = _run(accessor, {"check_column": "amount", "aggregate": "sum", "rolling_days": 2}, sql)

    assert (result["VALUE"], result["RESULT"]) == (2.0, "FAIL")
    assert result["DIAGNOSTICS"]["rows"] == [
        {"day": dt.date(2024, 1, 29), "value": 30.0},
        {"day": dt.date(2024, 1, 27), "value": 10.0},
    ]


def test_a_small_change_is_not_rounded_away(accessor: str) -> None:
    """A change of +0.0004 crosses an upper_threshold of 0 (https://github.com/ottogroup/koality/issues/584)."""
    sql = """
    CREATE TABLE {p}orders (d DATE, amount DOUBLE);
    INSERT INTO {p}orders VALUES (DATE '{day}' - INTERVAL 1 DAY, 10000), (DATE '{day}', 10004);
    """
    check = {"aggregate": "sum", "check_column": "amount", "rolling_days": 1, "upper_threshold": 0}

    result = _run(accessor, check, sql)

    assert (result["VALUE"], result["RESULT"]) == (pytest.approx(0.0004), "FAIL")


@pytest.mark.parametrize("aggregate", ["avg", "max", "sum"])
def test_unchanged_doubles_are_no_change(accessor: str, aggregate: str) -> None:
    """The floating-point error of an average of DOUBLEs isn't a change (https://github.com/ottogroup/koality/issues/584)."""
    sql = """
    CREATE TABLE {p}orders (d DATE, amount DOUBLE);
    INSERT INTO {p}orders SELECT DATE '{day}' - CAST(i AS INTEGER), 0.1 FROM range(4) t(i);
    """
    check = {
        "aggregate": aggregate,
        "check_column": "amount",
        "rolling_days": 3,
        "lower_threshold": 0,
        "upper_threshold": 0,
    }

    result = _run(accessor, check, sql)

    assert (result["VALUE"], result["RESULT"]) == (0, "SUCCESS")


@pytest.mark.parametrize(
    ("check", "value", "result"),
    [
        # A count of 0 against the days before, as a RelCountChangeCheck's
        ({"check_column": "*", "aggregate": "count"}, -1.0, "FAIL"),
        ({"check_column": "customer", "aggregate": "distinct_count"}, -1.0, "FAIL"),
        # NULL without rows: passes without a value
        ({"check_column": "amount", "aggregate": "sum"}, None, "SUCCESS"),
        ({"check_column": "amount", "aggregate": "max"}, None, "SUCCESS"),
    ],
)
def test_a_count_of_a_day_without_rows_is_0_with_missing_data_pass(
    accessor: str,
    check: dict[str, Any],
    value: float | None,
    result: str,
) -> None:
    """With `missing_data: pass`, a count is compared as -100%, as in a RelCountChangeCheck.

    https://github.com/ottogroup/koality/issues/638
    """
    history = ORDERS[: ORDERS.index("INSERT INTO {p}orders VALUES")]

    checked = _run(accessor, {**check, "missing_data": "pass"}, sql=history)

    assert (checked["VALUE"], checked["RESULT"]) == (value, result)


def test_diagnostics_show_a_count_of_0_on_a_day_without_rows(accessor: str) -> None:
    """The checked day the count failed on is in the diagnostics, as 0 (https://github.com/ottogroup/koality/issues/638)."""
    history = ORDERS[: ORDERS.index("INSERT INTO {p}orders VALUES")]

    checked = _run(accessor, {"check_column": "*", "aggregate": "count", "missing_data": "pass"}, sql=history)

    assert checked["RESULT"] == "FAIL"
    assert checked["DIAGNOSTICS"]["rows"][:2] == [
        {"day": dt.date(2024, 1, 29), "value": 0.0},
        {"day": dt.date(2024, 1, 28), "value": 2.0},
    ]
