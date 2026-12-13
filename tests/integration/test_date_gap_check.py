# Copyright (c) 2026 koality maintainers
"""DateGapCheck: the days of a window without rows (https://github.com/ottogroup/koality/issues/453)."""

import datetime as dt
from typing import Any

import duckdb
import pytest
from pydantic import ValidationError

from koality.exceptions import DatabaseError
from koality.executor import CheckExecutor, create_checks
from koality.explain import explain, to_text
from koality.models import Config

pytestmark = pytest.mark.integration

# Shop A every day from 2024-01-01 to 2024-01-10 but 2024-01-04; shop B on 2024-01-09 and twice on 2024-01-10
ORDERS = """
CREATE TABLE {p}orders (d TIMESTAMP, shop VARCHAR);
INSERT INTO {p}orders
    SELECT TIMESTAMP '2024-01-01 08:00:00' + INTERVAL (i) DAY, 'A' FROM range(10) t(i) WHERE i <> 3;
INSERT INTO {p}orders VALUES
    (TIMESTAMP '2024-01-09 10:00:00', 'B'), (TIMESTAMP '2024-01-10 10:00:00', 'B'),
    (TIMESTAMP '2024-01-10 11:00:00', 'B'),
    -- After the checked day: not in the window
    (TIMESTAMP '2024-01-12 10:00:00', 'B');
CREATE TABLE {p}empty_orders (d DATE, shop VARCHAR);
"""


def _config(accessor: str, *checks: dict[str, Any], **defaults: object) -> Config:
    return Config.model_validate(
        {
            "name": "gaps",
            "database_setup": "",
            "database_accessor": accessor,
            "defaults": {
                "table": "orders",
                "filters": {"day": {"column": "d", "value": "2024-01-10", "type": "date"}},
                "upper_threshold": 0,
                **defaults,
            },
            "check_bundles": [{"name": "b", "checks": list(checks)}],
        },
    )


@pytest.fixture(params=["", "src"], ids=["direct", "fetched"])
def accessor(request: pytest.FixtureRequest) -> str:
    """Run without a database_accessor (the check reads DuckDB), and with one (koality fetches the rows per day)."""
    return request.param


def _executor(accessor: str, *checks: dict[str, Any], **defaults: object) -> CheckExecutor:
    conn = duckdb.connect()
    if accessor:
        conn.execute(f"ATTACH ':memory:' AS {accessor}")
    conn.execute(ORDERS.format(p=f"{accessor}." if accessor else ""))
    return CheckExecutor(_config(accessor, *checks, **defaults), duckdb_client=conn, send_alerts=False)


def _run(accessor: str, *checks: dict[str, Any], **defaults: object) -> list[dict]:
    return _executor(accessor, *checks, **defaults).run()


@pytest.mark.parametrize(
    ("check", "value", "days"),
    [
        # 2024-01-01 to 2024-01-10: only 2024-01-04 has no rows
        ({"window_days": 10}, 2 - 1, [dt.date(2024, 1, 4)]),
        # From 2023-12-30: and the two days before the table's first
        ({"window_days": 12}, 3, [dt.date(2023, 12, 30), dt.date(2023, 12, 31), dt.date(2024, 1, 4)]),
        # Only the checked day
        ({"window_days": 1}, 0, []),
        # Shop B's rows: none before 2024-01-09
        (
            {"window_days": 4, "filters": {"shop": {"column": "shop", "value": "B"}}},
            2,
            [dt.date(2024, 1, 7), dt.date(2024, 1, 8)],
        ),
    ],
)
def test_counts_the_days_of_the_window_without_rows(
    accessor: str,
    check: dict[str, Any],
    value: int,
    days: list[dt.date],
) -> None:
    """The days up to the checked day without rows of the other filters; a failed check lists them."""
    (result,) = _run(accessor, {"check_type": "DateGapCheck", **check})

    assert (result["METRIC_NAME"], result["COLUMN"], result["VALUE"]) == ("d_gap_days", "d", value)
    assert result["RESULT"] == ("FAIL" if value else "SUCCESS")
    if value:
        assert result["DIAGNOSTICS"] == {"description": "Days without rows", "rows": [{"day": day} for day in days]}


def test_a_day_with_fewer_than_min_rows_is_a_gap(accessor: str) -> None:
    """With min_rows, a day with too few rows counts too, and the diagnostics show its rows."""
    executor = _executor(accessor, {"check_type": "DateGapCheck", "window_days": 3, "min_rows": 2})

    (result,) = executor.run()

    # 2024-01-08: A only; 2024-01-09: A and B; 2024-01-10: A and B twice
    assert result["VALUE"] == 1
    assert result["DIAGNOSTICS"]["rows"] == [{"day": dt.date(2024, 1, 8), "count": 1}]
    assert "Days with fewer than 2 rows (their rows): 2024-01-08 (1)." in str(executor.checks[0].message)


def test_too_few_gaps_list_no_days() -> None:
    """Below the lower threshold, no gap made the check fail: its diagnostics list none."""
    (result,) = _run("", {"check_type": "DateGapCheck", "window_days": 10, "lower_threshold": 3, "upper_threshold": 5})

    assert (result["VALUE"], result["RESULT"]) == (1, "FAIL")
    assert "DIAGNOSTICS" not in result


def test_a_window_without_rows_is_not_missing_data(accessor: str) -> None:
    """Every day of an empty window is a gap, reported as the value, not as data_exists."""
    (result,) = _run(accessor, {"check_type": "DateGapCheck", "table": "empty_orders", "window_days": 5})

    assert (result["METRIC_NAME"], result["VALUE"], result["RESULT"]) == ("d_gap_days", 5, "FAIL")


def test_a_missing_table_stops_the_run(accessor: str) -> None:
    """As for other checks, with or without a database_accessor."""
    with pytest.raises(DatabaseError):
        _run(accessor, {"check_type": "DateGapCheck", "table": "gone", "window_days": 5})


def test_the_rows_per_day_are_computed_once_per_query(accessor: str) -> None:
    """Checks of the same table, filters and window share them, and a check of another window has its own."""
    executor = _executor(
        accessor,
        {"check_type": "DateGapCheck", "window_days": 10},
        {
            "check_type": "DateGapCheck",
            "window_days": 10,
            "min_rows": 2,
            "metric_name": "busy_days",
            "monitor_only": True,
        },
        {"check_type": "DateGapCheck", "window_days": 3, "metric_name": "recent_gap_days"},
    )

    results = executor.run()

    # Only 2024-01-09 and 2024-01-10 have 2 rows or more
    assert [result["VALUE"] for result in results] == [1, 8, 0]
    assert [check.staged_table for check in executor.checks] == [
        "koality_date_gaps_0",
        "koality_date_gaps_0",
        "koality_date_gaps_1",
    ]


def test_with_an_accessor_only_the_rows_per_day_are_fetched() -> None:
    """Not the window's rows: explain shows the query of the rows per day as the check's only fetch."""
    explanation = explain(_config("src", {"check_type": "DateGapCheck", "window_days": 90}))

    (fetch,) = explanation["fetch_queries"]
    assert fetch["table"] == "orders (rows per day of d, as koality_date_gaps_0)"
    assert "COUNT(*) AS koality_rows" in fetch["query"]
    assert "BETWEEN DATE '2023-10-13' AND DATE '2024-01-10'" in fetch["query"]
    assert "koality_date_gaps_0" in explanation["checks"][0]["query"]
    assert explanation["checks"][0]["date_window_days"] == 89
    assert "a DateGapCheck's rows per day" in to_text(explanation)


def test_validate_reads_the_date_filter_column() -> None:
    """`koality validate --connect` binds the query of the date filter's column on the table."""
    conn = duckdb.connect()
    conn.execute("CREATE TABLE orders (day DATE)")
    config = _config("", {"check_type": "DateGapCheck", "window_days": 7})

    problems = CheckExecutor(config, duckdb_client=conn, send_alerts=False).find_missing_columns()

    assert problems == [
        (
            "bundle 'b', check 0 (DateGapCheck): query errored with Binder Error: "
            'Referenced column "d" not found in FROM clause! Candidate bindings: "day"'
        ),
    ]


def test_a_column_that_is_not_a_date_errors_only_its_check(accessor: str) -> None:
    """A date filter's column that can't be a date is its check's error; the run's other checks get their results."""
    results = _run(
        accessor,
        {"check_type": "DateGapCheck", "window_days": 3, "filters": {"day": {"column": "shop"}}},
        {"check_type": "DateGapCheck", "window_days": 3, "metric_name": "gaps"},
    )

    assert [result["RESULT"] for result in results] == ["ERROR", "SUCCESS"]


@pytest.mark.parametrize(
    ("check", "message"),
    [
        ({}, r"window_days\n\s+Field required"),
        ({"window_days": 0}, "greater than or equal to 1"),
        ({"window_days": 3661}, "less than or equal to 3660"),
        ({"window_days": 7, "min_rows": 0}, "greater than or equal to 1"),
        ({"window_days": 7, "check_column": "d"}, "takes no check_column"),
    ],
)
def test_invalid_configuration(check: dict[str, Any], message: str) -> None:
    """A window that's missing or out of bounds, min_rows below 1, or a check_column is a configuration error."""
    with pytest.raises(ValidationError, match=message):
        _config("", {"check_type": "DateGapCheck", **check})


def test_a_default_check_column_does_not_apply() -> None:
    """A check_column in the defaults, for the other checks, doesn't reach a DateGapCheck."""
    config = _config(
        "",
        {"check_type": "DateGapCheck", "window_days": 7},
        {"check_type": "CountCheck", "upper_threshold": 100},
        check_column="shop",
    )

    gaps, count = create_checks(config)

    assert (gaps.check_column, gaps.name, count.check_column) == ("d", "d_gap_days", "shop")
