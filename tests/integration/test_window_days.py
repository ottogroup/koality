# Copyright (c) 2026 koality maintainers
"""A column check's `window_days`: its value over the date filter's day and the days before it.

https://github.com/ottogroup/koality/issues/479
"""

from typing import Any

import duckdb
import pytest

from koality.executor import CheckExecutor
from koality.explain import explain
from koality.models import Config

pytestmark = pytest.mark.integration

# A NULL on 2024-01-10 only; 2024-01-08 and 2024-01-09 without, 2024-01-07 (before a window of 3 days) with two
ORDERS = """
CREATE TABLE {p}orders (d DATE, shop VARCHAR, amount DOUBLE);
INSERT INTO {p}orders VALUES
    (DATE '2024-01-07', 'DE', NULL), (DATE '2024-01-07', 'AT', NULL),
    (DATE '2024-01-08', 'DE', 10), (DATE '2024-01-08', 'AT', 20),
    (DATE '2024-01-09', 'DE', 10), (DATE '2024-01-09', 'DE', 30),
    (DATE '2024-01-10', 'DE', 10), (DATE '2024-01-10', 'AT', NULL);
"""


@pytest.fixture(
    params=[("", False), ("src", False), ("src", True)],
    ids=["direct", "fetched", "at the source"],
)
def source(request: pytest.FixtureRequest) -> tuple[str, bool]:
    """Without a database_accessor, with one (rows fetched), and with aggregate_at_source."""
    return request.param


def _config(accessor: str, *checks: dict[str, Any], **defaults: object) -> Config:
    return Config.model_validate(
        {
            "name": "window",
            "database_setup": "",
            "database_accessor": accessor,
            "defaults": {
                "table": "orders",
                "check_column": "amount",
                "filters": {
                    "day": {"column": "d", "value": "2024-01-10", "type": "date"},
                    "shop": {"column": "shop", "value": "*", "type": "identifier"},
                },
                **defaults,
            },
            "check_bundles": [{"name": "b", "checks": list(checks)}],
        },
    )


def _executor(source: tuple[str, bool], *checks: dict[str, Any], rows: str = ORDERS) -> CheckExecutor:
    accessor, at_source = source
    conn = duckdb.connect()
    if accessor:
        conn.execute(f"ATTACH ':memory:' AS {accessor}")
    conn.execute(rows.format(p=f"{accessor}." if accessor else ""))
    return CheckExecutor(
        _config(accessor, *checks, aggregate_at_source=at_source),
        duckdb_client=conn,
        send_alerts=False,
    )


NULL_RATIO = {"check_type": "NullRatioCheck", "upper_threshold": 0.1}


def test_a_windowed_check_reads_the_day_and_the_days_before(source: tuple[str, bool]) -> None:
    """The 3 days' 6 rows have one NULL; the day's 2 rows alone have one too, a result of its own metric."""
    executor = _executor(source, {**NULL_RATIO, "window_days": 3}, NULL_RATIO)

    results = executor.run()

    assert [(r["METRIC_NAME"], r["DATE"], r["VALUE"], r["RESULT"]) for r in results] == [
        ("amount_null_ratio_3d", "2024-01-10", pytest.approx(1 / 6), "FAIL"),
        ("amount_null_ratio", "2024-01-10", 0.5, "FAIL"),
    ]
    # Each of its own rows: the window's and the day's
    assert [check.aggregate_table is not None for check in executor.checks] == [source[1]] * 2


def test_a_windowed_check_s_diagnostics_list_the_window_s_rows() -> None:
    """The NULL rows per shop of the window, not of the day alone (nor of the days before it)."""
    (result,) = _executor(("src", False), {**NULL_RATIO, "window_days": 4}).run()

    # 2024-01-07's two NULLs and the day's
    assert result["VALUE"] == 0.375
    assert result["DIAGNOSTICS"]["rows"] == [{"value": "AT", "count": 2}, {"value": "DE", "count": 1}]


def test_a_window_with_rows_but_not_on_the_day_isn_t_missing_data(source: tuple[str, bool]) -> None:
    """Missing data is a window without rows: a day without rows of a window with some is checked."""
    rows = ORDERS + "DELETE FROM {p}orders WHERE d = DATE '2024-01-10';"  # noqa: S608

    windowed, daily = _executor(source, {**NULL_RATIO, "window_days": 3}, NULL_RATIO, rows=rows).run()

    assert (windowed["METRIC_NAME"], windowed["VALUE"], windowed["RESULT"]) == ("amount_null_ratio_3d", 0.0, "SUCCESS")
    assert daily["METRIC_NAME"] == "data_exists"


@pytest.mark.parametrize(
    ("check", "name", "value"),
    [
        ({"check_type": "SumCheck"}, "amount_sum_2d", 50.0),
        ({"check_type": "MaxCheck"}, "amount_max_2d", 30.0),
        ({"check_type": "DistinctRatioCheck"}, "amount_distinct_ratio_2d", 2 / 3),
        ({"check_type": "DuplicateCheck", "check_column": "shop"}, "shop_duplicates_2d", 2.0),
        ({"check_type": "OccurrenceCheck", "check_column": "shop", "max_or_min": "max"}, "shop_occurrence_max_2d", 3.0),
        (
            {"check_type": "ValueSetCheck", "check_column": "shop", "value_set": ["DE"], "direction": "values_in_set"},
            "shop_values_in_set_ratio_2d",
            0.75,
        ),
        (
            {"check_type": "ValueSetCheck", "check_column": "shop", "value_set": ["AT"], "direction": "set_in_values"},
            "shop_expected_values_ratio_2d",
            1.0,
        ),
    ],
)
def test_column_checks_take_a_window(source: tuple[str, bool], check: dict[str, Any], name: str, value: float) -> None:
    """2024-01-09 and 2024-01-10: DE 10 and 30, DE 10 and AT NULL."""
    (result,) = _executor(source, {**check, "window_days": 2, "monitor_only": True}).run()

    assert (result["METRIC_NAME"], result["VALUE"]) == (name, pytest.approx(value))


def test_explain_shows_the_window_and_fetches_its_days() -> None:
    """The check's SQL and the table's fetch read the window's days, the date filter's day included."""
    explanation = explain(_config("src", {**NULL_RATIO, "window_days": 3}))

    (check,) = explanation["checks"]
    assert check["date_window_days"] == 2
    assert "BETWEEN (DATE '2024-01-10' - INTERVAL 2 DAY) AND DATE '2024-01-10'" in check["query"]
    (fetch,) = explanation["fetch_queries"]
    assert "2024-01-08" in fetch["query"]
