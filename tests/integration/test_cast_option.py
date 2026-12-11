# Copyright (c) 2026 koality maintainers
"""A check's `cast`: columns read with TRY_CAST, e.g. text dates and numbers (https://github.com/ottogroup/koality/issues/455)."""

from typing import Any

import duckdb
import pytest

from koality.executor import CheckExecutor
from koality.models import Config

pytestmark = pytest.mark.integration

# Raw text, as a staging table keeps it; `d` is text too, but the date filter casts its column itself
TABLES = """
CREATE TABLE {p}raw AS SELECT * FROM (VALUES
    ('2024-01-10', 'A', '10.5', '2024-01-10'),
    ('2024-01-10', 'B', '200', '2024-01-09'),
    ('2024-01-10', 'C', 'n/a', 'unknown'),
    ('2024-01-10', 'D', NULL, '2024-01-08'),
    ('2024-01-09', 'A', '1e3', '2024-01-01')
) v(d, shop, amount, ordered_on);
"""


def _executor(accessor: str, *checks: dict[str, Any], **defaults: Any) -> CheckExecutor:  # noqa: ANN401
    conn = duckdb.connect()
    if accessor:
        conn.execute(f"ATTACH ':memory:' AS {accessor}")
    conn.execute(TABLES.format(p=f"{accessor}." if accessor else ""))
    config = Config.model_validate(
        {
            "name": "cast",
            "database_setup": "",
            "database_accessor": accessor,
            "defaults": {
                "table": "raw",
                "filters": {"day": {"column": "d", "value": "2024-01-10", "type": "date"}},
                **defaults,
            },
            "check_bundles": [{"name": "b", "checks": list(checks)}],
        },
    )
    return CheckExecutor(config, duckdb_client=conn, send_alerts=False)


@pytest.fixture(params=["", "src"], ids=["direct", "fetched"])
def accessor(request: pytest.FixtureRequest) -> str:
    """Run without a database_accessor (the check reads DuckDB), and with one (koality fetches the rows)."""
    return request.param


def test_a_cast_and_an_uncast_check_of_a_column_are_two_metrics(accessor: str) -> None:
    """The values that aren't numbers are NULL as a DOUBLE; the cast's metric name says its type."""
    nulls = {"check_type": "NullRatioCheck", "check_column": "amount", "upper_threshold": 1}

    results = _executor(accessor, nulls, {**nulls, "cast": "DOUBLE"}).run()

    assert [(result["METRIC_NAME"], result["VALUE"]) for result in results] == [
        ("amount_null_ratio", 0.25),
        ("amount_as_double_null_ratio", 0.5),
    ]


@pytest.mark.parametrize("aggregate_at_source", [False, True], ids=["fetched_rows", "at_source"])
def test_the_defaults_cast_and_filters_stay_uncast(aggregate_at_source: bool) -> None:  # noqa: FBT001
    """A bundle's types apply to the column each check reads, merged key by key; the date filter's column isn't cast."""
    checks = [
        {"check_type": "MaxCheck", "check_column": "amount", "upper_threshold": 100},
        {"check_type": "MaxCheck", "check_column": "ordered_on", "monitor_only": True},
        # The check's own type replaces the defaults' of its column
        {"check_type": "SumCheck", "check_column": "amount", "cast": {"amount": "INTEGER"}, "upper_threshold": 300},
    ]
    executor = _executor(
        "src",
        *checks,
        cast={"amount": "DECIMAL(18, 2)", "ordered_on": "DATE", "d": "DATE"},
        aggregate_at_source=aggregate_at_source,
    )

    results = executor.run()

    assert [(result["METRIC_NAME"], result["VALUE"], result["RESULT"]) for result in results] == [
        ("amount_as_decimal_18_2_max", 200.0, "FAIL"),
        # A date isn't a number: an error, as without a cast
        ("ordered_on_as_date_max", None, "ERROR"),
        # 10.5 rounds to 11
        ("amount_as_integer_sum", 211.0, "SUCCESS"),
    ]
    assert results[0]["DIAGNOSTICS"]["rows"] == [{"value": 200, "count": 1}]
    assert [check.aggregate_table is not None for check in executor.checks] == [aggregate_at_source] * 3


def test_a_custom_sql_check_casts_its_column_placeholders(accessor: str) -> None:
    """`{column:ordered_on}` is read as a DATE; a bare column name in the SQL isn't."""
    check = {
        "check_type": "ConditionCheck",
        "name": "ordered_by_the_day",
        "condition": "{column:ordered_on} <= CAST(d AS DATE)",
        "cast": {"ordered_on": "DATE"},
        "lower_threshold": 1,
    }

    (result,) = _executor(accessor, check).run()

    # 'unknown' is NULL, which doesn't meet the condition
    assert (result["VALUE"], result["RESULT"]) == (0.75, "FAIL")


def test_a_composite_key_is_cast_column_by_column() -> None:
    """A type alone casts each of `check_columns`: no shop is a number, and 'n/a' isn't, so C's and D's repeat."""
    check = {
        "check_type": "DuplicateCheck",
        "check_columns": ["shop", "amount"],
        "cast": "DOUBLE",
        "upper_threshold": 0,
    }

    (result,) = _executor("", check).run()

    assert (result["METRIC_NAME"], result["VALUE"]) == ("shop_as_double_amount_as_double_duplicates", 1)


def test_a_freshness_check_reads_a_text_timestamp(accessor: str) -> None:
    """The latest day up to the checked one, 2024-01-10: 24 hours to its end; 'unknown' doesn't count."""
    check = {
        "check_type": "FreshnessCheck",
        "check_column": "ordered_on",
        "cast": "DATE",
        "unit": "hours",
        "upper_threshold": 48,
    }

    (result,) = _executor(accessor, check).run()

    assert (result["METRIC_NAME"], result["VALUE"]) == ("ordered_on_as_date_freshness_hours", 24)


def test_a_freshness_check_without_a_value_that_converts_fails(accessor: str) -> None:
    """Its rows are data, so its latest value is NULL, which fails, rather than missing data."""
    check = {
        "check_type": "FreshnessCheck",
        "check_column": "shop",
        "cast": "DATE",
        "unit": "hours",
        "upper_threshold": 48,
    }

    (result,) = _executor(accessor, check).run()

    assert (result["METRIC_NAME"], result["VALUE"], result["RESULT"]) == ("shop_as_date_freshness_hours", None, "FAIL")
