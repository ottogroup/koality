# Copyright (c) 2026 koality maintainers
"""With a database_accessor, each check gets its own rows from the fetch, whatever the other checks filter."""

from typing import Any

import duckdb
import pytest

from koality.backends import DuckDBBackend
from koality.executor import CheckExecutor, create_checks, data_requirements, fetch_query
from koality.models import Config

pytestmark = pytest.mark.integration

DAY = {"day": {"column": "d", "value": "2024-01-10", "type": "date"}}
SHOP_A = {"shop": {"column": "shop", "value": "A"}}
ROWS = "*"


def _config(*checks: dict[str, Any], defaults: dict[str, Any] | None = None) -> Config:
    return Config.model_validate(
        {
            "name": "groups",
            "database_setup": "",
            "database_accessor": "src",
            "defaults": {
                "table": "t",
                "upper_threshold": 1000,
                **(defaults if defaults is not None else {"filters": DAY}),
            },
            "check_bundles": [{"name": "b", "checks": list(checks)}],
        },
    )


def _run(*checks: dict[str, Any], defaults: dict[str, Any] | None = None) -> list[float | None]:
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    conn.execute(
        "CREATE TABLE src.t AS SELECT * FROM (VALUES (DATE '2024-01-08', 'A'), (DATE '2024-01-09', 'B'),"
        " (DATE '2024-01-10', 'A'), (DATE '2024-01-10', 'B'), (DATE '2024-01-10', 'B')) AS t(d, shop)",
    )
    results = CheckExecutor(_config(*checks, defaults=defaults), duckdb_client=conn, send_alerts=False).run()
    return [result["VALUE"] for result in results]


def test_a_check_without_the_other_checks_filter_gets_all_rows_of_its_day() -> None:
    """The issue's case: a count of the day's rows next to a count of shop A's (previously both 1)."""
    values = _run(
        {"check_type": "CountCheck", "check_column": ROWS, "filters": SHOP_A, "metric_name": "shop_a_rows"},
        {"check_type": "CountCheck", "check_column": ROWS},
    )

    assert values == [1, 3]


def test_a_check_without_a_date_filter_gets_all_days() -> None:
    """A check without the date filter (its own filters only) counts every day's rows, not only the other's day."""
    values = _run(
        {"check_type": "CountCheck", "check_column": ROWS, "filters": DAY},
        {"check_type": "CountCheck", "check_column": ROWS, "filters": SHOP_A, "metric_name": "shop_a_rows"},
        defaults={},
    )

    assert values == [3, 2]


def test_a_rolling_check_gets_its_window_next_to_a_filtered_check() -> None:
    """A rolling check gets the days before its day, also without the other check's filter."""
    values = _run(
        {"check_type": "CountCheck", "check_column": ROWS, "filters": SHOP_A},
        {"check_type": "RelCountChangeCheck", "check_column": ROWS, "rolling_days": 2},
    )

    # 3 rows on the day against 1 on each of the 2 days before
    assert values == [1, 2]


def test_the_fetch_ors_each_checks_conditions() -> None:
    """Each check's filters are ANDed and the checks' conditions ORed; a check without filters fetches all rows.

    The checks' days are also ANDed on their own, which a source prunes partitions by.
    """
    backend = DuckDBBackend(duckdb.connect(), "", None)
    checks = create_checks(
        _config(
            {"check_type": "CountCheck", "check_column": ROWS, "filters": SHOP_A},
            {"check_type": "RelCountChangeCheck", "check_column": ROWS, "rolling_days": 2},
        ),
    )

    query = " ".join(fetch_query("t", data_requirements(checks)["t"], backend).split())

    assert query.endswith(
        "WHERE (((CAST(d AS DATE) = DATE '2024-01-10')) OR ((CAST(d AS DATE) BETWEEN DATE '2024-01-08' AND DATE"
        " '2024-01-10'))) AND (((CAST(d AS DATE) = DATE '2024-01-10' AND shop = 'A'))"
        " OR ((CAST(d AS DATE) BETWEEN DATE '2024-01-08' AND DATE '2024-01-10')))",
    ), query
    unfiltered = create_checks(_config({"check_type": "CountCheck", "check_column": ROWS}, defaults={}))
    assert "WHERE" not in fetch_query("t", data_requirements([*checks, *unfiltered])["t"], backend)
