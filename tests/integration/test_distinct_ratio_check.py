# Copyright (c) 2026 koality maintainers
"""DistinctRatioCheck: a column's distinct values divided by its values (https://github.com/ottogroup/koality/issues/457)."""

from typing import Any

import duckdb
import pytest

from koality.executor import CheckExecutor
from koality.models import Config

pytestmark = pytest.mark.integration

# On 2024-01-10: customers c1 (three times), c2 and a NULL; no customer at all on 2024-01-09
ORDERS = """
CREATE TABLE {p}orders (d DATE, customer VARCHAR);
INSERT INTO {p}orders VALUES
    (DATE '2024-01-10', 'c1'), (DATE '2024-01-10', 'c1'), (DATE '2024-01-10', 'c1'), (DATE '2024-01-10', 'c2'),
    (DATE '2024-01-10', NULL), (DATE '2024-01-09', NULL);
"""


@pytest.fixture(
    params=[("", False), ("src", False), ("src", True)],
    ids=["direct", "fetched", "at the source"],
)
def source(request: pytest.FixtureRequest) -> tuple[str, bool]:
    """Without a database_accessor, with one (rows fetched), and with aggregate_at_source."""
    return request.param


def _executor(source: tuple[str, bool], day: str = "2024-01-10", **check: Any) -> CheckExecutor:  # noqa: ANN401
    accessor, at_source = source
    conn = duckdb.connect()
    if accessor:
        conn.execute(f"ATTACH ':memory:' AS {accessor}")
    conn.execute(ORDERS.format(p=f"{accessor}." if accessor else ""))
    config = Config.model_validate(
        {
            "name": "distinct",
            "database_setup": "",
            "database_accessor": accessor,
            "defaults": {
                "filters": {"day": {"column": "d", "value": day, "type": "date"}},
                "aggregate_at_source": at_source,
            },
            "check_bundles": [
                {
                    "name": "b",
                    "checks": [
                        {"check_type": "DistinctRatioCheck", "table": "orders", "check_column": "customer", **check},
                    ],
                },
            ],
        },
    )
    return CheckExecutor(config, duckdb_client=conn, send_alerts=False)


def test_distinct_values_divided_by_values(source: tuple[str, bool]) -> None:
    """2 distinct of 4 values (the NULL left out); a failed check lists the repeated values."""
    executor = _executor(source, lower_threshold=0.9)

    (result,) = executor.run()

    assert (result["METRIC_NAME"], result["VALUE"], result["RESULT"]) == ("customer_distinct_ratio", 0.5, "FAIL")
    assert result["DIAGNOSTICS"] == {"description": "Repeated values", "rows": [{"value": "c1", "count": 3}]}
    if source[1]:
        assert executor.checks[0].aggregate_table is not None


def test_too_many_distinct_values_list_none() -> None:
    """Above the upper threshold, no rows explain the failure."""
    (result,) = _executor(("", False), upper_threshold=0.25).run()

    assert (result["VALUE"], result["RESULT"]) == (0.5, "FAIL")
    assert "DIAGNOSTICS" not in result


def test_a_day_of_only_nulls_has_no_ratio(source: tuple[str, bool]) -> None:
    """Without values, the ratio is NULL, which fails the check, instead of a division by zero."""
    (result,) = _executor(source, day="2024-01-09", lower_threshold=0.5).run()

    assert (result["VALUE"], result["RESULT"]) == (None, "FAIL")
