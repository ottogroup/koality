# Copyright (c) 2026 koality maintainers
"""ConditionCheck: the share of rows meeting a SQL condition across their columns."""

from typing import Any

import duckdb
import pytest

from koality.executor import CheckExecutor
from koality.explain import explain
from koality.models import Config

pytestmark = pytest.mark.integration

ORDERS = """
CREATE TABLE {p}orders (d DATE, shop VARCHAR, ordered_at DATE, delivered_at DATE, info STRUCT(shop VARCHAR));
INSERT INTO {p}orders VALUES
    (DATE '2024-01-10', 'A', DATE '2024-01-01', DATE '2024-01-02', {{'shop': 'A'}}),
    (DATE '2024-01-10', 'A', DATE '2024-01-03', DATE '2024-01-02', {{'shop': 'A'}}),
    (DATE '2024-01-10', 'B', DATE '2024-01-03', DATE '2024-01-02', {{'shop': 'B'}}),
    (DATE '2024-01-10', 'B', DATE '2024-01-03', NULL, {{'shop': 'B'}}),
    (DATE '2024-01-11', 'A', DATE '2024-01-03', DATE '2024-01-02', {{'shop': 'A'}});
"""

IN_ORDER = "delivered_at >= ordered_at"


@pytest.fixture(params=["", "src"], ids=["direct", "fetched"])
def accessor(request: pytest.FixtureRequest) -> str:
    """Run without a database_accessor (the check reads DuckDB), and with one (koality fetches the rows)."""
    return request.param


def _config(accessor: str, *checks: dict[str, Any]) -> Config:
    return Config.model_validate(
        {
            "name": "condition",
            "database_setup": "",
            "database_accessor": accessor,
            "defaults": {
                "table": "orders",
                "filters": {"day": {"column": "d", "value": "2024-01-10", "type": "date"}},
            },
            "check_bundles": [{"name": "b", "checks": list(checks)}],
        },
    )


def _condition(condition: str = IN_ORDER, **options: Any) -> dict[str, Any]:  # noqa: ANN401
    return {"check_type": "ConditionCheck", "name": "in_order", "condition": condition, **options}


def _run(accessor: str, *checks: dict[str, Any]) -> list[dict]:
    conn = duckdb.connect()
    if accessor:
        conn.execute(f"ATTACH ':memory:' AS {accessor}")
    conn.execute(ORDERS.format(p=f"{accessor}." if accessor else ""))
    return CheckExecutor(_config(accessor, *checks), duckdb_client=conn, send_alerts=False).run()


@pytest.mark.parametrize("columns", [None, ["ordered_at", "delivered_at"]], ids=["all", "named"])
def test_share_of_the_days_rows_meeting_the_condition(accessor: str, columns: list[str] | None) -> None:
    """One of the day's four rows is delivered after it's ordered; the one without a delivery doesn't count."""
    (result,) = _run(accessor, _condition(lower_threshold=0, **({"columns": columns} if columns else {})))

    assert (result["METRIC_NAME"], result["VALUE"], result["RESULT"], result["COLUMN"]) == (
        "in_order",
        0.25,
        "SUCCESS",
        "*",
    )


def test_diagnostics_show_the_columns_of_the_rows_not_meeting_it(accessor: str) -> None:
    """The most frequent combinations of `columns` first, a NULL condition among them."""
    (result,) = _run(accessor, _condition(columns=["shop", "ordered_at", "delivered_at"], lower_threshold=0.5))

    assert result["RESULT"] == "FAIL"
    assert result["DIAGNOSTICS"]["description"] == "Rows not meeting the condition"
    assert [(row["shop"], str(row["delivered_at"]), row["count"]) for row in result["DIAGNOSTICS"]["rows"]] == [
        ("A", "2024-01-02", 1),
        ("B", "None", 1),
        ("B", "2024-01-02", 1),
    ]


def test_diagnostics_show_the_rows_meeting_it_if_too_many_do() -> None:
    """Above the upper threshold, the rows meeting the condition."""
    (result,) = _run("", _condition(columns=["shop"], upper_threshold=0.1))

    assert result["DIAGNOSTICS"] == {"description": "Rows meeting the condition", "rows": [{"shop": "A", "count": 1}]}


def test_no_diagnostics_without_columns() -> None:
    """Without `columns`, there are no columns to show."""
    (result,) = _run("", _condition(lower_threshold=0.5))

    assert result["RESULT"] == "FAIL"
    assert "DIAGNOSTICS" not in result


def test_a_struct_field_by_placeholder_is_fetched_and_shown_as_configured(accessor: str) -> None:
    """`{column:info.shop}` reads the field (fetched as `info_shop`); the diagnostics name it as configured."""
    (result,) = _run(accessor, _condition("{column:info.shop} = 'A'", columns=["info.shop"], lower_threshold=0.9))

    assert result["VALUE"] == 0.5
    assert result["DIAGNOSTICS"]["rows"] == [{"info.shop": "B", "count": 2}]


def test_fetches_the_named_columns() -> None:
    """With an accessor, `columns`, the placeholders' and the filters' columns are fetched."""
    condition = "{column:info.shop} = 'A' AND delivered_at > ordered_at"
    config = _config("src", _condition(condition, columns=["shop"], lower_threshold=0.9))

    query = explain(config)["fetch_queries"][0]["query"]

    assert "SELECT d, info.shop AS info_shop, shop" in query


def test_diagnostics_read_the_table_as_the_condition_does() -> None:
    """`{table}` in the condition (e.g. a subquery) is the table in the diagnostics query too."""
    condition = "delivered_at >= (SELECT MIN(ordered_at) FROM {table})"
    (result,) = _run("", _condition(condition, columns=["shop"], lower_threshold=0.9))

    assert result["DIAGNOSTICS"] == {
        "description": "Rows not meeting the condition",
        "rows": [{"shop": "B", "count": 1}],
    }


def test_a_column_named_count_keeps_its_values_in_the_diagnostics(accessor: str) -> None:
    """Shown as `count_1`, next to the rows' count (https://github.com/ottogroup/koality/issues/362)."""
    conn = duckdb.connect()
    if accessor:
        conn.execute(f"ATTACH ':memory:' AS {accessor}")
    conn.execute(
        f"CREATE TABLE {accessor + '.' if accessor else ''}orders AS "  # noqa: S608
        "SELECT * FROM (VALUES (DATE '2024-01-10', 3), (DATE '2024-01-10', 3), (DATE '2024-01-10', 0)) v(d, count)",
    )
    config = _config(accessor, _condition('"count" > 0', columns=["count"], lower_threshold=1))

    (result,) = CheckExecutor(config, duckdb_client=conn, send_alerts=False).run()

    assert result["DIAGNOSTICS"]["rows"] == [{"count_1": 0, "count": 1}]
