# Copyright (c) 2026 koality maintainers
"""Columns named like DuckDB's reserved keywords (`order`, `group`, `select`): quoted wherever koality writes them."""

from typing import Any

import duckdb
import pytest

from koality.executor import CheckExecutor
from koality.models import Config
from koality.utils import quote_reserved

pytestmark = pytest.mark.integration

# The date in `select`, the shop in `order`, the checked values in `group`
FILTERS = {
    "day": {"column": "select", "value": "2024-01-10", "type": "date"},
    "shop": {"column": "order", "value": "S1", "type": "identifier"},
}


def _run(accessor: str, check: dict[str, Any], filters: dict[str, Any] | None = None) -> tuple[CheckExecutor, dict]:
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    conn.execute(
        """
        CREATE TABLE t AS SELECT * FROM (VALUES
            (DATE '2024-01-09', 'S1', 'a'),
            (DATE '2024-01-10', 'S1', 'a'),
            (DATE '2024-01-10', 'S1', NULL),
            (DATE '2024-01-10', 'S2', 'b')
        ) v("select", "order", "group")
        """,
    )
    if accessor:
        conn.execute("CREATE TABLE src.t AS FROM t; DROP TABLE t")
    config = Config.model_validate(
        {
            "name": "reserved",
            "database_setup": "",
            "database_accessor": accessor,
            "defaults": {"table": "t", "filters": FILTERS if filters is None else filters},
            "check_bundles": [{"name": "b", "checks": [check]}],
        },
    )
    executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)
    (result,) = executor.run()
    return executor, result


@pytest.mark.parametrize("accessor", ["", "src"], ids=["direct", "fetched"])
@pytest.mark.parametrize(
    ("check", "name", "value"),
    [
        ({"check_type": "CountCheck", "check_column": "*", "lower_threshold": 1}, "row_count", 2),
        ({"check_type": "NullRatioCheck", "check_column": "group", "upper_threshold": 1}, "group_null_ratio", 0.5),
        (
            {
                "check_type": "ValueSetCheck",
                "direction": "values_in_set",
                "check_column": "group",
                "value_set": ["a"],
                "lower_threshold": 0,
            },
            "group_values_in_set_ratio",
            0.5,
        ),
        (
            {"check_type": "RelCountChangeCheck", "check_column": "group", "rolling_days": 1, "upper_threshold": 1},
            "group_count_change",
            0,
        ),
        (
            {"check_type": "FreshnessCheck", "check_column": "select", "unit": "days", "upper_threshold": 1},
            "select_freshness_days",
            1,
        ),
    ],
    ids=["CountCheck", "NullRatioCheck", "ValueSetCheck", "RelCountChangeCheck", "FreshnessCheck"],
)
def test_checks_of_columns_named_like_keywords(accessor: str, check: dict, name: str, value: float) -> None:
    """The check, date and identifier columns are named `group`, `select` and `order`, in DuckDB and fetched.

    They made the queries fail (https://github.com/ottogroup/koality/issues/207).
    """
    executor, result = _run(accessor, check)

    assert not executor.check_errored, executor.result_dicts
    assert (result["METRIC_NAME"], result["VALUE"]) == (name, pytest.approx(value))


@pytest.mark.parametrize("accessor", ["", "src"], ids=["direct", "fetched"])
def test_diagnostics_per_identifier_named_like_a_keyword(accessor: str) -> None:
    """NullRatioCheck's NULL rows per identifier, for an identifier column `order` without a value (all shops)."""
    filters = {"day": FILTERS["day"], "shop": {"column": "order", "value": "*", "type": "identifier"}}
    check = {"check_type": "NullRatioCheck", "check_column": "group", "upper_threshold": 0}

    _, result = _run(accessor, check, filters)

    assert result["DIAGNOSTICS"] == {"description": "NULL rows per order", "rows": [{"value": "S1", "count": 1}]}


@pytest.mark.parametrize(
    ("column", "quoted"),
    [
        ("order", '"order"'),
        ("ORDER", '"ORDER"'),
        ("info.group", 'info."group"'),
        ("left", '"left"'),
        ("shop_code", "shop_code"),
        ('"order"', '"order"'),
        ("my col", "my col"),
    ],
)
def test_quote_reserved(column: str, quoted: str) -> None:
    """Only a plain name (or dotted path of them) that is a reserved keyword is quoted, part by part."""
    assert quote_reserved(column) == quoted
