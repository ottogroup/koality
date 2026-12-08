# Copyright (c) 2026 koality maintainers
"""ReconciliationCheck's validation, without running a query."""

from typing import Any

import pytest
from pydantic import ValidationError

from koality.checks import ReconciliationCheck
from koality.exceptions import KoalityError
from koality.executor import create_checks
from koality.explain import explain
from koality.models import Config
from koality.utils import DUCKDB_DIALECT

pytestmark = pytest.mark.unit


def _check(**options: Any) -> dict[str, Any]:  # noqa: ANN401
    return {
        "check_type": "ReconciliationCheck",
        "left_table": "source",
        "right_table": "target",
        "name": "count_difference",
        "aggregate": "COUNT(*)",
        "upper_threshold": 0,
        **options,
    }


def _config(check: dict[str, Any], defaults: dict[str, Any] | None = None) -> dict[str, Any]:
    return {
        "name": "reconciliation",
        "database_setup": "",
        "database_accessor": "",
        "defaults": defaults or {},
        "check_bundles": [{"name": "b", "checks": [check]}],
    }


@pytest.mark.parametrize(
    ("check", "defaults", "message"),
    [
        (_check(name="count difference"), None, "name"),
        (_check(name="data_exists"), None, "missing data"),
        (_check(aggregate=" "), None, "aggregate"),
        (_check(aggregate_right="SUM({column: })"), None, "aggregate_right names a blank column"),
        (_check(difference="ratio"), None, "difference"),
        (_check(metric_name="other"), None, "ReconciliationCheck's metric name is its name"),
        (_check(columns_left=[]), None, "columns_left"),
        (_check(), {"aggregate": "SUM(x)"}, "aggregate"),
        ({key: value for key, value in _check().items() if key != "right_table"}, None, "right_table"),
    ],
)
def test_invalid_configuration(check: dict[str, Any], defaults: dict[str, Any] | None, message: str) -> None:
    """A bad name, a blank aggregate or placeholder, another difference, a metric_name, a default aggregate."""
    with pytest.raises(ValidationError, match=message):
        Config.model_validate(_config(check, defaults))


@pytest.mark.parametrize(
    ("options", "message"),
    [
        ({"name": "1st"}, "SQL identifier"),
        ({"aggregate": " ; "}, "aggregate can't be blank"),
        ({"aggregate_right": "SUM({column:})"}, "aggregate_right names a blank column"),
        ({"aggregate_right": ""}, "aggregate_right can't be blank"),
        ({"difference": "ratio"}, "difference"),
        ({"metric_name": "other"}, "metric name is its name"),
    ],
)
def test_the_check_class_validates_too(options: dict[str, Any], message: str) -> None:
    """Created in code, the check rejects the same."""
    arguments = {"name": "n", "aggregate": "COUNT(*)", **options}
    with pytest.raises(KoalityError, match=message):
        ReconciliationCheck("", None, "source", "target", **arguments)


def test_left_and_right_tables_and_their_filters() -> None:
    """Both tables are read, each with its own filters on top of the shared ones; the left table's day is the date."""
    check = ReconciliationCheck(
        "",
        None,
        "source",
        "target",
        "n",
        "COUNT(*) -- the rows",
        filters={"day": {"column": "d", "value": "2024-01-10", "type": "date"}},
        filters_right={"day": {"column": "load_day"}},
    )

    assert check.source_tables() == ["source", "target"]
    assert check.date_filter["column"] == "d"
    assert "load_day" in check.query
    assert "COUNT(*) -- the rows\n" in check.query


def test_checks_differing_only_in_their_columns_may_share_a_metric() -> None:
    """`columns_left` and `columns_right` only say what's fetched, not the value, as a CustomSqlCheck's `columns`."""
    config = _config(_check())
    config["check_bundles"][0]["checks"].append(_check(columns_left=["id"], columns_right=["id"]))

    first, second = create_checks(Config.model_validate(config))

    assert first.name == second.name == "count_difference"


def test_a_table_in_another_database_is_aggregated_there() -> None:
    """Only the side whose accessor differs is remote; its query counts the rows and runs the aggregate there.

    https://github.com/ottogroup/koality/issues/370
    """
    check = ReconciliationCheck(
        "bq",
        None,
        "public.orders",
        "mart.orders",
        "n",
        "SUM({column:amount})",
        left_accessor="pg",
        right_accessor="bq",
        filters={"day": {"column": "d", "value": "2024-01-10", "type": "date"}},
    )

    assert check.remote_sides == ["left"]
    query = check.remote_query("left", DUCKDB_DIALECT, '"pg"."public"."orders"')
    assert "COUNT(*) AS koality_rows" in query
    assert "SUM(amount)" in query
    assert 'FROM\n            "pg"."public"."orders"' in query
    assert "DATE '2024-01-10'" in query


def test_explain_shows_the_check_reading_the_staged_aggregate() -> None:
    """Not the other database's table as if it were in DuckDB, nor planned there (https://github.com/ottogroup/koality/issues/370)."""
    config = Config.model_validate(_config(_check(right_accessor="mart")))

    (entry,) = explain(config)["checks"]

    assert entry["tables"] == ["source", "target"]
    assert '"koality_stage".main."koality_reconciliation_0"' in entry["query"]
    assert '"koality_stage".main."koality_reconciliation_0"' in entry["data_exists_query"]
