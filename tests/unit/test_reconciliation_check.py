# Copyright (c) 2026 koality maintainers
"""ReconciliationCheck's validation, without running a query."""

from typing import Any

import pytest
from pydantic import ValidationError

from koality.checks import ReconciliationCheck
from koality.exceptions import KoalityError
from koality.executor import create_checks
from koality.models import Config

pytestmark = pytest.mark.unit


def _check(**options: Any) -> dict[str, Any]:  # noqa: ANN401
    return {
        "check_type": "ReconciliationCheck",
        "left_table": "source",
        "right_table": "target",
        "name": "count_difference",
        "aggregate": "COUNT(*)",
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
