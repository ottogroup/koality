# Copyright (c) 2026 koality maintainers
"""ConditionCheck's validation and SQL assembly, without running a query."""

from typing import Any

import pytest
from pydantic import ValidationError

from koality.checks import ConditionCheck
from koality.exceptions import KoalityError
from koality.models import Config

pytestmark = pytest.mark.unit


def _config(check: dict[str, Any], defaults: dict[str, Any] | None = None) -> dict[str, Any]:
    return {
        "name": "condition",
        "database_setup": "",
        "database_accessor": "",
        "defaults": {"table": "orders", **(defaults or {})},
        "check_bundles": [{"name": "b", "checks": [check]}],
    }


def _condition(**options: Any) -> dict[str, Any]:  # noqa: ANN401
    return {"check_type": "ConditionCheck", "name": "in_order", "condition": "a <= b", **options}


@pytest.mark.parametrize(
    ("check", "defaults", "message"),
    [
        (_condition(name="in order"), None, "name"),
        (_condition(name="data_exists"), None, "missing data"),
        (_condition(condition=" "), None, "condition"),
        (_condition(condition="{column: } > 0"), None, "blank column"),
        (_condition(columns=[]), None, "columns"),
        (_condition(metric_name="other"), None, "ConditionCheck's metric name is its name"),
        (_condition(), {"condition": "a > 0"}, "condition"),
    ],
)
def test_invalid_configuration(check: dict[str, Any], defaults: dict[str, Any] | None, message: str) -> None:
    """A bad name, a blank condition or placeholder, empty columns, a metric_name or a default condition."""
    with pytest.raises(ValidationError, match=message):
        Config.model_validate(_config(check, defaults))


@pytest.mark.parametrize(
    ("condition", "message"),
    [
        ("", "condition can't be blank"),
        (" ; -- nothing", "condition can't be blank"),
        ("{column:} > 0", "condition names a blank column"),
    ],
)
def test_the_check_class_validates_too(condition: str, message: str) -> None:
    """Created in code, the check rejects a blank condition or placeholder, naming the condition."""
    with pytest.raises(KoalityError, match=message):
        ConditionCheck("", None, "orders", "in_order", condition)


def test_the_share_of_rows_meeting_the_condition_a_null_one_not() -> None:
    """The condition is on lines of its own, so a trailing comment in it ends there."""
    check = ConditionCheck("", None, "orders", "in_order", "{column:order} <= b -- ordered first")

    assert check.sql_columns == ["order"]
    assert 'COALESCE((\n"order" <= b -- ordered first\n), FALSE)' in check.query
    assert check.diagnostics_query() is None


def test_a_trailing_semicolon_is_dropped() -> None:
    """As from a CustomSqlCheck's sql: it would end the query the condition is embedded in."""
    check = ConditionCheck("", None, "orders", "in_order", "a <= b; -- ordered first")

    assert check.condition == "a <= b"
