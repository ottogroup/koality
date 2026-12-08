# Copyright (c) 2026 koality maintainers
"""RollingValuesInSetCheck's rolling_days and RelCountChangeCheck's distinct."""

from typing import Any

import pytest
from pydantic import ValidationError

from koality.checks import RelCountChangeCheck, RollingValuesInSetCheck
from koality.exceptions import KoalityError
from koality.executor import create_checks, data_requirements
from koality.models import Config

pytestmark = pytest.mark.unit

DATE_FILTER = {"day": {"column": "d", "value": "2024-01-31", "type": "date"}}
ROLLING = {"check_type": "RollingValuesInSetCheck", "check_column": "x", "value_set": ["a"]}
REL_COUNT = {"check_type": "RelCountChangeCheck", "check_column": "x", "rolling_days": 7}


def _config(*checks: dict[str, Any], defaults: dict[str, Any] | None = None) -> Config:
    return Config.model_validate(
        {
            "name": "rolling",
            "database_setup": "",
            "database_accessor": "src",
            "defaults": {"table": "orders", "filters": DATE_FILTER, "lower_threshold": 0, **(defaults or {})},
            "check_bundles": [{"name": "b", "checks": list(checks)}],
        },
    )


def test_rolling_days_sets_the_window_and_the_fetched_days() -> None:
    """The window is the day and the rolling_days before it (14 by default), and the run fetches those days."""
    default, week = create_checks(_config(ROLLING, {**ROLLING, "rolling_days": 7, "metric_name": "week_in_set"}))

    assert (default.rolling_days, week.rolling_days) == (14, 7)
    assert "DATE '2024-01-31' - INTERVAL 7 DAY" in week.query
    filters = {dict(spec)["value"] for key in data_requirements([week])["orders"]["filters"] for _, spec in key}
    assert ("2024-01-24", "2024-01-31") in filters


@pytest.mark.parametrize("rolling_days", [0, -1])
def test_rolling_days_must_be_positive(rolling_days: int) -> None:
    """A window without days before the checked day is rejected, in the config and in code."""
    with pytest.raises(ValidationError, match="rolling_days"):
        _config({**ROLLING, "rolling_days": rolling_days})
    with pytest.raises(KoalityError, match="rolling_days"):
        RollingValuesInSetCheck("", None, "orders", "x", ["a"], rolling_days=rolling_days, filters=DATE_FILTER)
    with pytest.raises(ValidationError, match="rolling_days"):
        _config({**REL_COUNT, "rolling_days": rolling_days})
    with pytest.raises(KoalityError, match="rolling_days"):
        RelCountChangeCheck("", None, "orders", "x", rolling_days, filters=DATE_FILTER)


def test_distinct_defaults_to_true() -> None:
    """The column's distinct values are counted unless distinct is false, which changes the metric's name."""
    distinct, values = create_checks(_config(REL_COUNT, {**REL_COUNT, "distinct": False}))

    assert (distinct.name, values.name) == ("x_count_change", "x_value_count_change")
    assert "COUNT(DISTINCT x)" in distinct.query
    assert "COUNT(x)" in values.query


def test_the_defaults_options_of_other_checks_do_not_apply() -> None:
    """A default rolling_days (a RelCountChangeCheck's) or distinct (a CountCheck's) doesn't change these checks."""
    config = _config(
        ROLLING,
        {**REL_COUNT, "rolling_days": 3},
        {"check_type": "CountCheck", "check_column": "x"},
        defaults={"rolling_days": 7, "distinct": False},
    )

    rolling, rel_count, count = create_checks(config)

    assert isinstance(rolling, RollingValuesInSetCheck)
    assert isinstance(rel_count, RelCountChangeCheck)
    assert (rolling.rolling_days, rel_count.rolling_days) == (14, 3)
    assert (rel_count.name, count.name) == ("x_count_change", "x_count")
