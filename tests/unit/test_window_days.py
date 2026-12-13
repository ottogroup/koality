# Copyright (c) 2026 koality maintainers
"""The number of days of a check's window, validated when the check is created in code; a column check's window_days."""

import re
from collections.abc import Callable

import pytest
from pydantic import ValidationError

from koality.checks import (
    CountCheck,
    DataQualityCheck,
    DriftCheck,
    IqrOutlierCheck,
    NullRatioCheck,
    RelChangeCheck,
    RelCountChangeCheck,
    RollingValuesInSetCheck,
    ValueSetCheck,
    ValuesInSetCheck,
)
from koality.exceptions import KoalityError
from koality.executor import _date_window_days, create_checks
from koality.models import Config

pytestmark = pytest.mark.unit

DATE_FILTER = {"day": {"column": "d", "value": "2024-01-31", "type": "date"}}

# Each check with its option of days, created with `days` as that option
CHECKS: dict[str, tuple[str, Callable[[object], DataQualityCheck]]] = {
    "RollingValuesInSetCheck": (
        "rolling_days",
        lambda days: RollingValuesInSetCheck("", None, "t", "x", ["a"], rolling_days=days, filters=DATE_FILTER),  # ty: ignore[invalid-argument-type]
    ),
    "RelCountChangeCheck": (
        "rolling_days",
        lambda days: RelCountChangeCheck("", None, "t", "x", days, filters=DATE_FILTER),  # ty: ignore[invalid-argument-type]
    ),
    "RelChangeCheck": (
        "rolling_days",
        lambda days: RelChangeCheck("", None, "t", "x", days, aggregate="sum", filters=DATE_FILTER),  # ty: ignore[invalid-argument-type]
    ),
    "IqrOutlierCheck": (
        "interval_days",
        lambda days: IqrOutlierCheck("", None, "x", "t", days, "both", 1.5, min_history=1, filters=DATE_FILTER),  # ty: ignore[invalid-argument-type]
    ),
    "DriftCheck": (
        "reference_days",
        lambda days: DriftCheck("", None, "t", "x", days, method="psi", filters=DATE_FILTER),  # ty: ignore[invalid-argument-type]
    ),
}


@pytest.mark.parametrize("check_type", CHECKS)
@pytest.mark.parametrize("days", [0, -1, 1.5, True, "7", None])
def test_days_must_be_a_whole_number_of_at_least_1(check_type: str, days: object) -> None:
    """A value that isn't a whole number of at least 1 is a KoalityError naming the option, not truncated."""
    option, create = CHECKS[check_type]
    with pytest.raises(KoalityError, match=re.escape(f"{option} must be a whole number of at least 1, not {days!r}")):
        create(days)


@pytest.mark.parametrize("check_type", CHECKS)
def test_days_accept_a_whole_float(check_type: str) -> None:
    """A whole float such as 7.0 is the int it stands for, which the SQL's interval shows."""
    option, create = CHECKS[check_type]
    check = create(7.0)

    assert getattr(check, option) == 7
    assert type(getattr(check, option)) is int
    assert "INTERVAL 7 DAY" in check.query


# A column check's window_days (https://github.com/ottogroup/koality/issues/479)


def test_a_window_is_the_day_and_the_days_before_it_with_its_own_metric_name() -> None:
    """window_days 7 is a week, its day included: the 6 days before it; its metric name says so."""
    check = NullRatioCheck("", None, "t", "x", filters=DATE_FILTER, window_days=7)

    assert check.name == "x_null_ratio_7d"
    assert "CAST(d AS DATE) BETWEEN (DATE '2024-01-31' - INTERVAL 6 DAY) AND DATE '2024-01-31'" in check.query
    assert _date_window_days(check) == 6
    assert check.result_date == "2024-01-31"


def test_a_window_keeps_a_metric_name_of_its_own() -> None:
    """A metric_name is the check's name as set, without the window's suffix."""
    check = NullRatioCheck("", None, "t", "x", filters=DATE_FILTER, window_days=7, metric_name="weekly_nulls")

    assert check.name == "weekly_nulls"


@pytest.mark.parametrize("days", [1, 0, 3661, 1.5, True, "7"])
def test_a_window_has_from_2_to_3660_days(days: object) -> None:
    """A window of one day is the day's check; like a DateGapCheck's, at most ten years."""
    expected = re.escape(f"window_days must be a whole number from 2 to 3660, not {days!r}")
    with pytest.raises(KoalityError, match=expected):
        NullRatioCheck("", None, "t", "x", filters=DATE_FILTER, window_days=days)  # ty: ignore[invalid-argument-type]


@pytest.mark.parametrize(
    "filters",
    [
        None,
        {"day": {"column": "d", "type": "date"}},
        {"day": {"column": "d", "value": "2024-01-31", "operator": ">=", "type": "date"}},
    ],
    ids=["none", "without a value", "of several days"],
)
def test_a_window_needs_a_date_filter_of_one_day(filters: dict | None) -> None:
    """The window ends on the date filter's day: without one, there's none; a `>=` isn't widened silently."""
    with pytest.raises(KoalityError, match=re.escape("window_days needs a filter with type 'date' of one day")):
        NullRatioCheck("", None, "t", "x", filters=filters, window_days=7)


def test_the_config_rejects_a_window_without_a_date_filter_of_one_day() -> None:
    """As the check does, when the config is validated."""
    for filters in ({}, {"day": {"column": "d", "value": "2024-01-31", "operator": ">=", "type": "date"}}):
        with pytest.raises(ValidationError, match=re.escape("window_days needs a filter with type 'date' of one day")):
            Config.model_validate(
                {
                    "name": "n",
                    "database_setup": "",
                    "database_accessor": "",
                    "defaults": {"table": "t", "monitor_only": True},
                    "check_bundles": [
                        {"name": "b", "checks": [{**NULL_RATIO, "filters": filters, "window_days": 7}]},
                    ],
                },
            )


@pytest.mark.parametrize(
    "create",
    [
        lambda: CountCheck("", None, "t", "x", filters=DATE_FILTER, window_days=7),
        lambda: IqrOutlierCheck(
            "",
            None,
            "x",
            "t",
            7,
            "both",
            1.5,
            min_history=1,
            filters=DATE_FILTER,
            window_days=7,
        ),
        lambda: RollingValuesInSetCheck("", None, "t", "x", ["a"], filters=DATE_FILTER, window_days=7),
        lambda: ValuesInSetCheck("", None, "t", "x", ["a"], filters=DATE_FILTER, window_days=7),
    ],
    ids=["CountCheck", "IqrOutlierCheck", "RollingValuesInSetCheck", "ValuesInSetCheck"],
)
def test_daily_counts_and_checks_with_a_window_of_their_own_take_none(create: Callable[[], DataQualityCheck]) -> None:
    """A CountCheck's daily counts are a RelCountChangeCheck's; the others read days before of their own."""
    with pytest.raises(KoalityError, match="takes no window_days"):
        create()


def test_a_value_set_check_takes_a_window_only_with_a_value_set() -> None:
    """reference_days reads the days before already."""
    with pytest.raises(KoalityError, match="window_days with a value_set only"):
        ValueSetCheck(
            "",
            None,
            "t",
            "x",
            direction="set_in_values",
            reference_days=3,
            filters=DATE_FILTER,
            window_days=7,
        )


def _config(*checks: dict, **defaults: object) -> Config:
    return Config.model_validate(
        {
            "name": "n",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {"table": "t", "filters": DATE_FILTER, "monitor_only": True, **defaults},
            "check_bundles": [{"name": "b", "checks": list(checks)}],
        },
    )


NULL_RATIO = {"check_type": "NullRatioCheck", "check_column": "x"}


def test_window_days_isn_t_taken_from_the_defaults() -> None:
    """Each check's own: the defaults' (e.g. for DateGapChecks) would rename every column check's metric."""
    with pytest.raises(ValidationError, match=re.escape("defaults ['window_days']")):
        _config(NULL_RATIO, window_days=7)

    check, gaps = create_checks(_config(NULL_RATIO, {"check_type": "DateGapCheck"}, window_days=7))

    assert isinstance(check, NullRatioCheck)
    assert (check.name, check.window_days) == ("x_null_ratio", None)
    assert getattr(gaps, "window_days", None) == 7


def test_the_config_rejects_a_window_with_reference_days_and_on_checks_without() -> None:
    """As the checks do; a CountCheck's config has no window_days."""
    with pytest.raises(ValidationError, match="window_days with a value_set only"):
        _config(
            {
                **NULL_RATIO,
                "check_type": "ValueSetCheck",
                "direction": "set_in_values",
                "reference_days": 3,
                "window_days": 7,
            },
        )
    with pytest.raises(ValidationError, match="window_days"):
        _config({**NULL_RATIO, "check_type": "CountCheck", "window_days": 7})
    with pytest.raises(ValidationError, match="greater than or equal to 2"):
        _config({**NULL_RATIO, "window_days": 1})
