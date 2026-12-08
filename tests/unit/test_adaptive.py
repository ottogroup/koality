# Copyright (c) 2026 koality maintainers
"""Unit tests for adaptive thresholds' configuration and bounds (`koality.adaptive`)."""

import datetime as dt
import math

import pytest
from pydantic import ValidationError

from koality.adaptive import adaptive_bounds, check_date
from koality.checks import NullRatioCheck
from koality.models import AdaptiveThresholdsConfig

pytestmark = pytest.mark.unit

HISTORY = [96.0, 97.0, 98.0, 99.0, 100.0, 100.0, 101.0, 102.0, 103.0, 104.0]


@pytest.mark.parametrize(
    ("method", "factor", "expected"),
    [
        # Quartiles 98.25 and 101.75
        ("iqr", None, (93.0, 107.0)),
        ("iqr", 3.0, (87.75, 112.25)),
        # Mean 100, sample standard deviation 2.58199
        ("zscore", None, (92.254, 107.746)),
        ("zscore", 1.0, (97.418, 102.582)),
        ("pct_change", None, (50.0, 150.0)),
        ("pct_change", 0.1, (90.0, 110.0)),
    ],
)
def test_bounds_per_method(method: str, factor: float | None, expected: tuple[float, float]) -> None:
    """Each method's bounds from the history, with its default or a given factor."""
    config = AdaptiveThresholdsConfig.model_validate({"method": method, "factor": factor})

    assert adaptive_bounds(HISTORY, config) == pytest.approx(expected, abs=1e-3)


def test_how_keeps_the_other_side_open() -> None:
    """`how: upper` sets only the upper bound, `how: lower` only the lower one."""
    upper = AdaptiveThresholdsConfig(how="upper")
    lower = AdaptiveThresholdsConfig(how="lower")

    assert adaptive_bounds(HISTORY, upper) == (-math.inf, 107.0)
    assert adaptive_bounds(HISTORY, lower) == (93.0, math.inf)


def test_pct_change_of_a_negative_mean_keeps_lower_below_upper() -> None:
    """The change is relative to the mean's absolute value."""
    config = AdaptiveThresholdsConfig(method="pct_change", factor=0.1, min_history=2)

    assert adaptive_bounds([-100.0, -100.0], config) == (-110.0, -90.0)


def test_bounds_are_rounded_outwards_to_six_significant_digits() -> None:
    """A threshold reads 0.0123457 in results and messages, not 0.012345678912; rounding never narrows the bounds."""
    config = AdaptiveThresholdsConfig(method="pct_change", factor=0.5, min_history=2)

    lower, upper = adaptive_bounds([0.012345678912, 0.012345678912], config)

    assert (lower, upper) == (0.00617283, 0.0185186)


@pytest.mark.parametrize("value", [1 / 3, 12345678.0, -2 / 3])
def test_a_constant_history_keeps_its_value_within_the_rounded_bounds(value: float) -> None:
    """The value a constant history repeats still passes, though its bounds are rounded."""
    lower, upper = adaptive_bounds([value] * 7, AdaptiveThresholdsConfig())

    assert lower <= value <= upper


def test_a_constant_history_gives_its_value_as_both_thresholds() -> None:
    """IQR and standard deviation of identical values are 0: any change fails (pct_change allows some)."""
    assert adaptive_bounds([0.0] * 7, AdaptiveThresholdsConfig()) == (0.0, 0.0)
    assert adaptive_bounds([5.0] * 7, AdaptiveThresholdsConfig(method="zscore")) == (5.0, 5.0)


def test_config_defaults_and_validation() -> None:
    """IQR over 28 days, 7 values needed; min_history can't exceed window_days, factor must be positive."""
    config = AdaptiveThresholdsConfig()
    assert (config.method, config.window_days, config.multiplier, config.how, config.min_history) == (
        "iqr",
        28,
        1.5,
        "both",
        7,
    )
    assert AdaptiveThresholdsConfig(window_days=5).min_history == 5
    assert AdaptiveThresholdsConfig.model_validate({"window_days": 5}).min_history == 5
    with pytest.raises(ValidationError, match="can't be more than window_days"):
        AdaptiveThresholdsConfig(window_days=5, min_history=6)
    with pytest.raises(ValidationError):
        AdaptiveThresholdsConfig(factor=0)
    with pytest.raises(ValidationError):
        AdaptiveThresholdsConfig.model_validate({"method": "mad"})
    with pytest.raises(ValidationError):
        AdaptiveThresholdsConfig.model_validate({"window": 7})


def test_a_min_history_from_window_days_stays_unset() -> None:
    """Defaults built in code merge key by key: their derived min_history doesn't pass on to another window_days."""
    config = AdaptiveThresholdsConfig(window_days=5)

    assert config.min_history == 5
    assert config.model_dump(exclude_unset=True) == {"window_days": 5}


def test_a_date_filter_without_a_value_gives_today() -> None:
    """A check whose date filter has no value (e.g. `!=` NULL) doesn't stop the run, as its result has no DATE."""
    check = NullRatioCheck(
        database_accessor="",
        database_provider=None,
        table="orders",
        check_column="x",
        filters={"d": {"column": "d", "type": "date", "operator": "!=", "value": None}},
    )

    before = dt.datetime.now(tz=dt.UTC).date()
    day = check_date(check)
    after = dt.datetime.now(tz=dt.UTC).date()

    # Either day, if the call crossed midnight UTC (https://github.com/ottogroup/koality/issues/382)
    assert day in {before, after}
