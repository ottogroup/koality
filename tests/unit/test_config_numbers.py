# Copyright (c) 2026 koality maintainers
"""The numbers of the config: no boolean, and days, bins and iqr_factor validated as the checks validate them."""

import math
from typing import Any

import pytest
from pydantic import BaseModel, ValidationError

from koality.checks import DriftCheck
from koality.exceptions import KoalityError
from koality.models import (
    Config,
    _DriftCheck,
    _IqrOutlierCheck,
    _RelChangeCheck,
    _RelCountChangeCheck,
    _RollingValuesInSetCheck,
)

pytestmark = pytest.mark.unit

DATE_FILTER = {"day": {"column": "d", "value": "2024-01-31", "type": "date"}}
BASE = {"table": "t", "check_column": "x", "filters": DATE_FILTER}
# Each check's option of days, with the check's model and its other required fields
DAYS = [
    pytest.param(_RollingValuesInSetCheck, "rolling_days", {"value_set": ["a"]}, id="RollingValuesInSetCheck"),
    pytest.param(_RelCountChangeCheck, "rolling_days", {}, id="RelCountChangeCheck"),
    pytest.param(_RelChangeCheck, "rolling_days", {"aggregate": "sum"}, id="RelChangeCheck"),
    pytest.param(
        _IqrOutlierCheck,
        "interval_days",
        {"how": "both", "iqr_factor": 1.5, "min_history": 1},
        id="IqrOutlierCheck",
    ),
    pytest.param(_DriftCheck, "reference_days", {"method": "psi"}, id="DriftCheck"),
]
IQR = {**BASE, "check_type": "IqrOutlierCheck", "interval_days": 7, "how": "both"}
DRIFT = {**BASE, "check_type": "DriftCheck", "reference_days": 7, "method": "psi"}


@pytest.mark.parametrize(("model", "option", "fields"), DAYS)
@pytest.mark.parametrize("value", [True, False])
def test_days_are_not_a_bool(model: type[BaseModel], option: str, fields: dict[str, Any], value: bool) -> None:  # noqa: FBT001
    """A boolean (e.g. `interval_days: true`) is a mistake, not 1 day."""
    check = {**BASE, "check_type": model.__name__.removeprefix("_"), **fields, option: value}
    with pytest.raises(ValidationError, match="expected a number, not"):
        model.model_validate(check)


@pytest.mark.parametrize(("model", "option", "fields"), DAYS)
@pytest.mark.parametrize("value", ["7", 7.0])
def test_days_from_text_or_a_whole_float(
    model: type[BaseModel],
    option: str,
    fields: dict[str, Any],
    value: object,
) -> None:
    """A string such as "7" (as `--overwrite` sets it) or a whole float is the number."""
    check = {**BASE, "check_type": model.__name__.removeprefix("_"), **fields, option: value}
    assert getattr(model.model_validate(check), option) == 7


@pytest.mark.parametrize(
    ("bins", "valid"),
    [(2, True), (1000, True), ("10", True), (1, False), (1001, False), (True, False)],
)
def test_bins_from_2_to_1000(bins: object, valid: bool) -> None:  # noqa: FBT001
    """The config and the check take 2 to 1000 bins, and no boolean."""
    if valid:
        assert _DriftCheck.model_validate({**DRIFT, "bins": bins}).bins == int(bins)
        return
    with pytest.raises(ValidationError, match="bins"):
        _DriftCheck.model_validate({**DRIFT, "bins": bins})
    with pytest.raises(KoalityError, match="bins must be a whole number from 2 to 1000"):
        DriftCheck("", None, "t", "x", 7, method="psi", bins=bins, filters=DATE_FILTER)  # ty: ignore[invalid-argument-type]


@pytest.mark.parametrize("factor", [1.0, 1.49, 3.01, math.inf, math.nan])
def test_iqr_factor_as_the_check_takes_it(factor: float) -> None:
    """The config rejects an iqr_factor below 1.5, above 3 or not finite, as IqrOutlierCheck does."""
    with pytest.raises(ValidationError, match="iqr_factor"):
        _IqrOutlierCheck.model_validate({**IQR, "iqr_factor": factor, "min_history": 1})
    assert _IqrOutlierCheck.model_validate({**IQR, "iqr_factor": 1.5, "min_history": 1}).iqr_factor == 1.5


def _config(check: dict[str, Any], defaults: dict[str, Any] | None = None) -> Config:
    return Config.model_validate(
        {
            "name": "numbers",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {"table": "t", "filters": DATE_FILTER, **(defaults or {})},
            "check_bundles": [{"name": "b", "checks": [check]}],
        },
    )


COUNT = {"check_type": "CountCheck", "check_column": "*"}


@pytest.mark.parametrize(
    ("check", "defaults"),
    [
        pytest.param({**COUNT, "upper_threshold": True}, None, id="upper_threshold"),
        pytest.param(COUNT, {"lower_threshold": False}, id="lower_threshold in the defaults"),
        pytest.param({**COUNT, "diagnostics": {"sample_size": True}}, None, id="diagnostics.sample_size"),
        pytest.param({**COUNT, "adaptive_thresholds": {"factor": True}}, None, id="adaptive_thresholds.factor"),
        pytest.param(
            {**COUNT, "adaptive_thresholds": {"window_days": True}},
            None,
            id="adaptive_thresholds.window_days",
        ),
        pytest.param(
            {**COUNT, "adaptive_thresholds": {"min_history": True}},
            None,
            id="adaptive_thresholds.min_history",
        ),
        pytest.param({"check_type": "QuantileCheck", "check_column": "x", "quantile": True}, None, id="quantile"),
        pytest.param({"check_type": "RangeRatioCheck", "check_column": "x", "min_value": False}, None, id="min_value"),
        pytest.param({"check_type": "RangeRatioCheck", "check_column": "x", "max_value": True}, None, id="max_value"),
        pytest.param(
            {"check_type": "IqrOutlierCheck", **IQR, "iqr_factor": True, "min_history": 1},
            None,
            id="iqr_factor",
        ),
    ],
)
def test_no_number_is_a_bool(check: dict[str, Any], defaults: dict[str, Any] | None) -> None:
    """`true` or `false` where the config expects a number is an error naming the boolean, not 1 or 0."""
    with pytest.raises(ValidationError, match=r"expected a number, not (True|False)"):
        _config(check, defaults)


def test_numbers_from_text() -> None:
    """A threshold as text (as `--overwrites` sets it) is still the number."""
    (check,) = _config({**COUNT, "lower_threshold": "1", "upper_threshold": "inf"}).check_bundles[0].checks

    assert (check.lower_threshold, check.upper_threshold) == (1.0, math.inf)


@pytest.mark.parametrize(
    ("check", "defaults"),
    [
        pytest.param({**COUNT, "upper_threshold": math.nan}, None, id="upper_threshold"),
        pytest.param({**COUNT, "lower_threshold": "nan"}, None, id="lower_threshold as text"),
        pytest.param(COUNT, {"upper_threshold": math.nan}, id="upper_threshold in the defaults"),
    ],
)
def test_no_threshold_is_nan(check: dict[str, Any], defaults: dict[str, Any] | None) -> None:
    """A NaN threshold, which no value passes, is an error; infinity is an open side."""
    with pytest.raises(ValidationError, match=r"not NaN"):
        _config(check, defaults)
    (count,) = _config({**COUNT, "lower_threshold": "-inf", "upper_threshold": 5}).check_bundles[0].checks
    assert (count.lower_threshold, count.upper_threshold) == (-math.inf, 5)


@pytest.mark.parametrize(
    ("check", "defaults"),
    [
        pytest.param({**COUNT, "lower_threshold": 10, "upper_threshold": 5}, None, id="on the check"),
        pytest.param({**COUNT, "lower_threshold": 10}, {"upper_threshold": 5}, id="upper_threshold in the defaults"),
        pytest.param({**COUNT, "upper_threshold": "5"}, {"lower_threshold": 10}, id="lower_threshold in the defaults"),
        pytest.param(
            {**COUNT, "lower_threshold": "inf", "upper_threshold": 1e308},
            None,
            id="lower_threshold infinite",
        ),
    ],
)
def test_no_lower_threshold_above_the_upper(check: dict[str, Any], defaults: dict[str, Any] | None) -> None:
    """A lower_threshold above the upper_threshold, once merged with the defaults, is an error: no value passes."""
    with pytest.raises(ValidationError, match=r"lower_threshold \(.*\) is above upper_threshold \(.*\)"):
        _config(check, defaults)


@pytest.mark.parametrize(
    ("check", "defaults"),
    [
        pytest.param({**COUNT, "lower_threshold": "inf"}, None, id="lower_threshold inf"),
        pytest.param({**COUNT, "upper_threshold": -math.inf}, None, id="upper_threshold -inf"),
        pytest.param(COUNT, {"lower_threshold": math.inf}, id="lower_threshold inf in the defaults"),
    ],
)
def test_no_threshold_closes_the_range_at_infinity(check: dict[str, Any], defaults: dict[str, Any] | None) -> None:
    """A lower_threshold of inf or an upper_threshold of -inf is an error: only an infinite value would pass."""
    with pytest.raises(ValidationError, match=r"only an infinite value would pass"):
        _config(check, defaults)


def test_a_check_threshold_overrides_an_inverted_default() -> None:
    """Only the merged thresholds count: a check's own lower_threshold below the defaults' upper one is fine."""
    (check,) = (
        _config({**COUNT, "lower_threshold": 1}, {"lower_threshold": 10, "upper_threshold": 5}).check_bundles[0].checks
    )

    assert (check.lower_threshold, check.upper_threshold) == (1, 5)


@pytest.mark.parametrize(
    "defaults",
    [{"lower_threshold": 10, "upper_threshold": 5}, {"lower_threshold": math.inf}],
    ids=["inverted", "lower_threshold inf"],
)
def test_an_iqr_outlier_check_ignores_default_thresholds(defaults: dict[str, Any]) -> None:
    """IqrOutlierCheck computes its thresholds itself, so ones from the defaults that it drops aren't validated."""
    iqr = {
        "check_type": "IqrOutlierCheck",
        "check_column": "x",
        "interval_days": 7,
        "how": "both",
        "iqr_factor": 1.5,
        "min_history": 1,
    }

    (check,) = _config(iqr, defaults).check_bundles[0].checks

    assert check.check_type == "IqrOutlierCheck"
