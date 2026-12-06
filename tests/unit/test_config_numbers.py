# Copyright (c) 2026 koality maintainers
"""The numbers of the check configs: days, bins and iqr_factor are validated as the checks validate them."""

import math
from typing import Any

import pytest
from pydantic import BaseModel, ValidationError

from koality.checks import DriftCheck
from koality.exceptions import KoalityError
from koality.models import _DriftCheck, _IqrOutlierCheck, _RelCountChangeCheck, _RollingValuesInSetCheck

pytestmark = pytest.mark.unit

DATE_FILTER = {"day": {"column": "d", "value": "2024-01-31", "type": "date"}}
BASE = {"table": "t", "check_column": "x", "filters": DATE_FILTER}
# Each check's option of days, with the check's model and its other required fields
DAYS = [
    pytest.param(_RollingValuesInSetCheck, "rolling_days", {"value_set": ["a"]}, id="RollingValuesInSetCheck"),
    pytest.param(_RelCountChangeCheck, "rolling_days", {}, id="RelCountChangeCheck"),
    pytest.param(_IqrOutlierCheck, "interval_days", {"how": "both", "iqr_factor": 1.5}, id="IqrOutlierCheck"),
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


@pytest.mark.parametrize("factor", [1.0, 1.49, math.inf, math.nan])
def test_iqr_factor_as_the_check_takes_it(factor: float) -> None:
    """The config rejects an iqr_factor below 1.5 or not finite, as IqrOutlierCheck does."""
    with pytest.raises(ValidationError, match="iqr_factor"):
        _IqrOutlierCheck.model_validate({**IQR, "iqr_factor": factor})
    assert _IqrOutlierCheck.model_validate({**IQR, "iqr_factor": 1.5}).iqr_factor == 1.5
