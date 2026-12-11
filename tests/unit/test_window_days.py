# Copyright (c) 2026 koality maintainers
"""The number of days of a check's window, validated when the check is created in code."""

import re
from collections.abc import Callable

import pytest

from koality.checks import (
    DataQualityCheck,
    DriftCheck,
    IqrOutlierCheck,
    RelChangeCheck,
    RelCountChangeCheck,
    RollingValuesInSetCheck,
)
from koality.exceptions import KoalityError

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
