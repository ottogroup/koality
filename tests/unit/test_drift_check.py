# Copyright (c) 2026 koality maintainers
"""DriftCheck's configuration and constructor validation."""

from typing import Any

import pytest
from pydantic import ValidationError

from koality.checks import DriftCheck
from koality.exceptions import KoalityError
from koality.models import Config

pytestmark = pytest.mark.unit

DATE_FILTER = {"day": {"column": "d", "value": "2024-01-10", "type": "date"}}


def _config(check: dict[str, Any]) -> Config:
    return Config.model_validate(
        {
            "name": "drift",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {"table": "events", "filters": DATE_FILTER},
            "check_bundles": [{"name": "b", "checks": [{"check_type": "DriftCheck", **check}]}],
        },
    )


@pytest.mark.parametrize(
    ("check", "message"),
    [
        ({"check_column": "x", "method": "psi"}, "reference_days"),
        ({"check_column": "x", "reference_days": 0, "method": "psi"}, "reference_days"),
        ({"check_column": "x", "reference_days": 7}, "method"),
        ({"check_column": "x", "reference_days": 7, "method": "chi2"}, "method"),
        ({"check_column": "x", "reference_days": 7, "method": "psi", "bins": 1}, "bins"),
        ({"check_column": "x", "reference_days": 7, "method": "ks", "bins": 10}, "bins only apply"),
        ({"check_column": "*", "reference_days": 7, "method": "psi"}, "only supported by"),
    ],
)
def test_invalid_configuration(check: dict[str, Any], message: str) -> None:
    """A missing or non-positive window, a missing or unknown method, bins with KS or below 2, and rows are rejected."""
    with pytest.raises(ValidationError, match=message):
        _config(check)


@pytest.mark.parametrize(
    ("options", "message"),
    [
        ({"reference_days": 0}, "reference_days"),
        ({"method": "chi2"}, "method"),
        ({"method": "ks", "bins": 10}, "bins"),
        ({"bins": 1}, "bins"),
        ({"bins": 2.5}, "bins must be a whole number from 2 to 1000, not 2.5"),
        ({"bins": True}, "bins must be a whole number"),
        ({"bins": "10"}, "bins must be a whole number"),
        ({"check_column": "*"}, "'\\*'"),
        ({"filters": {}}, "type='date'"),
    ],
)
def test_the_check_class_validates_too(options: dict[str, Any], message: str) -> None:
    """Created in code, the check rejects the same settings and bins that aren't whole; it needs a date filter."""
    arguments = {"check_column": "x", "reference_days": 7, "method": "psi", "filters": DATE_FILTER, **options}
    with pytest.raises(KoalityError, match=message):
        DriftCheck("", None, "events", **arguments)


def test_name_and_window() -> None:
    """The metric is named after the column and method; the date filter only selects the days, not a filter."""
    check = DriftCheck("", None, "events", "x", 7, method="ks", filters=DATE_FILTER)

    assert check.name == "x_ks"
    assert DriftCheck("", None, "events", "x", 7, method="psi", bins=10, filters=DATE_FILTER).name == "x_psi_10_bins"
    assert DriftCheck("", None, "events", "x", 7, method="psi", bins=10.0, filters=DATE_FILTER).name == "x_psi_10_bins"  # ty: ignore[invalid-argument-type]
    assert check.filters == {}
    assert "BETWEEN DATE '2024-01-10' - INTERVAL 7 DAY AND DATE '2024-01-10'" in check.query


def test_failure_message_keeps_each_values_shares_together() -> None:
    """The message shows each value with its share and reference share, not one flat list."""
    check = DriftCheck("", None, "events", "x", 7, method="psi", filters=DATE_FILTER)
    check.diagnostics = {
        "description": "Values whose share changed the most (share, reference share)",
        "rows": [
            {"value": "b", "share": 0.25, "reference_share": 0.5},
            {"value": "a", "share": 0.75, "reference_share": 0.5},
        ],
    }

    assert check._diagnostics_string() == (  # noqa: SLF001
        " Values whose share changed the most (share, reference share): 'b' (0.25, 0.5), 'a' (0.75, 0.5)."
    )
