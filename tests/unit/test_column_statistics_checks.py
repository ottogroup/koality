# Copyright (c) 2026 koality maintainers
"""Configuration and constructor validation of the column statistics checks and DuplicateCheck's composite keys."""

import datetime as dt
import math
from decimal import Decimal
from typing import Any

import pytest
from pydantic import ValidationError

from koality.checks import DuplicateCheck, QuantileCheck, RangeRatioCheck, StringLengthCheck, SumCheck
from koality.exceptions import KoalityError
from koality.models import Config

pytestmark = pytest.mark.unit


def _config(check: dict[str, Any]) -> Config:
    return Config.model_validate(
        {
            "name": "statistics",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {"table": "orders", "lower_threshold": 0},
            "check_bundles": [{"name": "b", "checks": [check]}],
        },
    )


@pytest.mark.parametrize(
    ("check", "message"),
    [
        ({"check_type": "QuantileCheck", "check_column": "x"}, "quantile"),
        ({"check_type": "QuantileCheck", "check_column": "x", "quantile": 1.5}, "quantile"),
        ({"check_type": "StringLengthCheck", "check_column": "s"}, "aggregate\n\\s+Field required"),
        ({"check_type": "StringLengthCheck", "check_column": "s", "aggregate": "median"}, "aggregate"),
        ({"check_type": "RangeRatioCheck", "check_column": "x"}, "min_value, max_value or both"),
        ({"check_type": "RangeRatioCheck", "check_column": "x", "min_value": 10, "max_value": 1}, "above"),
        ({"check_type": "RangeRatioCheck", "check_column": "x", "min_value": math.nan}, "must not be NaN"),
        # YAML's `nan` is the text "nan"
        ({"check_type": "RangeRatioCheck", "check_column": "x", "min_value": "nan"}, "must not be NaN"),
        # DuckDB also casts these to NaN
        ({"check_type": "RangeRatioCheck", "check_column": "x", "min_value": "-nan"}, "must not be NaN"),
        ({"check_type": "RangeRatioCheck", "check_column": "x", "max_value": "+NaN"}, "must not be NaN"),
        ({"check_type": "RangeRatioCheck", "check_column": "x", "max_value": "nan()"}, "must not be NaN"),
        (
            {"check_type": "RangeRatioCheck", "check_column": "x", "min_value": 0, "max_value": math.nan},
            "must not be NaN",
        ),
        ({"check_type": "SumCheck", "check_column": "*"}, "only supported by"),
        ({"check_type": "DuplicateCheck", "check_columns": ["a"]}, "check_columns"),
        ({"check_type": "DuplicateCheck"}, "check_column is required"),
    ],
)
def test_invalid_configuration(check: dict[str, Any], message: str) -> None:
    """Bad quantiles and aggregates, a range without (or with NaN) bounds, rows and a key of one column are rejected."""
    with pytest.raises(ValidationError, match=message):
        _config(check)


@pytest.mark.parametrize(
    ("factory", "message"),
    [
        (lambda: QuantileCheck("", None, "orders", "x", quantile=-0.1), "quantile"),
        (lambda: StringLengthCheck("", None, "orders", "s", aggregate="median"), "aggregate"),  # ty: ignore[invalid-argument-type]
        (lambda: RangeRatioCheck("", None, "orders", "x"), "min_value"),
        (lambda: RangeRatioCheck("", None, "orders", "x", min_value=10, max_value=1), "above"),
        (lambda: DuplicateCheck("", None, "orders", check_columns=["a"]), "at least 2"),
        # A boolean isn't 1 or 0, as in the config
        (lambda: QuantileCheck("", None, "orders", "x", quantile=True), "quantile must be a number"),
        (lambda: RangeRatioCheck("", None, "orders", "x", min_value=False), "not booleans"),
        (lambda: RangeRatioCheck("", None, "orders", "x", max_value=True), "not booleans"),
        # DuckDB orders NaN above every number: only NaN is >= NaN, and every value <= NaN
        (lambda: RangeRatioCheck("", None, "orders", "x", min_value=math.nan), "must not be NaN"),
        (lambda: RangeRatioCheck("", None, "orders", "x", max_value=Decimal("NaN")), "must not be NaN"),
        (lambda: RangeRatioCheck("", None, "orders", "x", max_value=" NaN"), "must not be NaN"),
        (lambda: RangeRatioCheck("", None, "orders", "x", min_value="-nan"), "must not be NaN"),
        (lambda: RangeRatioCheck("", None, "orders", "x", max_value="NaN(1)"), "must not be NaN"),
        (
            lambda: QuantileCheck("", None, "orders", "x", quantile=0.5, upper_threshold=True),
            "upper_threshold must be a number",
        ),
        (lambda: SumCheck("", None, "orders", "x", lower_threshold=False), "lower_threshold must be a number"),
        # NaN passes no comparison: the check would fail whatever its value
        (lambda: SumCheck("", None, "orders", "x", upper_threshold=math.nan), "upper_threshold must be .* not NaN"),
        (
            lambda: SumCheck("", None, "orders", "x", lower_threshold=Decimal("NaN")),
            "lower_threshold must be .* not NaN",
        ),
        # Nor is another non-number, which failed with a TypeError once the check ran
        (lambda: SumCheck("", None, "orders", "x", lower_threshold=None), "lower_threshold must be a number"),
        (lambda: SumCheck("", None, "orders", "x", upper_threshold="5"), "upper_threshold must be a number"),
        (lambda: QuantileCheck("", None, "orders", "x", quantile="0.5"), "quantile must be a number"),
        # A Decimal NaN raised decimal.InvalidOperation (https://github.com/ottogroup/koality/issues/478)
        (lambda: QuantileCheck("", None, "orders", "x", quantile=Decimal("NaN")), "quantile must be a number"),
        (lambda: QuantileCheck("", None, "orders", "x", quantile=Decimal("sNaN")), "quantile must be a number"),
        (lambda: QuantileCheck("", None, "orders", "x", quantile=math.nan), "quantile must be a number"),
        # No value is both at least 10 and at most 5: the check could never pass
        (
            lambda: SumCheck("", None, "orders", "x", lower_threshold=10, upper_threshold=Decimal(5)),
            r"lower_threshold \(10\) is above upper_threshold \(Decimal\('5'\)\)",
        ),
        (
            lambda: SumCheck("", None, "orders", "x", lower_threshold=math.inf, upper_threshold=1e308),
            "lower_threshold .* is above",
        ),
        # Only an infinite value would pass
        (lambda: SumCheck("", None, "orders", "x", lower_threshold=math.inf), "only an infinite value would pass"),
        (
            lambda: SumCheck("", None, "orders", "x", upper_threshold=Decimal("-Infinity")),
            "only an infinite value would pass",
        ),
    ],
)
def test_the_check_classes_validate_too(factory: Any, message: str) -> None:  # noqa: ANN401
    """Created in code, the checks reject the same settings, and booleans as numbers."""
    with pytest.raises(KoalityError, match=message):
        factory()


def test_names() -> None:
    """The metric names say the quantile, the aggregate and the key's columns."""
    assert QuantileCheck("", None, "orders", "x", quantile=0.95).name == "x_quantile_0_95"
    # Not "1e-05", which isn't valid in an identifier
    assert QuantileCheck("", None, "orders", "x", quantile=0.00001).name == "x_quantile_0_00001"
    assert StringLengthCheck("", None, "orders", "s", aggregate="max").name == "s_max_length"
    assert RangeRatioCheck("", None, "orders", "x", max_value=1).name == "x_range_ratio"
    key = DuplicateCheck("", None, "orders", check_columns=["order_id", "info.line"])
    assert (key.name, key.check_column) == ("order_id_line_duplicates", "order_id, info.line")


@pytest.mark.parametrize(
    ("column", "name"),
    [
        ('meta."x"', "x_sum"),
        ('"meta".x', "x_sum"),
        ('"my.amount"', "my_amount_sum"),
        ('meta."unit price"', "unit_price_sum"),
        ('"1st"', "_1st_sum"),
        ("meta.x", "x_sum"),
    ],
)
def test_a_quoted_column_name_gives_a_valid_metric_name(column: str, name: str) -> None:
    """The metric name has the column's last part without its quotes, made a name.

    A quoted part kept its quotes, e.g. `"x"_sum` (https://github.com/ottogroup/koality/issues/294).
    """
    assert SumCheck("", None, "orders", column).name == name
    key = DuplicateCheck("", None, "orders", check_columns=["id", column])
    assert key.name == f"id_{name.removesuffix('_sum')}_duplicates"


def test_range_bounds_are_literals() -> None:
    """A text bound is quoted (with its quotes doubled), a number isn't."""
    check = RangeRatioCheck("", None, "orders", "s", min_value="O'Brien", max_value=5)

    assert check.in_range() == "s >= 'O''Brien' AND s <= 5"


def test_a_checks_own_check_column_overrides_default_check_columns() -> None:
    """A composite key from the defaults doesn't replace the check_column a check sets itself."""
    config = Config.model_validate(
        {
            "name": "statistics",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {"table": "orders", "check_columns": ["a", "b"], "upper_threshold": 0},
            "check_bundles": [
                {
                    "name": "b",
                    "checks": [{"check_type": "DuplicateCheck"}, {"check_type": "DuplicateCheck", "check_column": "c"}],
                },
            ],
        },
    )

    keys = [(check.check_column, check.check_columns) for check in config.check_bundles[0].checks]
    assert keys == [("a, b", ["a", "b"]), ("c", None)]


def test_a_bundles_check_column_overrides_global_check_columns() -> None:
    """The most specific defaults decide: a bundle's check_column replaces a composite key of the global defaults."""
    config = Config.model_validate(
        {
            "name": "statistics",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {"table": "orders", "check_columns": ["a", "b"], "upper_threshold": 0},
            "check_bundles": [
                {"name": "b", "defaults": {"check_column": "c"}, "checks": [{"check_type": "DuplicateCheck"}]},
            ],
        },
    )

    (check,) = config.check_bundles[0].checks
    assert (check.check_column, check.check_columns) == ("c", None)


def test_a_range_bound_may_be_a_timestamp() -> None:
    """A YAML timestamp is a bound, as a date is."""
    bound = dt.datetime(2024, 1, 1, 12, tzinfo=dt.UTC)
    config = _config({"check_type": "RangeRatioCheck", "check_column": "t", "min_value": bound})

    assert config.check_bundles[0].checks[0].min_value == bound


def test_equal_thresholds_are_one_value() -> None:
    """A lower_threshold equal to the upper_threshold passes exactly that value, as with `upper_threshold: 0`."""
    check = SumCheck("", None, "orders", "x", lower_threshold=0, upper_threshold=0)

    assert (check.lower_threshold, check.upper_threshold) == (0, 0)
