# Copyright (c) 2026 koality maintainers
"""Unit tests for the check registry and the shared check parameters."""

import inspect

import pytest
from pydantic import ValidationError

from koality import checks
from koality.checks import CheckOptions, ColumnTransformationCheck, DataQualityCheck
from koality.exceptions import KoalityError
from koality.executor import CHECK_MAP
from koality.models import Config

pytestmark = pytest.mark.unit

COMMON = ["database_accessor", "database_provider"]
THRESHOLDS = ["lower_threshold", "upper_threshold"]

# Positional parameter order before the registry refactor; callers may rely on it
POSITIONAL_PARAMETERS = {
    "NullRatioCheck": [*COMMON, "table", "check_column", *THRESHOLDS],
    "DuplicateCheck": [*COMMON, "table", "check_column", *THRESHOLDS],
    "SumCheck": [*COMMON, "table", "check_column", *THRESHOLDS],
    "StddevCheck": [*COMMON, "table", "check_column", *THRESHOLDS],
    "QuantileCheck": [*COMMON, "table", "check_column", *THRESHOLDS],
    "StringLengthCheck": [*COMMON, "table", "check_column", *THRESHOLDS],
    "RangeRatioCheck": [*COMMON, "table", "check_column", *THRESHOLDS],
    "CountCheck": [*COMMON, "table", "check_column", *THRESHOLDS],
    "AverageCheck": [*COMMON, "table", "check_column", *THRESHOLDS],
    "MaxCheck": [*COMMON, "table", "check_column", *THRESHOLDS],
    "MinCheck": [*COMMON, "table", "check_column", *THRESHOLDS],
    "RegexMatchCheck": [*COMMON, "table", "check_column", "regex_to_match", *THRESHOLDS],
    "ValuesInSetCheck": [*COMMON, "table", "check_column", "value_set", *THRESHOLDS],
    "RollingValuesInSetCheck": [*COMMON, "table", "check_column", "value_set", *THRESHOLDS],
    "ValueSetCheck": [*COMMON, "table", "check_column", "value_set", *THRESHOLDS],
    "OccurrenceCheck": [*COMMON, "max_or_min", "table", "check_column", *THRESHOLDS],
    "MatchRateCheck": [
        *COMMON,
        "left_table",
        "right_table",
        "check_column",
        "join_columns",
        "join_columns_left",
        "join_columns_right",
        *THRESHOLDS,
    ],
    "RelCountChangeCheck": [*COMMON, "table", "check_column", "rolling_days", *THRESHOLDS],
    "RelChangeCheck": [*COMMON, "table", "check_column", "rolling_days", *THRESHOLDS],
    "IqrOutlierCheck": [*COMMON, "check_column", "table", "interval_days", "how", "iqr_factor"],
    "FreshnessCheck": [*COMMON, "table", "check_column", *THRESHOLDS],
    "LagCheck": [*COMMON, "table", "start_column", "end_column", *THRESHOLDS],
    "CustomSqlCheck": [*COMMON, "table", "name", "sql", *THRESHOLDS],
    "ConditionCheck": [*COMMON, "table", "name", "condition", *THRESHOLDS],
    "ReconciliationCheck": [*COMMON, "left_table", "right_table", "name", "aggregate", *THRESHOLDS],
    "DriftCheck": [*COMMON, "table", "check_column", "reference_days", *THRESHOLDS],
    "SchemaCheck": [*COMMON, "table", "expected", *THRESHOLDS],
    "DistinctRatioCheck": [*COMMON, "table", "check_column", *THRESHOLDS],
    "DateGapCheck": [*COMMON, "table", "window_days", *THRESHOLDS],
    "RowDiffCheck": [*COMMON, "left_table", "right_table", "join_columns", "compare_columns", *THRESHOLDS],
}


def test_registry_matches_config_models() -> None:
    """Test that every check class has a config model and vice versa, and abstract bases are not checks."""
    concrete = {
        name
        for name, obj in vars(checks).items()
        if inspect.isclass(obj) and issubclass(obj, DataQualityCheck) and not inspect.isabstract(obj)
    }
    assert set(CHECK_MAP) == concrete == set(POSITIONAL_PARAMETERS)
    assert all(CHECK_MAP[name] is getattr(checks, name) for name in concrete)


@pytest.mark.parametrize(("name", "expected"), POSITIONAL_PARAMETERS.items())
def test_positional_parameters_are_unchanged(name: str, expected: list[str]) -> None:
    """Test that the positional parameter order of every check stayed the same."""
    parameters = inspect.signature(CHECK_MAP[name].__init__).parameters.values()
    assert [p.name for p in parameters if p.kind == p.POSITIONAL_OR_KEYWORD and p.name != "self"] == expected


@pytest.mark.parametrize("name", POSITIONAL_PARAMETERS)
def test_every_check_accepts_the_common_options(name: str) -> None:
    """Test that the shared keyword options reach every check, explicitly or through **options."""
    parameters = inspect.signature(CHECK_MAP[name].__init__).parameters
    accepts_options = any(p.kind == p.VAR_KEYWORD for p in parameters.values())
    assert accepts_options or set(CheckOptions.__annotations__) <= set(parameters)


def test_check_options_match_base_keyword_options() -> None:
    """Test that `CheckOptions` lists exactly the keyword options of `DataQualityCheck`."""
    parameters = inspect.signature(DataQualityCheck.__init__).parameters.values()
    assert set(CheckOptions.__annotations__) == {p.name for p in parameters if p.kind == p.KEYWORD_ONLY}


@pytest.mark.parametrize("name", ["NullRatioCheck", "AverageCheck", "MaxCheck", "MinCheck", "SumCheck", "StddevCheck"])
def test_simple_checks_require_check_column(name: str) -> None:
    """Test that simple column checks still require check_column instead of silently using '*'."""
    with pytest.raises(TypeError, match="check_column"):
        CHECK_MAP[name]("", None, "orders")


def test_duplicate_check_requires_check_column_or_check_columns() -> None:
    """DuplicateCheck's check_column may be left out only for a composite key (check_columns)."""
    with pytest.raises(KoalityError, match="check_column"):
        CHECK_MAP["DuplicateCheck"]("", None, "orders")


def test_column_check_without_transformation_name_is_rejected() -> None:
    """Test that a column check without a transformation name fails with a clear error."""

    class NamelessCheck(ColumnTransformationCheck):
        def transformation_statement(self) -> str:
            return "1"

    with pytest.raises(KoalityError, match="transformation_name"):
        NamelessCheck("", None, "orders", "amount")


def test_new_simple_check_needs_only_its_name_and_sql() -> None:
    """Test that a simple column check is just a transformation name and an SQL statement."""

    class StddevCheck(ColumnTransformationCheck):
        transformation_name = "stddev"

        def transformation_statement(self) -> str:
            return f"STDDEV({self.in_memory_column}) AS {self.name}"

    check = StddevCheck("", None, "orders", "amount", 0, 10, extra_info="see runbook")

    assert check.name == "amount_stddev"
    assert (check.lower_threshold, check.upper_threshold, check.extra_info_string) == (0, 10, " see runbook")
    assert "STDDEV(amount) AS amount_stddev" in check.query


def _registry_config(global_defaults: dict, bundle_defaults: dict) -> dict:
    return {
        "name": "registry",
        "database_setup": "",
        "database_accessor": "",
        "defaults": global_defaults,
        "check_bundles": [
            {
                "name": "b",
                "defaults": bundle_defaults,
                "checks": [{"check_type": "CountCheck", "table": "t", "check_column": "*", "lower_threshold": 1}],
            },
        ],
    }


@pytest.mark.parametrize("level", ["global", "bundle"])
@pytest.mark.parametrize("check_type", ["NoSuchCheck", "DataQualityCheck", "ColumnTransformationCheck", 5])
def test_defaults_reject_unknown_check_types(check_type: object, level: str) -> None:
    """Only concrete check types are accepted in the global and a bundle's defaults, also where checks set their own.

    A typo in the global defaults went unnoticed (https://github.com/ottogroup/koality/issues/193).
    """
    defaults = {"check_type": check_type}
    config = _registry_config(defaults, {}) if level == "global" else _registry_config({}, defaults)

    with pytest.raises(ValidationError, match=r"Unknown check_type|Input should be a valid string"):
        Config.model_validate(config)


def test_global_defaults_check_type_error_does_not_repeat_the_defaults() -> None:
    """The error names the check_type, not the whole defaults, whose alert URLs are secrets."""
    url = "https://hooks.slack.com/services/T0/B0/not-a-real-secret"
    config = _registry_config({"check_type": "CountChek", "alerts": [{"type": "slack", "url": url}]}, {})

    with pytest.raises(ValidationError, match=r"defaults\.check_type") as error:
        Config.model_validate(config)
    assert "not-a-real-secret" not in str(error.value)


@pytest.mark.parametrize("check_type", ["CountCheck", None])
def test_global_defaults_accept_a_check_type(check_type: str | None) -> None:
    """A known check_type (or none) in the global defaults is fine; the check's own wins."""
    config = Config.model_validate(_registry_config({"check_type": check_type}, {}))

    assert config.check_bundles[0].checks[0].check_type == "CountCheck"


@pytest.mark.parametrize(
    ("name", "args", "kwargs"),
    [
        ("RollingValuesInSetCheck", ("", None, "orders", "category", ["a"]), {}),
        ("ValueSetCheck", ("", None, "orders", "category"), {"direction": "set_in_values", "reference_days": 3}),
        ("RelCountChangeCheck", ("", None, "orders", "*", 7), {}),
        ("RelChangeCheck", ("", None, "orders", "*", 7), {"aggregate": "count"}),
        ("IqrOutlierCheck", ("", None, "amount", "orders", 7, "both", 1.5), {"min_history": 1}),
        ("DateGapCheck", ("", None, "orders", 7), {}),
    ],
)
@pytest.mark.parametrize(
    "filters",
    [None, {"shop": {"column": "shop_id", "value": "S1"}}, {"day": {"column": "dt", "type": "date"}}],
)
def test_rolling_checks_require_a_date_filter(name: str, args: tuple, kwargs: dict, filters: dict | None) -> None:
    """Test that rolling-window checks reject a missing date filter or one without a value."""
    with pytest.raises(KoalityError, match=f"{name} requires a filter with type='date'"):
        CHECK_MAP[name](*args, filters=filters, **kwargs)
