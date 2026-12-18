# Copyright (c) 2026 koality maintainers
"""Unit tests of ValueSetCheck, DistinctRatioCheck and DateGapCheck.

https://github.com/ottogroup/koality/issues/452, https://github.com/ottogroup/koality/issues/457,
https://github.com/ottogroup/koality/issues/453
"""

import duckdb
import pytest

from koality.backends import BigQueryBackend
from koality.checks import DateGapCheck, DistinctRatioCheck, RollingValuesInSetCheck, ValueSetCheck
from koality.exceptions import KoalityError
from koality.models import _BaseValuesInSetCheck, _ValueSetCheck, config_json_schema

pytestmark = pytest.mark.unit

DAY = {"day": {"column": "d", "value": "2024-01-10", "type": "date"}}


def test_value_set_check_takes_the_values_of_values_in_set_check() -> None:
    """ValueSetCheck's optional value_set takes the same values as RollingValuesInSetCheck's (e.g. once widened)."""
    base = _BaseValuesInSetCheck.model_fields["value_set"].annotation
    assert _ValueSetCheck.model_fields["value_set"].annotation == base | None


def test_reference_days_or_a_set_repeating_values_pass_the_schema() -> None:
    """Editors accept a ValueSetCheck with reference_days, and a value_set with a value twice, as koality does."""
    jsonschema = pytest.importorskip("jsonschema")
    check = {"check_type": "ValueSetCheck", "table": "t", "check_column": "c", "direction": "set_in_values"}
    config = {
        "name": "n",
        "database_setup": "",
        "database_accessor": "",
        "defaults": {"filters": DAY},
        "check_bundles": [
            {"name": "b", "checks": [{**check, "reference_days": 3}, {**check, "value_set": ["a", "a"]}]},
        ],
    }

    errors = [error.message for error in jsonschema.Draft202012Validator(config_json_schema()).iter_errors(config)]

    assert not errors


def test_set_in_values_counts_the_set_s_distinct_values() -> None:
    """The query divides the set's values that occur by the set's size, and has its own name."""
    check = ValueSetCheck("", None, "orders", "shop", ["DE", "AT"], 1, direction="set_in_values")

    assert check.name == "shop_expected_values_ratio"
    assert (
        "(MAX(CASE WHEN shop = 'AT' THEN 1 ELSE 0 END) + MAX(CASE WHEN shop = 'DE' THEN 1 ELSE 0 END)) * 1e0 / 2"
        in check.query
    )
    assert check.failing_row_condition() is None


def test_reference_days_take_the_days_before_s_values() -> None:
    """With reference_days, set_in_values is one aggregate, also at the source; values_in_set isn't one."""
    check = ValueSetCheck("", None, "orders", "shop", direction="set_in_values", reference_days=3, filters=DAY)
    known = ValueSetCheck("", None, "orders", "shop", direction="values_in_set", reference_days=3, filters=DAY)

    assert (check.name, known.name) == ("shop_reference_values_ratio", "shop_known_values_ratio")
    assert check.source_aggregate(BigQueryBackend(duckdb.connect(), "bq", None)) == (
        "CASE WHEN COUNT(DISTINCT CASE WHEN CAST(d AS DATE) < DATE '2024-01-10' THEN shop END) = 0 THEN 1e0 "
        "ELSE (COUNT(DISTINCT CASE WHEN CAST(d AS DATE) < DATE '2024-01-10' THEN shop END) "
        "+ COUNT(DISTINCT CASE WHEN CAST(d AS DATE) = DATE '2024-01-10' THEN shop END) - COUNT(DISTINCT shop)) * 1e0 "
        "/ COUNT(DISTINCT CASE WHEN CAST(d AS DATE) < DATE '2024-01-10' THEN shop END) END"
    )
    assert known.source_aggregate(BigQueryBackend(duckdb.connect(), "bq", None)) is None


@pytest.mark.parametrize(
    ("value_set", "reference_days", "message"),
    [
        (None, None, "exactly one of value_set"),
        (["DE"], 3, "exactly one of value_set"),
        ([], None, "'value_set' must not be empty"),
        (None, 0, "reference_days must be a whole number of at least 1"),
    ],
)
def test_the_set_is_one_of_value_set_and_reference_days(
    value_set: list | None,
    reference_days: int | None,
    message: str,
) -> None:
    """The check rejects both sets or neither, an empty one, and no days, as the config does."""
    with pytest.raises(KoalityError, match=message):
        ValueSetCheck(
            "",
            None,
            "orders",
            "shop",
            value_set,
            direction="set_in_values",
            reference_days=reference_days,
            filters=DAY,
        )


def test_reference_days_need_a_date_filter() -> None:
    """The days before are the date filter's."""
    with pytest.raises(KoalityError, match="ValueSetCheck requires a filter with type='date'"):
        ValueSetCheck("", None, "orders", "shop", direction="set_in_values", reference_days=3)


def test_an_unknown_direction_is_rejected() -> None:
    """The check rejects a direction other than the two, as the config does."""
    with pytest.raises(KoalityError, match='direction must be "values_in_set" or "set_in_values"'):
        ValueSetCheck("", None, "orders", "shop", ["DE"], direction="both")  # ty: ignore[invalid-argument-type]


def test_a_value_set_check_needs_a_direction() -> None:
    """The direction has no default, in the check class either."""
    with pytest.raises(TypeError, match="direction"):
        ValueSetCheck("", None, "orders", "shop", ["DE"], filters=DAY)  # ty: ignore[missing-argument]


def test_the_schema_requires_a_direction() -> None:
    """Editors require a ValueSetCheck's direction, which no defaults give."""
    definitions = config_json_schema()["$defs"]

    assert definitions["_ValueSetCheck"]["required"] == ["check_type", "direction"]
    assert "direction" not in definitions["_GlobalDefaults"]["properties"]


def test_the_schema_rejects_a_date_gap_check_column() -> None:
    """Editors reject a DateGapCheck's check_column, as koality does: it checks the date filter's column."""
    assert config_json_schema()["$defs"]["_DateGapCheck"]["properties"]["check_column"] == {"type": "null"}


def test_distinct_ratio_divides_by_the_non_null_values() -> None:
    """Its value is NULL without values, in DuckDB and at the source."""
    check = DistinctRatioCheck("", None, "orders", "customer", 0.5)

    assert check.name == "customer_distinct_ratio"
    assert "COUNT(DISTINCT customer) * 1e0 / NULLIF(COUNT(customer), 0) AS customer_distinct_ratio" in check.query
    assert check.source_aggregate(BigQueryBackend(duckdb.connect(), "bq", None)) == (
        "COUNT(DISTINCT customer) * 1e0 / NULLIF(COUNT(customer), 0)"
    )


def test_date_gap_reads_the_rows_per_day_of_its_window() -> None:
    """The window ends on the date filter's day; the source query applies the other filters, in the source's SQL."""
    filters = {**DAY, "shop": {"column": "shop", "value": "O'Brien"}}
    check = DateGapCheck("", None, "orders", 7, upper_threshold=0, filters=filters)

    assert (check.name, check.check_column, check.first_day.isoformat()) == ("d_gap_days", "d", "2024-01-04")
    query = " ".join(check.source_query(BigQueryBackend(duckdb.connect(), "bq", None), "`ds.orders`").split())
    assert query == (
        "SELECT CAST(d AS DATE) AS koality_day, COUNT(*) AS koality_rows FROM `ds.orders` "
        "WHERE shop = 'O\\'Brien' AND CAST(d AS DATE) BETWEEN DATE '2024-01-04' AND DATE '2024-01-10' "
        "GROUP BY CAST(d AS DATE)"
    )


@pytest.mark.parametrize(
    ("options", "message"),
    [
        ({"window_days": 0}, "window_days must be a whole number from 1 to 3660"),
        ({"window_days": 3661}, "window_days must be a whole number from 1 to 3660"),
        ({"window_days": 1.5}, "window_days must be a whole number"),
        ({"window_days": 7, "min_rows": 0}, "min_rows must be a whole number of at least 1"),
    ],
)
def test_date_gap_rejects_invalid_options(options: dict, message: str) -> None:
    """A window outside 1 to 3660 days, or min_rows below 1, is rejected by the check too."""
    with pytest.raises(KoalityError, match=message):
        DateGapCheck("", None, "orders", filters=DAY, **options)


def test_a_subclass_names_its_metric() -> None:
    """A subclass's transformation_name, or one passed, names the metric, as before ValueSetCheck."""

    class AllowedCheck(ValueSetCheck):
        transformation_name = "allowed_ratio"

    rolling = RollingValuesInSetCheck("", None, "t", "v", ["a"], transformation_name="x", filters=DAY)

    assert AllowedCheck("", None, "t", "v", ["a"], direction="values_in_set").name == "v_allowed_ratio"
    assert ValueSetCheck("", None, "t", "v", ["a"], direction="values_in_set", transformation_name="x").name == "v_x"
    assert rolling.name == "v_x"
    assert RollingValuesInSetCheck("", None, "t", "v", ["a"], filters=DAY).name == "v_rolling_values_in_set_ratio"
