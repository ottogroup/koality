# Copyright (c) 2026 koality maintainers
"""Unit tests for `koality init`'s date column choice and thresholds."""

import pytest

from koality.exceptions import KoalityError
from koality.init import _date_columns, _thresholds

pytestmark = pytest.mark.unit


def _date_column(columns: dict[str, str], date_column: str | None) -> str | None:
    return next(iter(_date_columns(columns, date_column)), None)


def test_the_first_plain_date_column_is_chosen() -> None:
    """A date column a filter can't name unquoted is passed over."""
    columns = {"id": "BIGINT", "Order Date": "DATE", "created_at": "TIMESTAMP WITH TIME ZONE"}

    assert _date_column(columns, None) == "created_at"
    assert _date_column({"id": "BIGINT"}, None) is None


def test_a_date_column_is_found_by_the_sources_name_of_its_type() -> None:
    """A backend's `column_types` may name the types as the source does (e.g. BigQuery's DATETIME), in any case."""
    assert _date_column({"id": "INT64", "created": "DATETIME"}, None) == "created"
    assert _date_column({"id": "integer", "created": "timestamp without time zone"}, None) == "created"
    assert _date_column({"id": "Int64", "day": "date"}, None) == "day"


def test_a_given_date_column_is_matched_case_insensitively() -> None:
    """--date_column names the column as DuckDB would match it, and a missing one is an error."""
    assert _date_column({"Order_Date": "DATE"}, "order_date") == "Order_Date"
    with pytest.raises(KoalityError, match="not found"):
        _date_column({"id": "BIGINT"}, "order_date")


def test_a_date_column_must_be_nameable_as_it_is() -> None:
    """A name that needs quoting (e.g. with a space) can't be a filter's column; one named like a keyword can.

    A keyword is quoted where needed (https://github.com/ottogroup/koality/issues/306).
    """
    assert _date_column({"order": "DATE", "day": "DATE"}, None) == "order"
    with pytest.raises(KoalityError, match="as they are"):
        _date_column({"Order Date": "DATE"}, "order date")


@pytest.mark.parametrize(
    ("check_type", "value", "expected"),
    [
        ("NullRatioCheck", 0.0, {"upper_threshold": 0.0}),
        ("NullRatioCheck", 0.97, {"upper_threshold": 1.0}),
        ("ValuesInSetCheck", 1.0, {"lower_threshold": 1.0}),
        ("ValuesInSetCheck", 0.02, {"lower_threshold": 0.0}),
        ("DuplicateCheck", 0.0, {"upper_threshold": 0.0}),
        ("CountCheck", 1.0, {"lower_threshold": 1}),
        ("CountCheck", 21.0, {"lower_threshold": 10}),
        ("RelCountChangeCheck", 0.0, {"lower_threshold": -0.5, "upper_threshold": 0.5}),
        ("RelCountChangeCheck", -0.9, {"lower_threshold": -1.0, "upper_threshold": 0.5}),
    ],
)
def test_thresholds_include_the_profiled_value(check_type: str, value: float, expected: dict[str, float]) -> None:
    """Each threshold lets the check pass on the value it was set from."""
    thresholds = _thresholds(check_type, value)

    assert thresholds == expected
    assert thresholds.get("lower_threshold", value) <= value <= thresholds.get("upper_threshold", value)


def test_a_list_of_timestamps_isnt_a_date_column() -> None:
    """Its MAX can't be cast to DATE (https://github.com/ottogroup/koality/issues/440)."""
    assert _date_columns({"stamps": "TIMESTAMP[]", "day": "DATE", "at": "TIMESTAMP"}, None) == ["day", "at"]
