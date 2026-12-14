# Copyright (c) 2026 koality maintainers
"""Unit tests for `koality init`'s date column choice and thresholds."""

import pytest

from koality.exceptions import KoalityError
from koality.init import _check_column, _date_columns, _percent, _thresholds

pytestmark = pytest.mark.unit


def _date_column(columns: dict[str, str], date_column: str | None) -> str | None:
    return next(iter(_date_columns(columns, date_column)), None)


def test_the_first_date_column_is_chosen() -> None:
    """Also one whose name needs quoting (https://github.com/ottogroup/koality/issues/565)."""
    columns = {"id": "BIGINT", "Order Date": "DATE", "created_at": "TIMESTAMP WITH TIME ZONE"}

    assert _date_columns(columns, None) == ["Order Date", "created_at"]
    assert _date_column({"id": "BIGINT"}, None) is None


def test_a_date_column_is_found_by_the_sources_name_of_its_type() -> None:
    """A backend's `column_types` may name the types as the source does (e.g. BigQuery's DATETIME), in any case."""
    assert _date_column({"id": "INT64", "created": "DATETIME"}, None) == "created"
    assert _date_column({"id": "integer", "created": "timestamp without time zone"}, None) == "created"
    assert _date_column({"id": "Int64", "day": "date"}, None) == "day"


def test_a_given_date_column_is_matched_case_insensitively() -> None:
    """--date_column names the column as DuckDB would match it, and a missing one is an error."""
    assert _date_column({"Order_Date": "DATE"}, "order_date") == "Order_Date"
    # Also quoted, as init names it in the configuration (https://github.com/ottogroup/koality/issues/565)
    assert _date_column({"Order Date": "DATE", 'say "hi"': "DATE"}, '"order date"') == "Order Date"
    assert _date_column({"Order Date": "DATE"}, "`order date`") == "Order Date"
    assert _date_column({"Order Date": "DATE", 'say "hi"': "DATE"}, '"say ""hi"""') == 'say "hi"'
    with pytest.raises(KoalityError, match=r"""Column '"info"."created"' not found"""):
        _date_column({"created": "DATE"}, '"info"."created"')
    with pytest.raises(KoalityError, match="not found"):
        _date_column({"id": "BIGINT"}, "order_date")


@pytest.mark.parametrize(
    ("name", "check_column"),
    [
        ("order_id", "order_id"),
        ("Order_ID2", "Order_ID2"),
        ("order", "order"),
        ("my col", '"my col"'),
        ("order-id", '"order-id"'),
        ("a.b", '"a.b"'),
        ('say "hi"', '"say ""hi"""'),
        ("1st", '"1st"'),
    ],
)
def test_a_column_whose_name_needs_quoting_is_named_quoted(name: str, check_column: str) -> None:
    """Rather than being left out (https://github.com/ottogroup/koality/issues/565).

    A name like a keyword stays as it is: it's quoted where needed (https://github.com/ottogroup/koality/issues/306).
    """
    assert _check_column(name) == check_column
    assert _date_column({name.upper(): "DATE"}, name) == name.upper()


@pytest.mark.parametrize(
    ("check_type", "value", "expected"),
    [
        ("NullRatioCheck", 0.0, {"upper_threshold": 0.0}),
        ("NullRatioCheck", 0.9, {"upper_threshold": 0.95}),
        ("ValueSetCheck", 1.0, {"lower_threshold": 1.0}),
        ("ValueSetCheck", 0.5, {"lower_threshold": 0.45}),
        ("DuplicateCheck", 0.0, {"upper_threshold": 0.0}),
        ("CountCheck", 1.0, {"lower_threshold": 1}),
        ("CountCheck", 21.0, {"lower_threshold": 10}),
        ("RelCountChangeCheck", 0.0, {"lower_threshold": -0.5, "upper_threshold": 0.5}),
        ("RelCountChangeCheck", -0.45, {"lower_threshold": -0.55, "upper_threshold": 0.5}),
        ("RelCountChangeCheck", 0.5, {"lower_threshold": -0.5, "upper_threshold": 0.6}),
        # Still able to fail (https://github.com/ottogroup/koality/issues/657)
        ("NullRatioCheck", 0.96, {"upper_threshold": 0.99}),
        ("RelCountChangeCheck", -0.6, {"lower_threshold": -0.7, "upper_threshold": 0.5}),
        ("RelCountChangeCheck", 2.0, {"lower_threshold": -0.5, "upper_threshold": 2.1}),
        # Not floored for a float's error: 0.06 - 0.05 is 0.00999...
        ("ValueSetCheck", 0.06, {"lower_threshold": 0.01}),
        # A lower threshold of at least -99%, which still fails; none below that
        ("RelCountChangeCheck", -0.899, {"lower_threshold": -0.99, "upper_threshold": 0.5}),
        ("RelCountChangeCheck", -0.98, {"lower_threshold": -0.99, "upper_threshold": 0.5}),
        ("RelCountChangeCheck", -0.995, {"upper_threshold": 0.5}),
    ],
)
def test_thresholds_include_the_profiled_value(check_type: str, value: float, expected: dict[str, float]) -> None:
    """Each threshold lets the check pass on the value it was set from."""
    thresholds = _thresholds(check_type, value)

    assert thresholds == expected
    assert thresholds.get("lower_threshold", value) <= value <= thresholds.get("upper_threshold", value)


@pytest.mark.parametrize(
    ("check_type", "value"),
    [
        ("NullRatioCheck", 1.0),
        ("NullRatioCheck", 0.995),
        # Not rounded below the value it must pass on
        ("NullRatioCheck", 0.990000000004),
        ("ValueSetCheck", 0.05),
        ("ValueSetCheck", 0.0),
    ],
)
def test_no_thresholds_that_couldnt_fail(check_type: str, value: float) -> None:
    """A NULL ratio of at most 100%, a share of at least 0%: no check proposed.

    https://github.com/ottogroup/koality/issues/657.
    """
    assert _thresholds(check_type, value) is None


def test_a_list_of_timestamps_isnt_a_date_column() -> None:
    """Its MAX can't be cast to DATE (https://github.com/ottogroup/koality/issues/440)."""
    assert _date_columns({"stamps": "TIMESTAMP[]", "day": "DATE", "at": "TIMESTAMP"}, None) == ["day", "at"]


@pytest.mark.parametrize(
    ("value", "text"),
    [(0.0, "0%"), (1.0, "100%"), (0.5, "50%"), (0.9967, "nearly 100%"), (0.004, "nearly 0%")],
)
def test_a_share_isnt_called_all_or_none_if_it_isnt(value: float, text: str) -> None:
    """In the notes of the checks not proposed (https://github.com/ottogroup/koality/issues/657)."""
    assert _percent(value) == text
