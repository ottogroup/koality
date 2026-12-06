# Copyright (c) 2026 koality maintainers
"""Unit tests for `koality init`'s date column choice and thresholds."""

import duckdb
import pytest

from koality.backends.bigquery import BigQueryBackend
from koality.exceptions import KoalityError
from koality.init import _date_column, _thresholds

pytestmark = pytest.mark.unit


def test_the_first_plain_date_column_is_chosen() -> None:
    """A date column a filter can't name unquoted is passed over."""
    columns = {"id": "BIGINT", "Order Date": "DATE", "created_at": "TIMESTAMP WITH TIME ZONE"}

    assert _date_column(columns, None) == "created_at"
    assert _date_column({"id": "BIGINT"}, None) is None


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


def test_a_keyword_date_column_is_passed_over_where_the_backend_does_not_quote_it() -> None:
    """BigQuery names columns as written, so `order` would be read as the keyword there."""
    backend = BigQueryBackend(duckdb.connect(), "bq", None)

    assert _date_column({"order": "DATE", "day": "DATE"}, None, backend) == "day"
    with pytest.raises(KoalityError, match="keyword"):
        _date_column({"order": "DATE"}, "order", backend)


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
