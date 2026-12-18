# Copyright (c) 2026 koality maintainers
"""Unit tests ensuring identifier_placeholder is respected by checks."""

import datetime as dt

import pytest

from koality.checks import (
    AverageCheck,
    CountCheck,
    DuplicateCheck,
    MatchRateCheck,
    MaxCheck,
    MinCheck,
    NullRatioCheck,
    OccurrenceCheck,
    RegexMatchCheck,
    RollingValuesInSetCheck,
)

pytestmark = pytest.mark.unit


def test_average_check_uses_identifier_placeholder() -> None:
    """AverageCheck uses identifier_placeholder for naming-only identifier filters."""
    chk = AverageCheck(
        database_accessor="",
        database_provider=None,
        table="t",
        check_column="col",
        filters={"shop_id": {"type": "identifier"}},
        identifier_format="filter_name",
        identifier_placeholder="PH",
    )
    assert chk.identifier == "PH"
    assert chk.identifier_column == "SHOP_ID"


def test_max_check_uses_identifier_placeholder() -> None:
    """MaxCheck uses identifier_placeholder for naming-only identifier filters."""
    chk = MaxCheck(
        database_accessor="",
        database_provider=None,
        table="t",
        check_column="col",
        filters={"shop_id": {"type": "identifier"}},
        identifier_format="filter_name",
        identifier_placeholder="PH2",
    )
    assert chk.identifier == "PH2"
    assert chk.identifier_column == "SHOP_ID"


def test_min_check_uses_identifier_placeholder() -> None:
    """MinCheck uses identifier_placeholder for naming-only identifier filters."""
    chk = MinCheck(
        database_accessor="",
        database_provider=None,
        table="t",
        check_column="col",
        filters={"shop_id": {"type": "identifier"}},
        identifier_format="filter_name",
        identifier_placeholder="PH3",
    )
    assert chk.identifier == "PH3"
    assert chk.identifier_column == "SHOP_ID"


def test_occurrence_check_uses_identifier_placeholder() -> None:
    """OccurrenceCheck uses identifier_placeholder for naming-only identifier filters."""
    chk = OccurrenceCheck(
        database_accessor="",
        database_provider=None,
        max_or_min="max",
        table="t",
        check_column="col",
        filters={"shop_id": {"type": "identifier"}},
        identifier_format="filter_name",
        identifier_placeholder="PH4",
    )
    assert chk.identifier == "PH4"
    assert chk.identifier_column == "SHOP_ID"


def test_rolling_values_in_set_check_requires_date_and_uses_placeholder() -> None:
    """RollingValuesInSetCheck requires a date filter and uses identifier_placeholder."""
    # Provide a date filter to satisfy constructor requirements
    today = dt.datetime.now(tz=dt.UTC).date().isoformat()
    chk = RollingValuesInSetCheck(
        database_accessor="",
        database_provider=None,
        table="t",
        check_column="col",
        value_set=["a"],
        filters={
            "partition_date": {"column": "DATE", "value": today, "type": "date"},
            "shop_id": {"type": "identifier"},
        },
        identifier_format="filter_name",
        identifier_placeholder="PH5",
    )
    assert chk.identifier == "PH5"
    assert chk.identifier_column == "SHOP_ID"


def test_values_in_set_check_uses_identifier_placeholder() -> None:
    """RollingValuesInSetCheck uses identifier_placeholder for naming-only identifier filters."""
    chk = RollingValuesInSetCheck(
        database_accessor="",
        database_provider=None,
        table="t",
        check_column="col",
        value_set=["a"],
        filters={
            "shop_id": {"type": "identifier"},
            "partition_date": {
                "column": "DATE",
                "value": dt.datetime.now(tz=dt.UTC).date().isoformat(),
                "type": "date",
            },
        },
        identifier_format="filter_name",
        identifier_placeholder="PH6",
    )
    assert chk.identifier == "PH6"
    assert chk.identifier_column == "SHOP_ID"


def test_regex_check_use_identifier_placeholder() -> None:
    """RegexMatchCheck and MatchRateCheck use identifier_placeholder for naming-only identifier filters."""
    regex_chk = RegexMatchCheck(
        database_accessor="",
        database_provider=None,
        table="t",
        check_column="col",
        regex_to_match="^a",
        filters={"shop_id": {"type": "identifier"}},
        identifier_format="filter_name",
        identifier_placeholder="PH7",
    )
    assert regex_chk.identifier == "PH7"
    assert regex_chk.identifier_column == "SHOP_ID"


def test_matchrate_check_uses_identifier_placeholder() -> None:
    """MatchRateCheck uses identifier_placeholder for naming-only identifier filters."""
    # MatchRateCheck
    mr_chk = MatchRateCheck(
        database_accessor="",
        database_provider=None,
        left_table="left",
        right_table="right",
        check_column="col",
        join_columns=["id"],
        filters={"shop_id": {"type": "identifier"}},
        identifier_format="filter_name",
        identifier_placeholder="PH8",
    )
    assert mr_chk.identifier == "PH8"
    assert mr_chk.identifier_column == "SHOP_ID"


# CountCheck, DuplicateCheck, NullRatioCheck,
def test_count_check_uses_identifier_placeholder() -> None:
    """CountCheck uses identifier_placeholder for naming-only identifier filters."""
    chk = CountCheck(
        database_accessor="",
        database_provider=None,
        table="t",
        check_column="col",
        filters={"shop_id": {"type": "identifier"}},
        identifier_format="filter_name",
        identifier_placeholder="PH9",
    )
    assert chk.identifier == "PH9"
    assert chk.identifier_column == "SHOP_ID"


def test_duplicate_check_uses_identifier_placeholder() -> None:
    """DuplicateCheck uses identifier_placeholder for naming-only identifier filters."""
    chk = DuplicateCheck(
        database_accessor="",
        database_provider=None,
        table="t",
        check_column="col",
        filters={"shop_id": {"type": "identifier"}},
        identifier_format="filter_name",
        identifier_placeholder="PH10",
    )
    assert chk.identifier == "PH10"
    assert chk.identifier_column == "SHOP_ID"


def test_null_ratio_check_uses_identifier_placeholder() -> None:
    """NullRatioCheck uses identifier_placeholder for naming-only identifier filters."""
    chk = NullRatioCheck(
        database_accessor="",
        database_provider=None,
        table="t",
        check_column="col",
        filters={"shop_id": {"type": "identifier"}},
        identifier_format="filter_name",
        identifier_placeholder="PH11",
    )
    assert chk.identifier == "PH11"
    assert chk.identifier_column == "SHOP_ID"


@pytest.mark.parametrize(
    ("identifier_format", "identifier", "identifier_column"),
    [
        ("identifier", "shop_id!=NULL", "IDENTIFIER"),
        ("filter_name", "!=NULL", "SHOP"),
        ("column_name", "!=NULL", "SHOP_ID"),
    ],
)
def test_an_is_not_null_identifier_filter_is_named_so(
    identifier_format: str,
    identifier: str,
    identifier_column: str,
) -> None:
    """`value: null` with "!=" selects IS NOT NULL: not named as every row.

    https://github.com/ottogroup/koality/issues/593
    """
    chk = CountCheck(
        database_accessor="",
        database_provider=None,
        table="t",
        check_column="*",
        filters={"shop": {"column": "shop_id", "value": None, "operator": "!=", "type": "identifier"}},
        identifier_format=identifier_format,
    )
    assert chk.identifier == identifier
    assert chk.identifier_column == identifier_column


@pytest.mark.parametrize(
    ("condition", "identifier", "value_only"),
    [
        ({"value": "DE"}, "shop_id=DE", "DE"),
        ({"value": "DE", "operator": "!="}, "shop_id!=DE", "!=DE"),
        ({"value": 3, "operator": ">="}, "shop_id>=3", ">=3"),
        ({"value": 3, "operator": "<"}, "shop_id<3", "<3"),
        ({"value": ["DE", "AT", "DE"], "operator": "IN"}, "shop_id IN (AT, DE)", "IN (AT, DE)"),
        ({"value": ["DE", "AT"], "operator": "NOT IN"}, "shop_id NOT IN (AT, DE)", "NOT IN (AT, DE)"),
        # A single value, written in SQL as a list of one (Python API)
        ({"value": "DE", "operator": "IN"}, "shop_id IN (DE)", "IN (DE)"),
        ({"value": {"DE", "AT"}, "operator": "IN"}, "shop_id IN (AT, DE)", "IN (AT, DE)"),
        ({"value": "D%", "operator": "LIKE"}, "shop_id LIKE D%", "LIKE D%"),
        ({"value": "D%", "operator": "NOT LIKE"}, "shop_id NOT LIKE D%", "NOT LIKE D%"),
        # It selects no rows, whatever the operator
        ({"value": "*", "operator": "!="}, "shop_id=*", "*"),
    ],
)
@pytest.mark.parametrize("identifier_format", ["identifier", "filter_name", "column_name"])
def test_an_identifier_filter_is_named_with_its_operator(
    condition: dict,
    identifier: str,
    value_only: str,
    identifier_format: str,
) -> None:
    """An operator other than "=" selects other rows than "=": its results are named with it.

    https://github.com/ottogroup/koality/issues/608
    """
    chk = CountCheck(
        database_accessor="",
        database_provider=None,
        table="t",
        check_column="*",
        filters={"shop": {"column": "shop_id", "type": "identifier", **condition}},
        identifier_format=identifier_format,
    )
    assert chk.identifier == (identifier if identifier_format == "identifier" else value_only)
    assert (
        chk.identifier_column
        == {"identifier": "IDENTIFIER", "filter_name": "SHOP", "column_name": "SHOP_ID"}[identifier_format]
    )


def _match_rate_check(left: dict, right: dict, identifier_format: str) -> MatchRateCheck:
    return MatchRateCheck(
        database_accessor="",
        database_provider=None,
        left_table="orders",
        right_table="customers",
        check_column="customer_id",
        join_columns=["customer_id"],
        filters={"shop": {"type": "identifier"}},
        filters_left={"shop": left},
        filters_right={"shop": right},
        identifier_format=identifier_format,
    )


@pytest.mark.parametrize(
    ("left", "right", "identifier", "value_only"),
    [
        # The right table's filter selects rows, the left one's only names the results
        ({"column": "shop_l"}, {"column": "shop_r", "value": "DE"}, "shop_r=DE", "DE"),
        ({"column": "shop_l"}, {"column": "shop_r", "operator": "!="}, "shop_r!=NULL", "!=NULL"),
        ({"column": "shop_l", "value": "*"}, {"column": "shop_r", "value": "DE"}, "shop_r=DE", "DE"),
        # And the other way around
        ({"column": "shop_l", "value": "DE"}, {"column": "shop_r"}, "shop_l=DE", "DE"),
        # Neither selects rows: the left one's
        ({"column": "shop_l"}, {"column": "shop_r"}, "shop_l=ALL", "ALL"),
        # Both select the same rows, of another column each: the left one's
        ({"column": "shop_l", "value": "DE"}, {"column": "shop_r", "value": "DE"}, "shop_l=DE", "DE"),
        # Both select other rows: both
        (
            {"column": "shop_l", "value": "DE"},
            {"column": "shop_r", "value": "AT"},
            "shop_l=DE vs shop_r=AT",
            "DE vs AT",
        ),
        (
            {"column": "shop_l", "value": "DE"},
            {"column": "shop_r", "value": "DE", "operator": "!="},
            "shop_l=DE vs shop_r!=DE",
            "DE vs !=DE",
        ),
    ],
)
@pytest.mark.parametrize("identifier_format", ["identifier", "filter_name"])
def test_a_two_table_check_is_named_after_the_filter_selecting_rows(
    left: dict,
    right: dict,
    identifier: str,
    value_only: str,
    identifier_format: str,
) -> None:
    """A table's identifier filter that only names the results doesn't name a check whose other table's selects rows.

    https://github.com/ottogroup/koality/issues/610
    """
    chk = _match_rate_check(left, right, identifier_format)
    assert chk.identifier == (identifier if identifier_format == "identifier" else value_only)
    assert chk.identifier_column == ("IDENTIFIER" if identifier_format == "identifier" else "SHOP")


def test_an_identifier_filter_without_a_column_is_named_without_its_operator() -> None:
    """Without a column it selects no rows (every row is checked): named as `=`, not as excluding rows.

    https://github.com/ottogroup/koality/issues/608
    """
    chk = CountCheck(
        database_accessor="",
        database_provider=None,
        table="t",
        check_column="*",
        filters={"shop": {"value": "DE", "operator": "!=", "type": "identifier"}},
    )
    assert chk.identifier == "DE"
    assert "WHERE" not in chk.query


def test_a_two_table_check_names_the_same_list_in_another_order_once() -> None:
    """Both tables' filters select the same values, listed in another order: named once.

    https://github.com/ottogroup/koality/issues/610
    """
    chk = _match_rate_check(
        {"column": "shop", "value": ["DE", "AT"], "operator": "IN"},
        {"column": "shop", "value": ["AT", "DE"], "operator": "IN"},
        "identifier",
    )
    assert chk.identifier == "shop IN (AT, DE)"
