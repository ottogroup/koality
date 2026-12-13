# Copyright (c) 2026 koality maintainers
"""Two checks can't measure different values as the same metric; `metric_name` tells them apart.

https://github.com/ottogroup/koality/issues/240
"""

from typing import Any

import pytest
from pydantic import ValidationError

from koality.checks import RangeRatioCheck
from koality.exceptions import KoalityError
from koality.executor import create_checks
from koality.models import Config

pytestmark = pytest.mark.unit

DAY = {"day": {"column": "d", "value": "2024-01-10", "type": "date"}}
SMALL = {"check_type": "RangeRatioCheck", "check_column": "price", "min_value": 0, "max_value": 100}
LARGE = {**SMALL, "max_value": 10000}


def _config(*checks: dict[str, Any], defaults: dict[str, Any] | None = None) -> Config:
    return Config.model_validate(
        {
            "name": "metric-names",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {"table": "orders", "filters": DAY, "lower_threshold": 0, **(defaults or {})},
            "check_bundles": [{"name": "b", "checks": list(checks)}],
        },
    )


def test_checks_measuring_different_values_as_one_metric_are_rejected() -> None:
    """Two ranges of a column were both `price_range_ratio`, so result_table couldn't tell them apart."""
    with pytest.raises(
        KoalityError,
        match=r"check 1 \(RangeRatioCheck\) measures another value .* give one a metric_name",
    ):
        create_checks(_config(SMALL, LARGE))


def test_checks_named_by_name_are_told_to_take_another_name() -> None:
    """A ConditionCheck's metric name is its `name`; it rejects a metric_name, so the error doesn't suggest one."""
    check = {"check_type": "ConditionCheck", "name": "in_order", "condition": "a <= b"}
    with pytest.raises(KoalityError, match=r"\(ConditionCheck\) measures another value .* give one another name"):
        create_checks(_config(check, {**check, "condition": "a < b"}))


@pytest.mark.parametrize("check_type", ["ConditionCheck", "CustomSqlCheck"])
def test_checks_differing_only_in_columns_may_share_a_metric(check_type: str) -> None:
    """`columns` only says what's fetched and shown, not the value (https://github.com/ottogroup/koality/issues/363)."""
    query = {"condition": "a <= b"} if check_type == "ConditionCheck" else {"sql": "SELECT MAX(a) FROM {table}"}
    check = {"check_type": check_type, "name": "m", **query}

    first, second = create_checks(_config(check, {**check, "columns": ["a", "b"]}))

    assert first.name == second.name == "m"


def test_a_metric_name_tells_them_apart() -> None:
    """The check's metric is its metric_name instead of the generated one."""
    small, large = create_checks(_config(SMALL, {**LARGE, "metric_name": "price_up_to_10000_ratio"}))

    assert (small.name, large.name) == ("price_range_ratio", "price_up_to_10000_ratio")


def test_checks_measuring_the_same_value_may_share_a_metric() -> None:
    """E.g. once monitor_only and once failing the run: the same value, so their rows don't contradict each other."""
    soft, hard = create_checks(_config({**SMALL, "monitor_only": True}, {**SMALL, "lower_threshold": 0.9}))

    assert soft.name == hard.name == "price_range_ratio"


def test_checks_of_other_identifiers_may_share_a_metric() -> None:
    """Their results have different identifiers, so they're told apart."""
    shop = {"shop": {"column": "shop", "value": "S1", "type": "identifier"}}
    other = {"shop": {"column": "shop", "value": "S2", "type": "identifier"}}

    assert len(create_checks(_config({**SMALL, "filters": shop}, {**LARGE, "filters": other}))) == 2


def test_a_metric_name_must_be_a_name_and_isnt_taken_from_the_defaults() -> None:
    """A metric name is a SQL name; one in the defaults would name every check alike, so it's an unknown default."""
    with pytest.raises(ValidationError, match="metric_name"):
        _config({**SMALL, "metric_name": "price ratio"})
    with pytest.raises(ValidationError, match="metric_name"):
        _config(SMALL, defaults={"metric_name": "price_ratio"})
    with pytest.raises(KoalityError, match="metric_name must be a name"):
        RangeRatioCheck("", None, "orders", "price", min_value=0, filters=DAY, metric_name="1st")


def test_the_same_query_of_another_day_may_share_a_metric() -> None:
    """Their results have different dates, so they're told apart."""
    yesterday = {"day": {"column": "d", "value": "2024-01-09", "type": "date"}}

    assert len(create_checks(_config(SMALL, {**SMALL, "filters": yesterday}))) == 2


def test_a_metric_name_cant_be_that_of_missing_data_nor_set_on_a_custom_sql_check() -> None:
    """data_exists and table_exists mark missing data; a CustomSqlCheck's metric name is its name."""
    with pytest.raises(ValidationError, match="metric name of missing data"):
        _config({**SMALL, "metric_name": "data_exists"})
    with pytest.raises(ValidationError, match="set name instead of metric_name"):
        _config({"check_type": "CustomSqlCheck", "name": "a", "sql": "SELECT 1 FROM {table}", "metric_name": "b"})
    with pytest.raises(KoalityError, match="metric name of missing data"):
        RangeRatioCheck("", None, "orders", "price", min_value=0, filters=DAY, metric_name="table_exists")


def test_checks_with_the_same_filters_in_another_order_measure_the_same_value() -> None:
    """What a check measures is compared as its settings, so the order its filters are written in doesn't matter."""
    shop = {"column": "shop", "value": "S1"}
    price = {"column": "price", "value": 3}
    first = {**SMALL, "filters": {"shop": shop, "price": price}}
    second = {**SMALL, "filters": {"price": price, "shop": shop}, "monitor_only": True}

    assert len(create_checks(_config(first, second))) == 2


def _match_rate(left_day: str, right_day: str | None = None) -> dict[str, Any]:
    check: dict[str, Any] = {
        "check_type": "MatchRateCheck",
        "left_table": "orders",
        "right_table": "customers",
        "check_column": "customer_id",
        "join_columns": ["customer_id"],
        "filters": {},
        "filters_left": {"day": {"column": "d", "value": left_day, "type": "date"}},
    }
    if right_day:
        check["filters_right"] = {"day": {"column": "d", "value": right_day, "type": "date"}}
    return check


def _match_rate_config(*checks: dict[str, Any]) -> Config:
    return Config.model_validate(
        {
            "name": "match-rates",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {"lower_threshold": 0},
            "check_bundles": [{"name": "b", "checks": list(checks)}],
        },
    )


def test_checks_of_another_day_may_share_a_metric() -> None:
    """Their results have their own DATE, also a MatchRateCheck's from filters_left; the same day's may not differ."""
    assert len(create_checks(_match_rate_config(_match_rate("2024-01-09"), _match_rate("2024-01-10")))) == 2
    with pytest.raises(KoalityError, match="measures another value"):
        create_checks(
            _match_rate_config(_match_rate("2024-01-10", "2024-01-01"), _match_rate("2024-01-10", "2024-01-05")),
        )


@pytest.mark.parametrize(
    ("left", "message"),
    [
        pytest.param({"day": {"column": "d", "type": "date"}}, "is missing a value", id="date without a value"),
        pytest.param(
            {"day": {"value": "2024-01-10", "type": "date"}},
            "'day' of filters_left has value .* but no column specified",
            id="without a column",
        ),
        pytest.param(
            {**DAY, "shop": {"value": "S1", "type": "identifier"}},
            "'shop' of filters_left has value 'S1' but no column",
            id="an identifier with a value but without a column",
        ),
        pytest.param(
            {"day": {"column": "d", "value": "2024-01-10", "type": "date"}},
            r"type='date' is allowed for a table, found with filters_left: \['shared_day', 'day'\]",
            id="a second date filter",
        ),
    ],
)
def test_a_match_rate_checks_table_filters_are_validated(left: dict[str, Any], message: str) -> None:
    """As the shared filters are: a value and a column, one date filter per table.

    A date filter without a value filtered the left table to `d IS NULL` (https://github.com/ottogroup/koality/issues/348).
    """
    check = {**_match_rate("2024-01-10"), "filters_left": left}
    if "found with filters_left" in message:
        check["filters"] = {"shared_day": {"column": "d", "value": "2024-01-10", "type": "date"}}

    with pytest.raises(ValidationError, match=message):
        _match_rate_config(check)


def test_a_match_rate_checks_table_filter_may_replace_a_shared_one_of_its_name() -> None:
    """The table's own day replaces the shared one of the same name: still one date filter for the table."""
    check = {
        **_match_rate("2024-01-10"),
        "filters": {"day": {"column": "d", "value": "2024-01-09", "type": "date"}},
    }

    (match_rate,) = create_checks(_match_rate_config(check))

    assert match_rate.filters_left["day"]["value"] == match_rate.date_filter["value"] == "2024-01-10"


def test_a_match_rate_checks_table_filter_merges_into_the_shared_one() -> None:
    """Only its value given, it keeps the shared filter's column and type, as the defaults merge into a check.

    It was dropped without a word, the table filtered by the shared day (https://github.com/ottogroup/koality/issues/350).
    """
    check = {
        **_match_rate("2024-01-10"),
        "filters": {"day": {"column": "d", "value": "2024-01-09", "type": "date"}},
        "filters_left": {"day": {"value": "2024-01-10"}},
    }

    (created,) = create_checks(_match_rate_config(check))

    assert created.filters_left["day"] == {"column": "d", "value": "2024-01-10", "type": "date", "operator": "="}
    assert created.filters_right["day"]["value"] == "2024-01-09"
    assert created.date_filter["value"] == "2024-01-10"


def test_a_match_rate_checks_table_filter_without_a_value_keeps_none() -> None:
    """Its `value: null` (with `!=`: any day) isn't the shared filter's value once the check is created.

    https://github.com/ottogroup/koality/issues/350
    """
    check = {
        **_match_rate("2024-01-10"),
        "filters": {"day": {"column": "d", "value": "2024-01-09", "type": "date"}},
        "filters_left": {"day": {"value": None, "operator": "!="}},
    }

    (created,) = create_checks(_match_rate_config(check))

    assert created.filters_left["day"]["value"] is None
    assert created.date_filter["value"] == "2024-01-09"


@pytest.mark.parametrize(
    "right",
    [{"column": "shop_r"}, {"operator": "="}, None],
    ids=["each table's column", "the right one only names", "the right one's missing"],
)
def test_a_match_rate_checks_is_not_null_identifier_filter_takes_each_tables_column(right: dict | None) -> None:
    """A shared `value: null`, "!=" identifier filter needs no column when each table's filter of its name gives one.

    Or doesn't select IS NOT NULL, e.g. only names the results (https://github.com/ottogroup/koality/issues/593).
    """
    check = _match_rate("2024-01-10")
    check["filters"] = {"shop": {"value": None, "operator": "!=", "type": "identifier"}}
    check["filters_left"] = {**check["filters_left"], "shop": {"column": "shop_l"}}
    if right:
        check["filters_right"] = {"shop": right}
    config = {
        "name": "match-rates",
        "database_setup": "",
        "database_accessor": "",
        "defaults": {"lower_threshold": 0, "identifier_format": "filter_name"},
        "check_bundles": [{"name": "b", "checks": [check]}],
    }
    if right is None:
        with pytest.raises(
            ValidationError,
            match=r"'shop' has value null and operator '!=' \(IS NOT NULL\).* each table's filter of its name",
        ):
            Config.model_validate(config)
        return

    (match_rate,) = create_checks(Config.model_validate(config))

    assert match_rate.identifier == "!=NULL"
    assert "shop_l IS NOT NULL" in match_rate.query
    assert ("shop_r IS NOT NULL" in match_rate.query) == ("column" in right)
