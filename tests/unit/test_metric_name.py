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
            "defaults": {"table": "orders", "filters": DAY, **(defaults or {})},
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
            "defaults": {},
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
