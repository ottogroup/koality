# Copyright (c) 2026 koality maintainers
"""RelChangeCheck: its options, name and SQL (https://github.com/ottogroup/koality/issues/451)."""

from typing import Any

import pytest
from pydantic import ValidationError

from koality.checks import RelChangeCheck
from koality.exceptions import KoalityError
from koality.executor import _date_window_days, create_checks
from koality.models import Config
from koality.utils import DUCKDB_DIALECT

pytestmark = pytest.mark.unit

DATE_FILTER = {"day": {"column": "d", "value": "2024-01-31", "type": "date"}}


def _check(check_column: str = "revenue", rolling_days: int = 28, **kwargs: Any) -> RelChangeCheck:  # noqa: ANN401
    return RelChangeCheck("", None, "orders", check_column, rolling_days, **{"filters": DATE_FILTER, **kwargs})


def _config(check: dict[str, Any], **defaults: object) -> Config:
    return Config.model_validate(
        {
            "name": "rel_change",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {"filters": DATE_FILTER, "upper_threshold": 0.3, **defaults},
            "check_bundles": [{"name": "b", "checks": [{"check_type": "RelChangeCheck", "table": "orders", **check}]}],
        },
    )


@pytest.mark.parametrize(
    ("check_column", "aggregate", "name"),
    [
        ("revenue", "sum", "revenue_sum_rel_change"),
        ("customer_id", "distinct_count", "customer_id_distinct_count_rel_change"),
        ("info.amount", "avg", "amount_avg_rel_change"),
        ("*", "count", "row_count_rel_change"),
    ],
)
def test_name(check_column: str, aggregate: str, name: str) -> None:
    """Named by the column and the aggregate; rows as `row_count_rel_change`."""
    assert _check(check_column, aggregate=aggregate).name == name


@pytest.mark.parametrize(
    ("aggregate", "sql"),
    [
        ("count", "COUNT(revenue)"),
        ("distinct_count", "COUNT(DISTINCT revenue)"),
        ("sum", "SUM(revenue)"),
        ("avg", "AVG(revenue)"),
        ("min", "MIN(revenue)"),
        ("max", "MAX(revenue)"),
    ],
)
def test_aggregate_per_day(aggregate: str, sql: str) -> None:
    """Each day's aggregate, as a DOUBLE."""
    assert f"CAST({sql} AS DOUBLE) AS koality_value" in _check(aggregate=aggregate).query


def test_rows_are_counted() -> None:
    """`*` counts rows."""
    assert "CAST(COUNT(*) AS DOUBLE)" in _check("*", aggregate="count").query


@pytest.mark.parametrize("aggregate", ["sum", "distinct_count", "max"])
def test_rows_are_only_counted(aggregate: str) -> None:
    """`*` with another aggregate would be invalid SQL, rejected by the check and the config."""
    with pytest.raises(KoalityError, match=r'"\*" \(rows\) can only be counted'):
        _check("*", aggregate=aggregate)
    with pytest.raises(ValidationError, match=r'"\*" \(rows\) can only be counted'):
        _config({"check_column": "*", "rolling_days": 7, "aggregate": aggregate})


def test_an_unknown_aggregate_is_rejected() -> None:
    """Only the listed aggregates; the SQL isn't the user's."""
    with pytest.raises(KoalityError, match="aggregate must be one of count, distinct_count, sum, avg, min, max"):
        _check(aggregate="median")  # ty: ignore[invalid-argument-type]


def test_every_day_by_default() -> None:
    """Without a period, every day before the checked one counts."""
    query = _check(aggregate="sum").query

    assert "date_diff" not in query
    assert "koality_day < DATE '2024-01-31'" in query


def test_a_period_keeps_every_nth_day() -> None:
    """With a period of 7, the days a multiple of 7 days before the checked day: the same weekday."""
    assert "date_diff('day', koality_day, DATE '2024-01-31') % 7 = 0" in _check(aggregate="sum", period=7).query


@pytest.mark.parametrize("period", [0, 29, 1.5, True])
def test_a_period_from_1_to_rolling_days(period: object) -> None:
    """A period longer than rolling_days compares with no day."""
    with pytest.raises(KoalityError, match="period must be a whole number from 1 to 28"):
        _check(aggregate="sum", period=period)  # ty: ignore[invalid-argument-type]


def test_the_config_rejects_a_period_longer_than_rolling_days() -> None:
    """As the check does, when the config is validated."""
    with pytest.raises(ValidationError, match=r"period \(8\) is longer than rolling_days \(7\)"):
        _config({"check_column": "revenue", "rolling_days": 7, "aggregate": "sum", "period": 8})


def test_the_config_creates_the_check() -> None:
    """From the config, with the period and rolling_days (which may come from the defaults)."""
    config = _config({"check_column": "revenue", "aggregate": "sum", "period": 7}, rolling_days=28)

    (check,) = create_checks(config)

    assert isinstance(check, RelChangeCheck)
    assert (check.aggregate, check.rolling_days, check.period) == ("sum", 28, 7)
    # The executor fetches the window's days
    assert _date_window_days(check) == 28


def test_aggregate_is_not_taken_from_the_defaults() -> None:
    """A default aggregate (e.g. a StringLengthCheck's `max`) would silently change what the check compares."""
    with pytest.raises(ValidationError, match=r"RelChangeCheck\.aggregate\n  Field required"):
        _config({"check_column": "revenue", "rolling_days": 7}, aggregate="max")


def test_the_date_filter_selects_the_window_not_the_rows() -> None:
    """The date filter isn't in the WHERE of the rows; the window's days replace it."""
    check = _check(aggregate="sum", filters={**DATE_FILTER, "shop": {"column": "shop", "value": "A"}})

    assert check.filters == {"shop": {"column": "shop", "value": "A", "operator": "=", "type": "other"}}
    assert "CAST(d AS DATE) BETWEEN (DATE '2024-01-31' - INTERVAL 28 DAY)" in check.query
    assert "shop = 'A'" in check.query


def test_not_computed_at_the_source() -> None:
    """Its value comes from an aggregate per day, not one of the rows."""
    assert _check(aggregate="sum").source_aggregate(DUCKDB_DIALECT) is None
