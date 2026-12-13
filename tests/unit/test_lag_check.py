# Copyright (c) 2026 koality maintainers
"""LagCheck: its options, name and SQL (https://github.com/ottogroup/koality/issues/456)."""

from typing import Any

import pytest
from pydantic import ValidationError

from koality.checks import LagCheck
from koality.exceptions import KoalityError
from koality.executor import _required_columns, create_checks
from koality.models import Config
from koality.utils import DUCKDB_DIALECT

pytestmark = pytest.mark.unit

DATE_FILTER = {"day": {"column": "d", "value": "2024-01-31", "type": "date"}}


def _check(start: str = "event_time", end: str = "loaded_at", **kwargs: Any) -> LagCheck:  # noqa: ANN401
    options = {"quantile": 0.95, "unit": "minutes", "filters": DATE_FILTER, **kwargs}
    return LagCheck("", None, "events", start, end, **options)


def _config(check: dict[str, Any], *others: dict[str, Any], **defaults: object) -> Config:
    lag = {"check_type": "LagCheck", "table": "events", "start_column": "event_time", "end_column": "loaded_at"}
    return Config.model_validate(
        {
            "name": "lag",
            "database_setup": "",
            "database_accessor": "src",
            "defaults": {"filters": DATE_FILTER, "upper_threshold": 30, **defaults},
            "check_bundles": [{"name": "b", "checks": [{**lag, **check}, *others]}],
        },
    )


@pytest.mark.parametrize(
    ("kwargs", "name"),
    [
        ({}, "event_time_loaded_at_lag_quantile_0_95_minutes"),
        ({"quantile": 0.5, "unit": "hours"}, "event_time_loaded_at_lag_quantile_0_5_hours"),
        ({"quantile": 1, "unit": "days"}, "event_time_loaded_at_lag_quantile_1_days"),
        # Positional, as an exponent isn't valid in an identifier
        ({"quantile": 0.00001}, "event_time_loaded_at_lag_quantile_0_00001_minutes"),
    ],
)
def test_name(kwargs: dict[str, Any], name: str) -> None:
    """Named by both columns, the quantile and the unit, so the p50 and p95 of the same columns stay apart."""
    assert _check(**kwargs).name == name


def test_the_results_show_both_columns() -> None:
    """As a DuplicateCheck's composite key."""
    assert _check().check_column == "event_time, loaded_at"


@pytest.mark.parametrize(("unit", "seconds"), [("minutes", 60), ("hours", 3600), ("days", 86400)])
def test_the_lag_is_in_its_unit(unit: str, seconds: int) -> None:
    """The quantile of the microseconds from start to end, divided by the unit's, unrounded."""
    query = _check(unit=unit).query

    assert f"), 0.95) / {seconds * 1_000_000} AS event_time_loaded_at_lag_quantile_0_95_{unit}" in query
    assert "ROUND" not in query
    # The end minus the start
    assert query.index("epoch_us(CAST(loaded_at AS TIMESTAMP))") < query.index(
        "epoch_us(CAST(event_time AS TIMESTAMP))",
    )


@pytest.mark.parametrize("quantile", [-0.1, 1.1, True, "0.5", None])
def test_a_quantile_from_0_to_1(quantile: object) -> None:
    """As a QuantileCheck's."""
    with pytest.raises(KoalityError, match="quantile must be a number between 0 and 1"):
        _check(quantile=quantile)


def test_a_unit_is_one_of_freshness_check_s() -> None:
    """Minutes, hours or days."""
    with pytest.raises(KoalityError, match="unit must be one of minutes, hours, days, not 'seconds'"):
        _check(unit="seconds")


@pytest.mark.parametrize(("start", "end"), [("*", "loaded_at"), ("event_time", " "), ("event_time", None)])
def test_two_columns_are_needed(start: object, end: object) -> None:
    """Rows ("*") or no column have no timestamps."""
    with pytest.raises(KoalityError, match="LagCheck needs a timestamp or date column as"):
        _check(start, end)  # ty: ignore[invalid-argument-type]


def test_the_config_creates_the_check() -> None:
    """From the config."""
    (check,) = create_checks(_config({"quantile": 0.9, "unit": "hours"}))

    assert isinstance(check, LagCheck)
    assert (check.start_column, check.end_column, check.quantile, check.unit) == (
        "event_time",
        "loaded_at",
        0.9,
        "hours",
    )


@pytest.mark.parametrize("field", ["unit", "quantile"])
def test_unit_and_quantile_are_not_taken_from_the_defaults(field: str) -> None:
    """A FreshnessCheck's unit or a QuantileCheck's quantile in the defaults would change what the thresholds mean."""
    check = {"quantile": 0.5, "unit": "minutes"}
    others = [
        {"check_type": "FreshnessCheck", "table": "events", "check_column": "loaded_at", "unit": "hours"},
        {"check_type": "QuantileCheck", "table": "events", "check_column": "amount", "quantile": 0.5},
    ]
    with pytest.raises(ValidationError, match=rf"LagCheck\.{field}\n  Field required"):
        _config({key: value for key, value in check.items() if key != field}, *others, **{field: check[field]})


def test_the_config_rejects_a_check_column() -> None:
    """It reads start_column and end_column, and the results show them as its column."""
    with pytest.raises(ValidationError, match="LagCheck reads start_column and end_column, not check_column"):
        _config({"check_column": "loaded_at", "quantile": 0.5, "unit": "minutes"})


@pytest.mark.parametrize("field", ["start_column", "end_column"])
def test_the_config_rejects_rows(field: str) -> None:
    """`*` has no timestamp, rejected when the config is validated, as the check rejects it."""
    with pytest.raises(ValidationError, match=rf'{field} must be a timestamp or date column, not "\*"'):
        _config({field: "*", "quantile": 0.5, "unit": "minutes"})


def test_a_default_check_column_does_not_apply() -> None:
    """A check_column in the defaults (for the other checks) isn't merged into a LagCheck."""
    count = {"check_type": "CountCheck", "table": "events"}
    lag, count = create_checks(_config({"quantile": 0.5, "unit": "minutes"}, count, check_column="amount"))

    assert (lag.check_column, count.check_column) == ("event_time, loaded_at", "amount")


@pytest.mark.parametrize("field", ["quantile", "unit", "start_column", "end_column"])
def test_required_fields(field: str) -> None:
    """Each is required: a threshold means nothing without the unit or the quantile."""
    fields = {"start_column": "event_time", "end_column": "loaded_at", "quantile": 0.5, "unit": "minutes"}
    check = {"check_type": "LagCheck", "table": "events", "upper_threshold": 30, **fields}
    del check[field]
    with pytest.raises(ValidationError, match=rf"LagCheck\.{field}\n  Field required"):
        Config.model_validate(
            {
                "name": "lag",
                "database_setup": "",
                "database_accessor": "",
                "check_bundles": [{"name": "b", "checks": [check]}],
            },
        )


def test_both_columns_are_fetched() -> None:
    """With a database_accessor, the executor fetches both columns (and the date filter's), not the shown column."""
    (check,) = create_checks(_config({"quantile": 0.5, "unit": "minutes"}))

    assert _required_columns(check) == {"events": {"event_time", "loaded_at", "d"}}


def test_not_computed_at_the_source() -> None:
    """A quantile isn't computed at the source, as a QuantileCheck's isn't."""
    assert _check().source_aggregate(DUCKDB_DIALECT) is None
