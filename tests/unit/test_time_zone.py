# Copyright (c) 2026 koality maintainers
"""The config's `time_zone` (https://github.com/ottogroup/koality/issues/687)."""

import datetime as dt

import pytest

from koality.backends import BigQueryBackend
from koality.backends.redshift import RedshiftBackend
from koality.backends.snowflake import SnowflakeBackend
from koality.checks import _epoch_us_utc
from koality.exceptions import KoalityError
from koality.executor import CheckExecutor, create_checks, day_configs
from koality.models import Config
from koality.utils import DUCKDB_DIALECT, day_start, fixed_time_zone, parse_date, run_day, today

pytestmark = pytest.mark.unit

# 25 hours apart: their days always differ, by one day, or by two between 10:00 and 11:00 UTC
EAST, WEST = "Pacific/Kiritimati", "Pacific/Pago_Pago"


def _config(time_zone: str | None) -> Config:
    return Config.model_validate(
        {
            "name": "zones",
            "time_zone": time_zone,
            "defaults": {
                "table": "t",
                "monitor_only": True,
                "filters": {"day": {"column": "d", "value": "yesterday", "type": "date"}},
            },
            "check_bundles": [{"name": "b", "checks": [{"check_type": "CountCheck", "check_column": "*"}]}],
        },
    )


def test_today_and_relative_dates_are_of_the_time_zone() -> None:
    """Not UTC's."""
    assert today(EAST) - today(WEST) in {dt.timedelta(days=1), dt.timedelta(days=2)}
    with fixed_time_zone(EAST):
        assert run_day() == today(EAST)
        assert parse_date("yesterday") == (today(EAST) - dt.timedelta(days=1)).isoformat()
    assert run_day() == today()


@pytest.mark.parametrize("time_zone", [EAST, WEST])
def test_checks_are_created_on_the_time_zone_s_day(time_zone: str) -> None:
    """Their run day and relative date filters, also moved by --from/--to."""
    (check,) = create_checks(_config(time_zone))
    assert check.run_day == today(time_zone)
    assert check.time_zone == time_zone
    assert (check.date_filter or {}).get("value") == (today(time_zone) - dt.timedelta(days=1)).isoformat()
    ((_, moved_day),) = day_configs(_config(time_zone), [today(time_zone) - dt.timedelta(days=1)])
    assert moved_day == today(time_zone)


def test_without_a_time_zone_the_days_are_utc() -> None:
    """As before."""
    (check,) = create_checks(_config(None))
    assert (check.run_day, check.time_zone) == (today(), None)


def test_an_unknown_time_zone_is_a_configuration_error() -> None:
    """Named with what it takes."""
    with pytest.raises(ValueError, match="time_zone 'Mars/Olympus' isn't a time zone: give an IANA name"):
        _config("Mars/Olympus")


def test_day_start() -> None:
    """Midnight in the time zone, in UTC; across a change to daylight saving time too."""
    assert day_start(dt.date(2024, 1, 5)) == dt.datetime(2024, 1, 5)  # noqa: DTZ001
    assert day_start(dt.date(2024, 3, 10), "America/Los_Angeles") == dt.datetime(2024, 3, 10, 8)  # noqa: DTZ001
    assert day_start(dt.date(2024, 3, 11), "America/Los_Angeles") == dt.datetime(2024, 3, 11, 7)  # noqa: DTZ001


def test_the_sql_of_a_time_zone() -> None:
    """A day's end and timestamps without a time zone; without one, the SQL is as before."""
    assert "TIMESTAMPTZ '2024-01-06 00:00:00+00'" in DUCKDB_DIALECT.through_day("x", "2024-01-05")
    assert "TIMESTAMPTZ '2024-01-05 13:00:00+00'" in DUCKDB_DIALECT.through_day("x", "2024-01-05", "Australia/Sydney")
    assert "ELSE epoch_us(CAST(x AS TIMESTAMP))" in _epoch_us_utc("x")
    assert "ELSE epoch_us(timezone('Europe/Berlin', CAST(x AS TIMESTAMP)))" in _epoch_us_utc("x", "Europe/Berlin")


@pytest.mark.parametrize("backend_type", [BigQueryBackend, SnowflakeBackend, RedshiftBackend])
def test_a_source_computing_days_itself_refuses_a_time_zone(backend_type: type) -> None:
    """Rather than reading other days there than in DuckDB."""
    executor = CheckExecutor.__new__(CheckExecutor)
    executor.config = _config("Europe/Berlin")
    with pytest.raises(KoalityError, match=f"time_zone isn't supported with {backend_type.__name__} \\(bq\\)"):
        executor._check_time_zone(backend_type.__new__(backend_type), "bq")  # noqa: SLF001
    # Their own days' zone, as without one
    for time_zone in (None, "UTC", "Etc/UTC"):
        executor.config = _config(time_zone)
        executor._check_time_zone(backend_type.__new__(backend_type), "bq")  # noqa: SLF001


def test_a_result_accessor_s_backend_may_not_apply_it(monkeypatch: pytest.MonkeyPatch) -> None:
    """It only writes results; a source read there must (e.g. a two-table check's side), as an assigned backend."""
    config = _config("Europe/Berlin")
    config.defaults.result_accessor = "bq"
    executor = CheckExecutor(config, send_alerts=False)
    bigquery = BigQueryBackend.__new__(BigQueryBackend)
    bigquery.duckdb_client = executor.duckdb_client
    monkeypatch.setattr("koality.executor.backend_for", lambda *_args, **_kwargs: bigquery)
    monkeypatch.setattr("koality.executor.identify_database_provider", lambda *_args: None)
    try:
        assert executor.result_backend is bigquery
        with pytest.raises(KoalityError, match="time_zone isn't supported with BigQueryBackend \\(bq\\)"):
            executor.backend_of("bq")
        with pytest.raises(KoalityError, match="time_zone isn't supported with BigQueryBackend"):
            executor.backend = bigquery
    finally:
        executor.duckdb_client.close()
