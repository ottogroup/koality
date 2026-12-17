# Copyright (c) 2026 koality maintainers
"""Checks of a timestamp with a time zone and nanoseconds, DuckDB's `TIMESTAMPTZ_NS`, e.g. of an Arrow timestamp.

Each gives what it does of a TIMESTAMPTZ (https://github.com/ottogroup/koality/issues/828).
"""

import datetime as dt
from typing import Any

import duckdb
import pytest

from koality.checks import FreshnessCheck
from koality.executor import CheckExecutor
from koality.models import Config
from koality.utils import DUCKDB_DIALECT, fetch_rows

pytestmark = pytest.mark.integration

ROWS = [
    ("2024-01-08 10:00:00+00", 1),
    ("2024-01-09 12:00:00+00", 5),
    ("2024-01-09 23:30:00+00", 7),
    ("2024-01-10 04:00:00+00", 2),
    ("2024-01-10 10:00:00+00", 3),
    ("2024-01-10 10:00:00+00", 3),
    ("2024-01-10 23:30:00+00", 9),
    ("2024-01-11 23:30:00+00", 9),
]
CHECKS: list[dict[str, Any]] = [
    {"check_type": "FreshnessCheck", "check_column": "ts", "unit": "hours"},
    # Another column than the date filter's, which bounds the rows too
    {"check_type": "FreshnessCheck", "check_column": "loaded_at", "unit": "hours"},
    {"check_type": "LagCheck", "start_column": "ts", "end_column": "loaded_at", "quantile": 0.5, "unit": "minutes"},
    # From a timestamp without a time zone, which is in UTC
    {"check_type": "LagCheck", "start_column": "utc", "end_column": "ts", "quantile": 0.5, "unit": "minutes"},
    {"check_type": "DateGapCheck", "window_days": 4},
    {"check_type": "RelCountChangeCheck", "check_column": "*", "rolling_days": 2},
    {"check_type": "RelChangeCheck", "check_column": "n", "aggregate": "sum", "rolling_days": 2},
    {"check_type": "DriftCheck", "check_column": "n", "reference_days": 2, "method": "psi"},
    {"check_type": "ValueSetCheck", "direction": "values_in_set", "check_column": "n", "reference_days": 2},
    {"check_type": "CountCheck", "check_column": "*"},
    # Whose diagnostics show timestamps, with their offset
    {"check_type": "DistinctRatioCheck", "check_column": "ts"},
]


def _results(
    type_: str,
    naive: str,
    zone: str,
    accessor: str,
    **config: Any,  # noqa: ANN401
) -> list[tuple[Any, ...]]:
    """Return each check's result, value, message and diagnostics on a table whose timestamps are of `type_`."""
    client = duckdb.connect()
    client.execute(f"SET TimeZone = '{zone}'")
    client.execute("ATTACH ':memory:' AS src")
    table = "src.main.events" if accessor else "events"
    client.execute(
        f"CREATE TABLE {table} (ts {type_}, loaded_at {type_}, utc {naive}, n INTEGER)",
    )
    for timestamp, number in ROWS:
        client.execute(
            f"INSERT INTO {table} SELECT x, x + INTERVAL 5 MINUTE, timezone('UTC', x), ? "  # noqa: S608
            "FROM (SELECT ?::TIMESTAMPTZ AS x)",
            [number, timestamp],
        )
    executor = CheckExecutor(
        Config.model_validate(
            {
                "name": "ns",
                "database_setup": "",
                "database_accessor": accessor,
                "defaults": {
                    "table": "events",
                    "filters": {"day": {"column": "ts", "value": "2024-01-10", "type": "date"}},
                    "diagnostics": {"key_columns": ["ts"]},
                },
                "check_bundles": [
                    # Each fails, so has its diagnostics
                    {"name": "b", "checks": [{**check, "lower_threshold": 1000} for check in CHECKS]},
                ],
                **config,
            },
        ),
        duckdb_client=client,
    )
    executor.run()
    assert not executor.check_errored, executor.result_dicts
    return [
        (
            result["METRIC_NAME"],
            result["RESULT"],
            # A DriftCheck's sum depends on the order of its rows in its last digit
            round(result["VALUE"], 9),
            result.get("DIAGNOSTICS"),
            check.message,
        )
        for check, result in zip(executor.checks, executor.result_dicts, strict=True)
    ]


@pytest.mark.parametrize("config", [{}, {"time_zone": "Europe/Berlin"}], ids=["utc", "time_zone"])
@pytest.mark.parametrize("accessor", ["", "src"], ids=["in_memory", "accessor"])
@pytest.mark.parametrize("zone", ["UTC", "Europe/Berlin"])
def test_each_check_gives_what_it_does_of_a_timestamptz(zone: str, accessor: str, config: dict[str, Any]) -> None:
    """Also with the config's time_zone, and beside a TIMESTAMP_NS."""
    found = _results("TIMESTAMPTZ_NS", "TIMESTAMP_NS", zone, accessor, **config)

    assert found == _results("TIMESTAMPTZ", "TIMESTAMP", zone, accessor, **config)


def test_the_last_nanosecond_is_of_its_day() -> None:
    """Not rounded up to the next, as a TIMESTAMPTZ of it, in a FreshnessCheck's rows nor in the diagnostics."""
    client = duckdb.connect()
    client.execute("SET TimeZone = 'UTC'")
    client.execute("CREATE TABLE events AS SELECT TIMESTAMPTZ_NS '2024-01-10 23:59:59.999999999+00' AS ts")
    check = FreshnessCheck(
        "",
        None,
        "events",
        "ts",
        unit="hours",
        upper_threshold=1,
        filters={"day": {"column": "ts", "value": "2024-01-10", "type": "date"}},
    )

    assert check(client)["VALUE"] == pytest.approx(0, abs=1e-9)
    assert fetch_rows(client.table("events")) == [(dt.datetime(2024, 1, 10, 23, 59, 59, 999999, tzinfo=dt.UTC),)]


def test_a_day_after_the_last_it_holds() -> None:
    """Such as an open end's: DuckDB can't compare it with the day's end, which overflows nanoseconds."""
    client = duckdb.connect()
    client.execute("CREATE TABLE events AS SELECT TIMESTAMPTZ_NS '2024-01-10 10:00:00+00' AS ts")
    condition = DUCKDB_DIALECT.through_day("ts", "9999-12-30")

    assert client.sql(f"SELECT {condition} FROM events").fetchall() == [(True,)]  # noqa: S608


def test_rows_have_its_offset_without_python_s_time_zones() -> None:
    """Which Windows has no database of (https://github.com/ottogroup/koality/issues/724); one in a list as its text."""
    client = duckdb.connect()
    client.execute("SET TimeZone = 'Asia/Kolkata'")

    ((value, values),) = fetch_rows(
        client.sql("SELECT TIMESTAMPTZ_NS '2024-01-10 10:00:00.123456+00' AS x, [x] AS xs"),
    )

    zone = dt.timezone(dt.timedelta(hours=5, minutes=30))
    assert value == dt.datetime(2024, 1, 10, 15, 30, 0, 123456, tzinfo=zone)
    assert value.tzinfo == zone
    assert values == "['2024-01-10 15:30:00.123456+05:30']"
