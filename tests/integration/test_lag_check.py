# Copyright (c) 2026 koality maintainers
"""LagCheck's values on DuckDB data, in any session time zone (https://github.com/ottogroup/koality/issues/456)."""

from pathlib import Path
from typing import Any

import duckdb
import pytest

from koality.executor import CheckExecutor
from koality.models import Config

pytestmark = pytest.mark.integration

DAY = "2024-01-10"


def _run(
    conn: duckdb.DuckDBPyConnection,
    accessor: str,
    sql: str,
    **check: Any,  # noqa: ANN401
) -> dict[str, Any]:
    if sql:
        conn.execute(sql.format(p=f"{accessor}." if accessor else ""))
    config = Config.model_validate(
        {
            "name": "lag",
            "database_setup": "",
            "database_accessor": accessor,
            "defaults": {"filters": {"day": {"column": "d", "value": DAY, "type": "date"}}},
            "check_bundles": [
                {
                    "name": "b",
                    "checks": [
                        {
                            "check_type": "LagCheck",
                            "table": "loads",
                            "start_column": "started",
                            "end_column": "ended",
                            "quantile": 0.5,
                            "unit": "minutes",
                            "upper_threshold": 90,
                            **check,
                        },
                    ],
                },
            ],
        },
    )
    (result,) = CheckExecutor(config, duckdb_client=conn, send_alerts=False).run()
    return result


@pytest.fixture(params=["", "src"], ids=["direct", "fetched"])
def accessor(request: pytest.FixtureRequest) -> str:
    """Run without a database_accessor (the check reads DuckDB), and with one (koality fetches the rows)."""
    return request.param


@pytest.fixture(params=["UTC", "America/Los_Angeles", "Asia/Tokyo"])
def conn(request: pytest.FixtureRequest, accessor: str) -> duckdb.DuckDBPyConnection:
    """Return a connection in a session time zone, which the value doesn't depend on."""
    connection = duckdb.connect()
    connection.execute(f"SET TimeZone = '{request.param}'")
    if accessor:
        connection.execute(f"ATTACH ':memory:' AS {accessor}")
    return connection


# Lags of 30, 60 and 120 minutes (into the next day), a NULL end and a row of another day; started is without a time
# zone (UTC), ended with one
LOADS = """
CREATE TABLE {p}loads (d DATE, started TIMESTAMP, ended TIMESTAMPTZ);
INSERT INTO {p}loads VALUES
    (DATE '2024-01-10', TIMESTAMP '2024-01-10 10:00:00', TIMESTAMPTZ '2024-01-10 10:30:00+00'),
    (DATE '2024-01-10', TIMESTAMP '2024-01-10 11:00:00', TIMESTAMPTZ '2024-01-10 13:00:00+01'),
    (DATE '2024-01-10', TIMESTAMP '2024-01-10 23:00:00', TIMESTAMPTZ '2024-01-10 20:00:00-05'),
    (DATE '2024-01-10', TIMESTAMP '2024-01-10 12:00:00', NULL),
    (DATE '2024-01-09', TIMESTAMP '2024-01-09 10:00:00', TIMESTAMPTZ '2024-01-10 10:00:00+00');
"""


@pytest.mark.parametrize(
    ("check", "value"),
    [
        ({}, 60),
        ({"quantile": 0}, 30),
        ({"quantile": 1}, 120),
        # Interpolated between 60 and 120
        ({"quantile": 0.75}, 90),
        ({"quantile": 1, "unit": "hours"}, 2),
        ({"quantile": 0.5, "unit": "days"}, 1 / 24),
    ],
)
def test_values(conn: duckdb.DuckDBPyConnection, accessor: str, check: dict[str, Any], value: float) -> None:
    """A quantile of the day's lags in the unit: a timestamp without a zone is UTC, in any session time zone."""
    result = _run(conn, accessor, LOADS, **check)

    assert result["VALUE"] == pytest.approx(value)
    assert result["COLUMN"] == "started, ended"


def test_timestamps_without_a_time_zone_dates_and_negative_lags(conn: duckdb.DuckDBPyConnection, accessor: str) -> None:
    """Two timestamps without a zone, a date (its day's start) and an end before its start (a negative lag)."""
    sql = """
    CREATE TABLE {p}loads (d DATE, started DATE, ended TIMESTAMP);
    INSERT INTO {p}loads VALUES
        (DATE '2024-01-10', DATE '2024-01-10', TIMESTAMP '2024-01-10 06:00:00'),
        (DATE '2024-01-10', DATE '2024-01-11', TIMESTAMP '2024-01-10 22:00:00');
    """
    result = _run(conn, accessor, sql, quantile=0, unit="hours", lower_threshold=0)

    assert (result["VALUE"], result["RESULT"]) == (-2, "FAIL")


@pytest.mark.parametrize(("quantile", "value"), [(0, 0), (0.25, 30), (0.5, 60), (1, 120)])
def test_text_timestamps(conn: duckdb.DuckDBPyConnection, accessor: str, quantile: float, value: float) -> None:
    """Text (e.g. from SQLite): without a time zone in UTC, with one (an offset or a name) as the instant it is."""
    sql = """
    CREATE TABLE {p}loads (d DATE, started VARCHAR, ended VARCHAR);
    INSERT INTO {p}loads VALUES
        (DATE '2024-01-10', '2024-01-10 10:00:00', '2024-01-10T12:30:00+02:00'),
        (DATE '2024-01-10', '2024-01-10T09:00:00Z', '2024-01-10 11:00:00'),
        (DATE '2024-01-10', '2024-01-10 10:00:00', ' 2024-01-10 07:00:00-0500 '),
        (DATE '2024-01-10', '2024-01-10 10:00:00 +02:00', '2024-01-10 09:00:00 Europe/Berlin'),
        (DATE '2024-01-10', '2024-01-10 08:00:00 z', '2024-01-10 09:00:00 UTC');
    """
    assert _run(conn, accessor, sql, quantile=quantile)["VALUE"] == value


@pytest.mark.parametrize("started", ["yesterday", "2024-01-10 10:00:00 BC"])
def test_text_that_is_not_a_timestamp_errors(accessor: str, started: str) -> None:
    """Not read as a missing value, nor without a time zone DuckDB can't read: the check errors, saying why."""
    conn = duckdb.connect()
    if accessor:
        conn.execute(f"ATTACH ':memory:' AS {accessor}")
    sql = """
    CREATE TABLE {p}loads (d DATE, started VARCHAR, ended VARCHAR);
    INSERT INTO {p}loads VALUES (DATE '2024-01-10', 'STARTED', '2024-01-10 10:00:00');
    """.replace("STARTED", started)
    result = _run(conn, accessor, sql)

    assert (result["VALUE"], result["RESULT"]) == (None, "ERROR")


def test_without_lags_the_value_is_null(accessor: str) -> None:
    """The day's rows all have a NULL end: no quantile, which fails."""
    conn = duckdb.connect()
    if accessor:
        conn.execute(f"ATTACH ':memory:' AS {accessor}")
    sql = """
    CREATE TABLE {p}loads (d DATE, started TIMESTAMP, ended TIMESTAMP);
    INSERT INTO {p}loads VALUES (DATE '2024-01-10', TIMESTAMP '2024-01-10 10:00:00', NULL);
    """
    result = _run(conn, accessor, sql)

    assert (result["VALUE"], result["RESULT"]) == (None, "FAIL")


def test_sqlite_text_with_the_writer_s_offset(tmp_path: Path) -> None:
    """SQLite stores a TIMESTAMPTZ as text with the offset of the writing session's zone, read back as its instant."""
    try:
        duckdb.connect().execute("INSTALL sqlite; LOAD sqlite")
    except duckdb.Error as e:
        pytest.skip(f"DuckDB's sqlite extension is not available: {e}")
    writer = duckdb.connect()
    writer.execute("SET TimeZone = 'Asia/Tokyo'")
    writer.execute(f"ATTACH '{tmp_path / 'source.db'}' AS src (TYPE sqlite)")
    writer.execute(LOADS.format(p="src."))
    writer.close()
    conn = duckdb.connect()
    conn.execute("SET TimeZone = 'America/Los_Angeles'")
    conn.execute(f"ATTACH '{tmp_path / 'source.db'}' AS src (TYPE sqlite)")

    result = _run(conn, "src", "")

    assert result["VALUE"] == 60


@pytest.mark.parametrize(("unit", "threshold"), [("minutes", 60), ("hours", 1), ("days", 1 / 24)])
@pytest.mark.parametrize(
    ("loaded", "result"),
    [("11:00:00.123457", "SUCCESS"), ("11:00:00.123458", "FAIL"), ("11:00:01.123457", "FAIL")],
)
def test_a_lag_just_over_the_threshold_fails_in_any_unit(
    conn: duckdb.DuckDBPyConnection,
    accessor: str,
    unit: str,
    threshold: float,
    loaded: str,
    result: str,
) -> None:
    """Unrounded and of whole microseconds: an hour passes, a microsecond more fails in every unit.

    https://github.com/ottogroup/koality/issues/643
    """
    sql = f"""
    CREATE TABLE {{p}}loads (d DATE, started TIMESTAMP, ended TIMESTAMP);
    INSERT INTO {{p}}loads VALUES
        (DATE '2024-01-10', TIMESTAMP '2024-01-10 10:00:00.123457', TIMESTAMP '2024-01-10 {loaded}');
    """  # noqa: S608
    lag = _run(conn, accessor, sql, unit=unit, upper_threshold=threshold)

    assert lag["RESULT"] == result
    assert (lag["VALUE"] == threshold) is (result == "SUCCESS")


def test_extreme_timestamps_don_t_overflow(conn: duckdb.DuckDBPyConnection, accessor: str) -> None:
    """Microseconds from DuckDB's earliest to its latest timestamps are more than a BIGINT holds."""
    sql = """
    CREATE TABLE {p}loads (d DATE, started TIMESTAMP, ended TIMESTAMP);
    INSERT INTO {p}loads VALUES (DATE '2024-01-10', TIMESTAMP '-290000-01-01', TIMESTAMP '294000-01-01');
    """
    lag = _run(conn, accessor, sql, unit="days", upper_threshold=1e9)

    assert lag["VALUE"] == pytest.approx(584000 * 365.2425, rel=1e-4)
