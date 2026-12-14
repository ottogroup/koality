# Copyright (c) 2026 koality maintainers
"""The config's `time_zone`: the zone of the run's days (https://github.com/ottogroup/koality/issues/687)."""

import datetime as dt
from typing import Any

import duckdb
import pytest

from koality.exceptions import DatabaseError
from koality.executor import CheckExecutor
from koality.models import Config
from koality.utils import day_start, today

pytestmark = pytest.mark.integration

# 25 hours apart: their days always differ
EAST, WEST = "Pacific/Kiritimati", "Pacific/Pago_Pago"


def _local(utc: dt.datetime, time_zone: str) -> dt.datetime:
    """Return the naive UTC time `utc` as the local time of `time_zone`, naive (no Python zoneinfo: not on Windows)."""
    return duckdb.execute("SELECT timezone(?, timezone('UTC', ?::TIMESTAMP))", [time_zone, utc]).fetchall()[0][0]


def _run(
    setup: str,
    checks: list[dict[str, Any]],
    time_zone: str | None,
    accessor: str = "",
    **defaults: Any,  # noqa: ANN401
) -> list[dict[str, Any]]:
    config = Config.model_validate(
        {
            "name": "zones",
            "database_setup": setup,
            "database_accessor": accessor,
            "time_zone": time_zone,
            "defaults": {"table": "orders", "monitor_only": True, **defaults},
            "check_bundles": [{"name": "b", "checks": checks}],
        },
    )
    executor = CheckExecutor(config, send_alerts=False)
    try:
        results = executor.run()
    finally:
        executor.duckdb_client.close()
    assert not executor.check_errored, [check.message for check in executor.checks]
    return results


@pytest.mark.parametrize("accessor", ["", "src"])
@pytest.mark.parametrize("time_zone", [EAST, WEST])
def test_yesterday_is_the_time_zone_s(time_zone: str, accessor: str) -> None:
    """Its rows, and the result's DATE."""
    prefix = f"{accessor}." if accessor else ""
    days = sorted({today(zone) - dt.timedelta(days=1) for zone in (EAST, WEST)})
    rows = ", ".join(f"(DATE '{day}', {index + 1})" for index, day in enumerate(days) for _ in range(index + 1))
    setup = f"{f'ATTACH {chr(39)}:memory:{chr(39)} AS {accessor};' if accessor else ''}"
    setup += f"CREATE TABLE {prefix}orders AS SELECT * FROM (VALUES {rows}) v(d, amount)"  # noqa: S608
    filters = {"day": {"column": "d", "value": "yesterday", "type": "date"}}
    (result,) = _run(setup, [{"check_type": "CountCheck", "check_column": "*"}], time_zone, accessor, filters=filters)
    yesterday = today(time_zone) - dt.timedelta(days=1)
    assert str(result["DATE"]) == yesterday.isoformat()
    assert result["VALUE"] == days.index(yesterday) + 1


@pytest.mark.parametrize("accessor", ["", "src"])
def test_a_timestamptz_s_day_is_the_time_zone_s(accessor: str) -> None:
    """The DuckDB session's time zone, also of the rows fetched from an attached database."""
    prefix = f"{accessor}." if accessor else ""
    attach = f"ATTACH ':memory:' AS {accessor};" if accessor else ""
    setup = f"{attach}CREATE TABLE {prefix}orders AS SELECT TIMESTAMPTZ '2024-01-05 23:30:00+00' AS created_at"
    filters = {"day": {"column": "created_at", "value": "2024-01-06", "type": "date"}}
    count = [{"check_type": "CountCheck", "check_column": "*", "missing_data": "pass"}]
    assert _run(setup, count, "Asia/Tokyo", accessor, filters=filters)[0]["VALUE"] == 1
    assert _run(setup, count, None, accessor, filters=filters)[0]["VALUE"] == 0


@pytest.mark.parametrize("accessor", ["", "src"])
def test_timestamps_without_a_time_zone_are_read_in_it(accessor: str) -> None:
    """By a FreshnessCheck and a LagCheck: local Berlin time, 3 hours old."""
    prefix = f"{accessor}." if accessor else ""
    attach = f"ATTACH ':memory:' AS {accessor};" if accessor else ""
    now = dt.datetime.now(tz=dt.UTC).replace(tzinfo=None)
    local = _local(now - dt.timedelta(hours=3), "Europe/Berlin")
    setup = (
        f"{attach}CREATE TABLE {prefix}orders AS SELECT TIMESTAMP '{local.isoformat(sep=' ')}' AS updated_at, "
        f"TIMESTAMPTZ '{(now - dt.timedelta(hours=4)).isoformat(sep=' ')}+00' AS created_at"
    )
    checks = [
        {"check_type": "FreshnessCheck", "check_column": "updated_at", "unit": "hours"},
        {
            "check_type": "LagCheck",
            "start_column": "created_at",
            "end_column": "updated_at",
            "unit": "hours",
            "quantile": 0.5,
        },
    ]
    freshness, lag = (result["VALUE"] for result in _run(setup, checks, "Europe/Berlin", accessor))
    assert freshness == pytest.approx(3, abs=0.01)
    assert lag == pytest.approx(1, abs=0.01)
    offset = (local - (now - dt.timedelta(hours=3))).total_seconds() / 3600
    freshness, lag = (result["VALUE"] for result in _run(setup, checks, None, accessor))
    assert freshness == pytest.approx(3 - offset, abs=0.01)


def test_a_freshness_check_s_day_ends_at_midnight_in_it() -> None:
    """Its reference time, and the rows of its day: of a TIMESTAMPTZ, those before its end in the time zone."""
    day = today("America/Los_Angeles") - dt.timedelta(days=2)
    end = day_start(day + dt.timedelta(days=1), "America/Los_Angeles")
    rows = [end - dt.timedelta(hours=2), end + dt.timedelta(hours=1)]
    values = ", ".join(f"(TIMESTAMPTZ '{row.isoformat(sep=' ')}+00')" for row in rows)
    setup = f"CREATE TABLE orders AS SELECT * FROM (VALUES {values}) v(updated_at)"  # noqa: S608
    filters = {"day": {"column": "updated_at", "value": day.isoformat(), "type": "date"}}
    check = [{"check_type": "FreshnessCheck", "check_column": "updated_at", "unit": "hours"}]
    assert _run(setup, check, "America/Los_Angeles", filters=filters)[0]["VALUE"] == 2.0


@pytest.mark.parametrize("fails", [False, True])
def test_the_time_zone_is_the_session_s_during_a_run_on_a_connection_passed_in(
    monkeypatch: pytest.MonkeyPatch,
    fails: bool,  # noqa: FBT001
) -> None:
    """Set as the run starts, also after another one set another, and set back as it ends, also on an error."""
    conn = duckdb.connect()
    conn.execute("CREATE TABLE orders AS SELECT 1 AS amount")
    config = Config.model_validate(
        {
            "name": "zones",
            "time_zone": "Asia/Kolkata",
            "defaults": {"table": "orders", "monitor_only": True},
            "check_bundles": [{"name": "b", "checks": [{"check_type": "CountCheck", "check_column": "*"}]}],
        },
    )
    executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)
    during: list[str] = []
    original = CheckExecutor._run_checks  # noqa: SLF001

    def run_checks(self: CheckExecutor) -> list[dict]:
        during.append(conn.execute("SELECT current_setting('TimeZone')").fetchall()[0][0])
        if fails:
            msg = "the source can't be read"
            raise DatabaseError(msg)
        return original(self)

    monkeypatch.setattr(CheckExecutor, "_run_checks", run_checks)
    # E.g. by another executor on the connection, or the caller's own
    conn.execute("SET TimeZone = 'America/Denver'")
    if fails:
        with pytest.raises(DatabaseError, match="the source can't be read"):
            executor.run()
    else:
        executor.run()
    assert during == ["Asia/Kolkata"]
    assert conn.execute("SELECT current_setting('TimeZone')").fetchall() == [("America/Denver",)]
