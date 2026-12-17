# Copyright (c) 2026 koality maintainers
"""FreshnessCheck: the time since a table's latest data, also when the checked day has none."""

import datetime as dt
import time
from collections.abc import Iterator
from typing import Any

import duckdb
import pytest
from pydantic import ValidationError

from koality import executor as executor_module
from koality.exceptions import DatabaseError
from koality.executor import CheckExecutor
from koality.explain import explain, to_text
from koality.models import Config
from koality.utils import fixed_run_day

pytestmark = pytest.mark.integration

EVENTS = """
CREATE TABLE {p}events (d DATE, ts TIMESTAMP, tz TIMESTAMPTZ, shop VARCHAR);
INSERT INTO {p}events VALUES
    (DATE '2024-01-08', TIMESTAMP '2024-01-08 18:00:00', TIMESTAMPTZ '2024-01-08 18:00:00+00', 'A'),
    (DATE '2024-01-09', TIMESTAMP '2024-01-09 06:30:00', TIMESTAMPTZ '2024-01-09 06:30:00+00', 'B'),
    -- After the checked day (2024-01-10): doesn't count
    (DATE '2024-01-12', TIMESTAMP '2024-01-12 10:00:00', TIMESTAMPTZ '2024-01-12 10:00:00+00', 'A');
CREATE TABLE {p}empty_events (d DATE, ts TIMESTAMP);
"""


def _config(accessor: str, *checks: dict[str, Any], day: str = "2024-01-10") -> Config:
    return Config.model_validate(
        {
            "name": "freshness",
            "database_setup": "",
            "database_accessor": accessor,
            "defaults": {
                "table": "events",
                "filters": {"day": {"column": "d", "value": day, "type": "date"}},
                # An age isn't negative: a threshold every check passes, as a check needs one
                "lower_threshold": 0,
            },
            "check_bundles": [{"name": "b", "checks": list(checks)}],
        },
    )


@pytest.fixture(params=["", "src"], ids=["direct", "fetched"])
def accessor(request: pytest.FixtureRequest) -> str:
    """Run without a database_accessor (the check reads DuckDB), and with one (koality fetches the latest value)."""
    return request.param


def _run(accessor: str, *checks: dict[str, Any], timezone: str = "UTC") -> list[dict]:
    conn = duckdb.connect()
    conn.execute(f"SET TimeZone = '{timezone}'")
    if accessor:
        conn.execute(f"ATTACH ':memory:' AS {accessor}")
    conn.execute(EVENTS.format(p=f"{accessor}." if accessor else ""))
    return CheckExecutor(_config(accessor, *checks), duckdb_client=conn, send_alerts=False).run()


def test_age_of_the_latest_row_up_to_the_checked_day(accessor: str) -> None:
    """2024-01-09 06:30 is 41.5 hours before the end of 2024-01-10, a day without rows (a CountCheck finds none)."""
    freshness, count = _run(
        accessor,
        {"check_type": "FreshnessCheck", "unit": "hours", "check_column": "ts", "upper_threshold": 24},
        {"check_type": "CountCheck", "check_column": "*"},
    )

    assert (freshness["METRIC_NAME"], freshness["VALUE"], freshness["RESULT"]) == ("ts_freshness_hours", 41.5, "FAIL")
    assert count["METRIC_NAME"] == "data_exists"


@pytest.mark.parametrize(
    ("check", "value"),
    [
        ({"check_column": "ts", "unit": "minutes"}, 2490.0),
        ({"check_column": "ts", "unit": "days"}, 2490 / 1440),
        # A DATE counts from the start of its day
        ({"check_column": "d"}, 48.0),
        # Only shop A's rows
        ({"check_column": "ts", "filters": {"shop": {"column": "shop", "value": "A"}}}, 54.0),
    ],
)
def test_units_date_columns_and_filters(accessor: str, check: dict[str, Any], value: float) -> None:
    """The value in minutes or days, from a DATE column, and with the other filters applied."""
    (result,) = _run(accessor, {"check_type": "FreshnessCheck", "unit": "hours", **check})

    assert result["VALUE"] == value


def test_a_timestamp_with_time_zone_keeps_its_instant(accessor: str) -> None:
    """A TIMESTAMPTZ is compared as the instant it is, whatever the session's time zone."""
    (result,) = _run(
        accessor,
        {"check_type": "FreshnessCheck", "unit": "hours", "check_column": "tz"},
        timezone="America/New_York",
    )

    assert result["VALUE"] == 41.5


def test_reference_now_counts_to_the_current_time(accessor: str) -> None:
    """`reference: now` measures to the time of the run, and the rows after the date filter's day count too."""
    (result,) = _run(
        accessor,
        {"check_type": "FreshnessCheck", "unit": "hours", "check_column": "ts", "reference": "now"},
    )

    now = dt.datetime.now(tz=dt.UTC).replace(tzinfo=None)
    expected = (now - dt.datetime(2024, 1, 12, 10)).total_seconds() / 3600  # noqa: DTZ001
    assert result["VALUE"] == pytest.approx(expected, abs=0.1)


def test_a_run_for_a_past_day_measures_as_at_its_end(accessor: str) -> None:
    """Without a date filter, the run's day is the results' DATE and the age's end: its later rows don't count.

    https://github.com/ottogroup/koality/issues/492
    """
    conn = duckdb.connect()
    if accessor:
        conn.execute(f"ATTACH ':memory:' AS {accessor}")
    conn.execute(EVENTS.format(p=f"{accessor}." if accessor else ""))
    check = {
        "check_type": "FreshnessCheck",
        "table": "events",
        "unit": "hours",
        "check_column": "ts",
        "lower_threshold": 0,
    }
    config = Config.model_validate(
        {
            "name": "freshness",
            "database_setup": "",
            "database_accessor": accessor,
            "defaults": {},
            "check_bundles": [{"name": "b", "checks": [check]}],
        },
    )

    with fixed_run_day(dt.date(2024, 1, 10)):
        (result,) = CheckExecutor(config, duckdb_client=conn, send_alerts=False).run()

    # 2024-01-09 06:30 to the end of 2024-01-10, not 2024-01-12's row to now
    assert (result["DATE"], result["VALUE"]) == ("2024-01-10", 41.5)


def test_the_age_is_measured_when_the_check_runs() -> None:
    """A row loaded after the check was created isn't newer than the time its age is measured to.

    https://github.com/ottogroup/koality/issues/492
    """
    conn = duckdb.connect()
    conn.execute("SET TimeZone = 'UTC'")
    conn.execute(EVENTS.format(p=""))
    check = {"check_type": "FreshnessCheck", "unit": "minutes", "check_column": "ts", "reference": "now"}
    executor = CheckExecutor(_config("", check), duckdb_client=conn, send_alerts=False)
    (freshness,) = executor._instantiate_checks()  # noqa: SLF001
    time.sleep(0.01)
    conn.execute("INSERT INTO events VALUES (current_date, CAST(now() AS TIMESTAMP), now(), 'A')")

    result = freshness(conn)

    assert result["RESULT"] == "SUCCESS"
    assert 0 <= result["VALUE"] < 1


def test_a_table_without_rows_is_missing_data(accessor: str) -> None:
    """Without any value up to the checked day, the check fails as missing data."""
    (result,) = _run(
        accessor,
        {"check_type": "FreshnessCheck", "unit": "hours", "table": "empty_events", "check_column": "ts"},
    )

    assert (result["METRIC_NAME"], result["TABLE"]) == ("data_exists", "empty_events")


def test_a_misspelled_column_errors_only_its_check(accessor: str) -> None:
    """As for other checks, a column the table lacks is the check's error, and the other checks still run."""
    results = _run(
        accessor,
        {"check_type": "FreshnessCheck", "unit": "hours", "check_column": "nope"},
        {"check_type": "FreshnessCheck", "unit": "hours", "check_column": "ts"},
    )

    assert [result["RESULT"] for result in results] == ["ERROR", "SUCCESS"]


def test_a_missing_table_stops_the_run(accessor: str) -> None:
    """Unlike a column's error, a table that doesn't exist stops the run, as for other checks."""
    with pytest.raises(DatabaseError):
        _run(accessor, {"check_type": "FreshnessCheck", "unit": "hours", "table": "gone", "check_column": "ts"})


class _RecordingConnection:
    """A DuckDB connection that records the queries computing a latest value (`MAX(...) AS latest`)."""

    def __init__(self, conn: duckdb.DuckDBPyConnection) -> None:
        self._conn = conn
        self.latest_queries: list[str] = []

    def __getattr__(self, name: str) -> Any:  # noqa: ANN401
        attribute = getattr(self._conn, name)
        if name not in ("sql", "query", "execute"):
            return attribute

        def recorded(query: object, *args: object, **kwargs: object) -> Any:  # noqa: ANN401
            if ") AS latest" in str(query):
                self.latest_queries.append(str(query))
            return attribute(query, *args, **kwargs)

        return recorded


def test_without_an_accessor_the_latest_value_is_computed_once() -> None:
    """Not by its data-exists query, its type lookup and its own query each: a scan of the table's history each.

    Checks of the same latest value share it, as with an accessor (https://github.com/ottogroup/koality/issues/223).
    """
    conn = duckdb.connect()
    conn.execute(EVENTS.format(p=""))
    recording = _RecordingConnection(conn)
    checks = (
        {"check_type": "FreshnessCheck", "unit": "hours", "check_column": "ts", "upper_threshold": 48},
        {"check_type": "FreshnessCheck", "check_column": "ts", "unit": "days"},
    )
    executor = CheckExecutor(_config("", *checks), duckdb_client=recording, send_alerts=False)  # ty: ignore[invalid-argument-type]

    results = executor.run()

    assert len(recording.latest_queries) == 1
    assert [result["VALUE"] for result in results] == [41.5, 2490 / 1440]
    # The staging catalog is gone after the run
    assert executor.staging_catalog not in {name for (name,) in conn.execute("SHOW DATABASES").fetchall()}


def test_a_column_that_is_not_a_date_errors_only_its_check(accessor: str) -> None:
    """A column that can't be a date (e.g. INTEGER) is its check's error; the run's other checks get their results.

    It stopped the run (https://github.com/ottogroup/koality/issues/327).
    """
    conn = duckdb.connect()
    prefix = ""
    if accessor:
        conn.execute(f"ATTACH ':memory:' AS {accessor}")
        prefix = f"{accessor}."
    conn.execute(EVENTS.format(p=prefix))
    conn.execute(f"ALTER TABLE {prefix}events ADD COLUMN n INTEGER DEFAULT 5")
    checks = (
        {"check_type": "FreshnessCheck", "unit": "hours", "check_column": "n"},
        {"check_type": "FreshnessCheck", "unit": "hours", "check_column": "ts", "upper_threshold": 48},
    )
    executor = CheckExecutor(_config(accessor, *checks), duckdb_client=conn, send_alerts=False)

    results = executor.run()

    assert [result["RESULT"] for result in results] == ["ERROR", "SUCCESS"]
    assert "n_freshness_hours" in str(executor.checks[0].message)


def test_fetches_only_the_latest_value_once_per_query() -> None:
    """With an accessor, a run stages one row per distinct latest value, which explain shows as a fetch query."""
    checks = (
        {"check_type": "FreshnessCheck", "unit": "hours", "check_column": "ts", "upper_threshold": 48},
        {"check_type": "FreshnessCheck", "check_column": "ts", "unit": "days"},
        {"check_type": "FreshnessCheck", "unit": "hours", "check_column": "d"},
    )
    explanation = explain(_config("src", *checks))

    fetches = [fetch["table"] for fetch in explanation["fetch_queries"]]
    assert fetches == ["events (latest ts, as koality_freshness_0)", "events (latest d, as koality_freshness_1)"]
    assert "MAX(ts) AS latest" in explanation["fetch_queries"][0]["query"]
    assert "koality_freshness_0" in explanation["checks"][1]["query"]
    assert "a FreshnessCheck's latest value" in to_text(explanation)


def test_explain_lists_only_the_selected_checks_latest_values() -> None:
    """`--check-type` and `--bundle` leave out the latest value of a FreshnessCheck that isn't selected."""
    config = _config(
        "src",
        {"check_type": "CountCheck", "check_column": "*"},
        {"check_type": "FreshnessCheck", "unit": "hours", "check_column": "ts"},
    )

    fetches = [fetch["table"] for fetch in explain(config, check_types=["CountCheck"])["fetch_queries"]]

    assert fetches == ["events"]


def test_validate_requires_the_date_filter_column_only_for_reference_date() -> None:
    """`reference: date` bounds the rows by the date filter's column too; `reference: now` doesn't read it."""
    conn = duckdb.connect()
    conn.execute("CREATE TABLE loads (ts TIMESTAMP)")
    by_date = _config("", {"check_type": "FreshnessCheck", "unit": "hours", "table": "loads", "check_column": "ts"})
    by_now = _config(
        "",
        {"check_type": "FreshnessCheck", "unit": "hours", "table": "loads", "check_column": "ts", "reference": "now"},
    )

    assert CheckExecutor(by_date, duckdb_client=conn, send_alerts=False).find_missing_columns() != []
    assert CheckExecutor(by_now, duckdb_client=conn, send_alerts=False).find_missing_columns() == []


def test_rows_are_bounded_by_the_date_filter_column_too() -> None:
    """A row loaded on the checked day but for a later partition doesn't count (and a partitioned source is pruned)."""
    conn = duckdb.connect()
    conn.execute(
        "CREATE TABLE loads AS SELECT * FROM (VALUES "
        "(DATE '2024-01-10', TIMESTAMP '2024-01-10 08:00:00'), (DATE '2024-01-11', TIMESTAMP '2024-01-10 20:00:00')"
        ") v(d, ts)",
    )
    config = _config("", {"check_type": "FreshnessCheck", "unit": "hours", "table": "loads", "check_column": "ts"})

    (result,) = CheckExecutor(config, duckdb_client=conn, send_alerts=False).run()

    assert result["VALUE"] == 16.0


def test_a_date_filter_of_today_measures_to_now() -> None:
    """While the checked day lasts, the age is measured to now, not to its end."""
    today = dt.datetime.now(tz=dt.UTC).date().isoformat()
    conn = duckdb.connect()
    conn.execute("CREATE TABLE loads (d DATE, ts TIMESTAMP)")
    latest = dt.datetime.now(tz=dt.UTC).replace(tzinfo=None) - dt.timedelta(minutes=30)
    conn.execute("INSERT INTO loads VALUES (?, ?)", [latest.date(), latest])
    config = _config(
        "",
        {"check_type": "FreshnessCheck", "unit": "hours", "table": "loads", "check_column": "ts"},
        day=today,
    )

    (result,) = CheckExecutor(config, duckdb_client=conn, send_alerts=False).run()

    assert result["VALUE"] == pytest.approx(0.5, abs=0.05)


@pytest.mark.parametrize(
    ("check", "message"),
    [
        ({"check_column": "*"}, "only supported by CountCheck"),
        ({"check_column": "ts", "unit": "weeks"}, "unit"),
        # Required: a threshold of 24 means something else in each unit
        ({"check_column": "ts"}, r"unit\n\s+Field required"),
        ({"check_column": "ts", "reference": "yesterday"}, "reference"),
    ],
)
def test_invalid_configuration(check: dict[str, Any], message: str) -> None:
    """A row count, a missing or unknown unit, or an unknown reference is a configuration error."""
    with pytest.raises(ValidationError, match=message):
        _config("", {"check_type": "FreshnessCheck", **check})


def test_the_unit_may_come_from_the_defaults() -> None:
    """Like other check options, the required unit may be set in the (global or a bundle's) defaults."""
    config = Config.model_validate(
        {
            "name": "freshness",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {"table": "events", "unit": "days", "lower_threshold": 0},
            "check_bundles": [{"name": "b", "checks": [{"check_type": "FreshnessCheck", "check_column": "ts"}]}],
        },
    )

    assert config.check_bundles[0].checks[0].unit == "days"


def test_an_interrupted_latest_value_query_stops_the_run() -> None:
    """It isn't the check's error, as a misspelled column is (https://github.com/ottogroup/koality/issues/393)."""
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    conn.execute(EVENTS.format(p="src."))
    executor = CheckExecutor(
        _config("src", {"check_type": "FreshnessCheck", "check_column": "ts", "unit": "hours", "upper_threshold": 48}),
        duckdb_client=conn,
        send_alerts=False,
    )

    def interrupting(sql: str) -> duckdb.DuckDBPyRelation:
        msg = f"INTERRUPT Error: Interrupted! ({sql.split(maxsplit=1)[0]})"
        raise duckdb.InterruptException(msg)

    executor.backend.query = interrupting  # ty: ignore[invalid-assignment]

    with pytest.raises(duckdb.InterruptException):
        executor.run()


def test_an_interrupted_latest_value_stops_a_run_without_a_database_accessor(monkeypatch: pytest.MonkeyPatch) -> None:
    """Not left to the check's own queries, as a query that fails is (https://github.com/ottogroup/koality/issues/393)."""
    conn = duckdb.connect()
    conn.execute(EVENTS.format(p=""))
    executor = CheckExecutor(
        _config("", {"check_type": "FreshnessCheck", "check_column": "ts", "unit": "hours", "upper_threshold": 48}),
        duckdb_client=conn,
        send_alerts=False,
    )

    def interrupting(catalog: str, name: str, *_: object) -> str:
        msg = f"INTERRUPT Error: Interrupted! ({catalog}.{name})"
        raise duckdb.InterruptException(msg)

    # Only staging the latest value names a staged table without a database_accessor
    monkeypatch.setattr(executor_module, "staged_table_ref", interrupting)

    with pytest.raises(duckdb.InterruptException):
        executor.run()


@pytest.mark.parametrize(
    ("cause", "stops"),
    [
        (duckdb.BinderException("Binder Error: Referenced column nope not found"), False),
        (duckdb.CatalogException("Catalog Error: Table with name events does not exist!"), True),
        (duckdb.InterruptException("INTERRUPT Error: Interrupted!"), True),
        (duckdb.IOException("IO Error: Connection refused"), True),
        (None, True),
    ],
    ids=["an error of the SQL", "a missing table", "an interruption", "a lost connection", "another error"],
)
def test_a_backend_s_database_error_from_the_latest_value(cause: duckdb.Error | None, stops: bool) -> None:  # noqa: FBT001
    """By its cause, as a duckdb.Error: the check's error if of its SQL; a missing table, an interruption, others stop.

    https://github.com/ottogroup/koality/issues/396, https://github.com/ottogroup/koality/issues/393,
    https://github.com/ottogroup/koality/issues/767
    """
    error = DatabaseError("Could not read the latest value")
    error.__cause__ = cause
    interrupted = isinstance(cause, duckdb.InterruptException)
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    conn.execute(EVENTS.format(p="src."))
    executor = CheckExecutor(
        _config("src", {"check_type": "FreshnessCheck", "check_column": "ts", "unit": "hours", "upper_threshold": 48}),
        duckdb_client=conn,
        send_alerts=False,
    )

    def failing(sql: str) -> duckdb.DuckDBPyRelation:  # noqa: ARG001
        raise error

    executor.backend.query = failing  # ty: ignore[invalid-assignment]

    if stops:
        # An interruption is raised as it is, others as the run's error
        with pytest.raises(DatabaseError, match="Could not read" if interrupted else "Failed to load the latest value"):
            executor.run()
    else:
        (result,) = executor.run()
        assert result["RESULT"] == "ERROR"
        assert "its latest value couldn't be fetched" in result["DIAGNOSTICS"]["error"]


@pytest.mark.parametrize(
    ("check", "value"),
    [
        # B's 2024-01-09 06:30, 41.5 hours before the end of 2024-01-10
        ({"check_type": "FreshnessCheck", "check_column": "ts", "unit": "hours", "upper_threshold": 48}, 41.5),
        # 2024-01-08 and 2024-01-10 without a row of B
        ({"check_type": "DateGapCheck", "window_days": 3, "upper_threshold": 3}, 2.0),
    ],
    ids=["freshness", "date gap"],
)
def test_a_source_comparing_text_by_a_collation_gives_the_rows_to_duckdb(check: dict[str, Any], value: float) -> None:
    """With a text filter, its source query is computed in DuckDB on the rows fetched with it, which it re-filters.

    As at SQL Server, whose collation matches more rows (https://github.com/ottogroup/koality/issues/506).
    """
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    conn.execute(EVENTS.format(p="src."))
    config = _config("src", {**check, "filters": {"shop": {"column": "shop", "value": "B", "type": "identifier"}}})
    executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)
    executor.backend.compares_text_exactly = False
    queries: list[str] = []
    query = executor.backend.query
    executor.backend.query = lambda sql: queries.append(sql) or query(sql)  # ty: ignore[invalid-assignment]

    (result,) = executor.run()

    assert result["VALUE"] == value
    (fetched,) = queries
    assert fetched.startswith("SELECT d, shop")
    assert "GROUP BY" not in fetched
    assert "MAX(" not in fetched
    # `koality explain` shows that query
    (shown,) = explain(config, executor)["fetch_queries"]
    assert shown["query"].startswith("SELECT d, shop")
    assert "(rows of " in shown["table"]


@pytest.mark.parametrize(
    ("check", "value"),
    [
        ({"check_type": "FreshnessCheck", "check_column": "ts", "unit": "hours", "upper_threshold": 48}, 41.5),
        ({"check_type": "DateGapCheck", "window_days": 3, "upper_threshold": 3}, 2.0),
    ],
    ids=["freshness", "date gap"],
)
def test_the_rows_fetched_for_a_filter_on_an_expression_or_a_qualified_column_are_its_columns(
    check: dict[str, Any],
    value: float,
) -> None:
    """Not the expression or the qualified name as a column, which the fetch can't select.

    https://github.com/ottogroup/koality/issues/731
    """
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    conn.execute(EVENTS.format(p="src."))
    filters = {
        "shop": {"column": "events.shop", "value": "B", "type": "identifier"},
        "suffixed": {"column": "shop || '!'", "value": "B!"},
    }
    config = _config("src", {**check, "filters": filters})
    executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)
    # As at SQL Server, whose rows are fetched for a text filter (https://github.com/ottogroup/koality/issues/506)
    executor.backend.compares_text_exactly = False
    queries: list[str] = []
    query = executor.backend.query
    executor.backend.query = lambda sql: queries.append(sql) or query(sql)  # ty: ignore[invalid-assignment]

    (result,) = executor.run()

    assert result["VALUE"] == value
    # After looking up the table's columns
    *_, fetched = queries
    assert fetched.startswith(
        "SELECT d, shop, ts FROM" if check["check_type"] == "FreshnessCheck" else "SELECT d, shop FROM",
    )


@pytest.mark.parametrize(
    "check",
    [
        {"check_type": "FreshnessCheck", "check_column": "ts", "unit": "hours", "upper_threshold": 48},
        {"check_type": "DateGapCheck", "window_days": 3, "upper_threshold": 3},
    ],
    ids=["freshness", "date gap"],
)
def test_a_later_fetch_clears_an_earlier_fetch_s_error(check: dict[str, Any]) -> None:
    """A transient error isn't the check's error once its source query is fetched (https://github.com/ottogroup/koality/issues/483)."""
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    conn.execute(EVENTS.format(p="src."))
    executor = CheckExecutor(_config("src", check), duckdb_client=conn, send_alerts=False)
    executor.checks = executor._instantiate_checks()  # noqa: SLF001
    (checked,) = executor.checks
    query = executor.backend.query

    def failing(sql: str) -> duckdb.DuckDBPyRelation:  # noqa: ARG001
        # The check's error (`_is_check_error`), not one that stops the run
        msg = "Binder Error: transient"
        raise duckdb.BinderException(msg)

    executor.backend.query = failing  # ty: ignore[invalid-assignment]
    executor.fetch_data_into_memory(executor.get_data_requirements())
    assert checked.source_error is not None

    executor.backend.query = query  # ty: ignore[invalid-assignment]
    executor.fetch_data_into_memory(executor.get_data_requirements())
    assert checked.source_error is None
    assert checked(conn)["RESULT"] == "SUCCESS"

    # Without a database_accessor too
    checked.source_error = DatabaseError("transient")
    executor._stage_source_queries()  # noqa: SLF001
    assert checked.source_error is None


def _freshness_result(database_setup: str, column: str, accessor: str = "") -> dict:
    """Run a FreshnessCheck (date filter 2024-01-01, hours) in koality's own connection; return its result."""
    config = Config.model_validate(
        {
            "name": "freshness",
            "database_setup": database_setup,
            "database_accessor": accessor,
            "defaults": {"lower_threshold": 0},
            "check_bundles": [
                {
                    "name": "b",
                    "checks": [
                        {
                            "check_type": "FreshnessCheck",
                            "table": "t",
                            "check_column": column,
                            "unit": "hours",
                            "filters": {"day": {"column": column, "value": "2024-01-01", "type": "date"}},
                        },
                    ],
                },
            ],
        },
    )
    (result,) = CheckExecutor(config, send_alerts=False).run()
    return result


def _freshness_hours(database_setup: str, column: str, accessor: str = "") -> float | None:
    """Run a FreshnessCheck (date filter 2024-01-01, hours) in koality's own connection; return its value."""
    return _freshness_result(database_setup, column, accessor)["VALUE"]


@pytest.fixture
def new_york(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Run in the machine time zone America/New_York (DuckDB's default session zone follows it)."""
    if not hasattr(time, "tzset"):
        pytest.skip("time.tzset() is Unix only")
    monkeypatch.setenv("TZ", "America/New_York")
    time.tzset()
    yield
    monkeypatch.undo()
    time.tzset()


@pytest.mark.usefixtures("new_york")
@pytest.mark.parametrize(
    ("accessor", "session"),
    [("", ""), ("src", ""), ("", "SET TimeZone = 'Asia/Tokyo'; ")],
    ids=["direct", "fetched", "session zone set"],
)
def test_a_timestamptz_day_is_cut_in_utc(accessor: str, session: str) -> None:
    """Not in the machine's time zone: the next UTC day's row doesn't count (https://github.com/ottogroup/koality/issues/422)."""
    prefix = session + ("ATTACH ':memory:' AS src; " if accessor else "")
    table = "src.t" if accessor else "t"
    rows = ", ".join(
        f"(TIMESTAMPTZ '{at}+00')" for at in ("2024-01-01 10:00:00", "2024-01-01 20:00:00", "2024-01-02 03:00:00")
    )
    setup = f"{prefix}CREATE TABLE {table} AS SELECT * FROM (VALUES {rows}) AS t(seen)"  # noqa: S608
    assert _freshness_hours(setup, "seen", accessor) == 4.0


@pytest.mark.parametrize(
    "value",
    [
        "2024-01-01T10:00:00Z",
        "2024-01-01T12:00:00+02:00",
        "2024-01-01T05:00:00-05:00",
        "2024-01-01 10:00:00",
        "2024-01-01T15:30:00+05:30:00",
        "2024-01-01t10:00:00z",
    ],
)
def test_a_text_timestamps_utc_offset_counts(value: str) -> None:
    """The same instant, also with an offset, which a cast to TIMESTAMP dropped (https://github.com/ottogroup/koality/issues/423)."""
    setup = f"CREATE TABLE t AS SELECT '{value}' AS seen"
    assert _freshness_hours(setup, "seen") == 14.0


@pytest.mark.parametrize(
    "value",
    [
        # A space before the offset, which a cast to TIMESTAMPTZ rejects, or a zone's name, as a LagCheck reads them
        "2024-01-01 12:00:00 +02:00",
        "2024-01-01 10:00:00 Z",
        "2024-01-01 05:00:00 -0500",
        "2024-01-01 11:00:00 Europe/Berlin",
        "2024-01-01 10:00:00 UTC",
        " 2024-01-01 05:00:00.000 America/New_York ",
    ],
)
def test_a_text_timestamps_time_zone_counts_after_a_space_or_by_name(value: str, accessor: str) -> None:
    """Not read as UTC, which was off by the offset (https://github.com/ottogroup/koality/issues/481)."""
    table = "src.t" if accessor else "t"
    setup = ("ATTACH ':memory:' AS src; " if accessor else "") + f"CREATE TABLE {table} AS SELECT '{value}' AS seen"
    assert _freshness_hours(setup, "seen", accessor) == 14.0


def test_a_named_zone_cuts_the_day_by_its_instant(accessor: str) -> None:
    """21:00 in New York on the checked day, the latest text, is of the next UTC day, so it doesn't count."""
    table = "src.t" if accessor else "t"
    rows = "('2024-01-01T10:00:00Z'), ('2024-01-01T21:00:00 America/New_York')"
    create = f"CREATE TABLE {table} AS SELECT * FROM (VALUES {rows}) AS t(seen)"  # noqa: S608
    setup = ("ATTACH ':memory:' AS src; " if accessor else "") + create
    assert _freshness_hours(setup, "seen", accessor) == 14.0


def test_a_zone_duckdb_cannot_read_errors_the_check(accessor: str) -> None:
    """As in a LagCheck: e.g. CEST, which a cast to TIMESTAMP dropped, read as UTC."""
    table = "src.t" if accessor else "t"
    setup = (
        "ATTACH ':memory:' AS src; " if accessor else ""
    ) + f"CREATE TABLE {table} AS SELECT '2024-01-01 12:00:00 CEST' AS seen"
    result = _freshness_result(setup, "seen", accessor)
    assert result["RESULT"] == "ERROR"
    assert "CEST" in result["DIAGNOSTICS"]["error"]


def test_an_unreadable_zone_in_an_earlier_row_is_cut_by_its_date(accessor: str) -> None:
    """Only the latest value errors on it: another row, e.g. a 12-hour time of years ago, is cut by its written date."""
    table = "src.t" if accessor else "t"
    rows = "('2024-01-01T10:00:00Z'), ('2019-03-01 10:00:00 PM')"
    create = f"CREATE TABLE {table} AS SELECT * FROM (VALUES {rows}) AS t(seen)"  # noqa: S608
    setup = ("ATTACH ':memory:' AS src; " if accessor else "") + create
    assert _freshness_hours(setup, "seen", accessor) == 14.0


@pytest.mark.usefixtures("new_york")
def test_koalitys_connection_is_in_utc() -> None:
    """Whatever the machine's time zone, so that a TIMESTAMPTZ's day is its UTC day, as koality's dates are."""
    from koality.extensions import connect  # noqa: PLC0415

    with connect() as conn:
        assert conn.sql("SELECT current_setting('TimeZone')").fetchall() == [("UTC",)]


@pytest.mark.parametrize(
    ("values", "hours"),
    [
        # 2024-01-02 01:00 UTC, written on the checked day: of the next UTC day, so not counted
        (["2024-01-01T10:00:00Z", "2024-01-01T20:00:00-05:00"], 14.0),
        # 2024-01-01 20:00 UTC, written on the next day: of the checked UTC day, so counted
        (["2024-01-01T10:00:00Z", "2024-01-02T01:00:00+05:00"], 4.0),
    ],
)
def test_a_text_timestamps_day_is_its_utc_day(values: list[str], hours: float) -> None:
    """Rows are of the checked day as their age is measured, by the instant (https://github.com/ottogroup/koality/issues/423)."""
    rows = ", ".join(f"('{value}')" for value in values)
    assert _freshness_hours(f"CREATE TABLE t AS SELECT * FROM (VALUES {rows}) AS t(seen)", "seen") == hours  # noqa: S608


def test_text_without_an_offset_in_another_session_zone_is_cut_and_aged_alike() -> None:
    """In a session not in UTC (set in database_setup), text without an offset is cut by its date, as it's aged."""
    setup = "SET TimeZone = 'America/New_York'; CREATE TABLE t AS SELECT '2024-01-01 22:00:00' AS seen"
    assert _freshness_hours(setup, "seen") == 2.0


def test_a_backend_cutting_by_date_reads_text_by_its_written_time() -> None:
    """Its rows are cut by the written date, so the age is read without the offset too: no negative age."""
    from koality.checks import FreshnessCheck  # noqa: PLC0415
    from koality.utils import SqlDialect  # noqa: PLC0415

    class ByDate(SqlDialect):
        reads_text_offsets = False

        def through_day(self, column: str, day: str) -> str:
            return f"{self.date_column(column)} <= {self.date_literal(day)}"

    check = FreshnessCheck(
        database_accessor="",
        database_provider=None,
        table="t",
        check_column="seen",
        unit="hours",
        lower_threshold=0,
        filters={"day": {"column": "seen", "value": "2024-01-01", "type": "date"}},
    )
    # Fetched by the backend, then staged
    check.text_as_instant = ByDate.reads_text_offsets
    check.staging_catalog, check.staged_table = "staging", "latest"
    check._latest_is_text = True  # noqa: SLF001
    assert "epoch_us(CAST(latest AS TIMESTAMP))" in check.assemble_query()
    assert "TIMESTAMPTZ" not in check.assemble_query()


def test_every_check_sharing_a_fetched_latest_value_reads_it_as_the_backend_cut_it() -> None:
    """Not only the one whose query fetched it."""
    from koality.backends import DuckDBBackend  # noqa: PLC0415

    class ByDate(DuckDBBackend):
        reads_text_offsets = False

    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src; CREATE TABLE src.t AS SELECT '2024-01-01T10:00:00Z' AS seen")
    checks = [
        {"check_type": "FreshnessCheck", "table": "t", "check_column": "seen", "unit": unit}
        for unit in ("hours", "minutes")
    ]
    executor = CheckExecutor(_config("src", *checks, day="2024-01-01"), duckdb_client=conn, send_alerts=False)
    executor.backend = ByDate(conn, "src", executor.database_provider)
    executor.run()

    assert [check.text_as_instant for check in executor.checks] == [False, False]


@pytest.mark.parametrize(("unit", "threshold"), [("minutes", 1440), ("hours", 24), ("days", 1)])
@pytest.mark.parametrize(
    ("latest", "result"),
    [("2024-01-10 00:00:00", "SUCCESS"), ("2024-01-09 23:59:59.999999", "FAIL"), ("2024-01-09 23:59:59", "FAIL")],
)
def test_an_age_just_over_the_threshold_fails_in_any_unit(
    accessor: str,
    unit: str,
    threshold: float,
    latest: str,
    result: str,
) -> None:
    """Unrounded: a day's age passes 24 hours, a microsecond more fails in every unit, not only in minutes.

    https://github.com/ottogroup/koality/issues/643
    """
    conn = duckdb.connect()
    if accessor:
        conn.execute(f"ATTACH ':memory:' AS {accessor}")
    table = f"{accessor}.events" if accessor else "events"
    conn.execute(f"CREATE TABLE {table} AS SELECT DATE '2024-01-09' AS d, TIMESTAMP '{latest}' AS ts")
    check = {"check_type": "FreshnessCheck", "check_column": "ts", "unit": unit, "upper_threshold": threshold}

    (freshness,) = CheckExecutor(_config(accessor, check), duckdb_client=conn, send_alerts=False).run()

    assert freshness["RESULT"] == result
    assert (freshness["VALUE"] == threshold) is (result == "SUCCESS")


def test_a_plain_error_at_a_source_in_its_own_sql_is_the_checks() -> None:
    """E.g. Snowflake's SQL error, whose type doesn't tell what failed (https://github.com/ottogroup/koality/issues/767)."""
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    conn.execute(EVENTS.format(p="src."))
    executor = CheckExecutor(
        _config("src", {"check_type": "FreshnessCheck", "check_column": "ts", "unit": "hours", "upper_threshold": 48}),
        duckdb_client=conn,
        send_alerts=False,
    )
    executor.backend.parses_like_duckdb = False  # ty: ignore[invalid-assignment]

    def failing(sql: str) -> duckdb.DuckDBPyRelation:  # noqa: ARG001
        msg = "SQL compilation error: invalid identifier 'TS'"
        raise duckdb.Error(msg)

    executor.backend.query = failing  # ty: ignore[invalid-assignment]

    (result,) = executor.run()
    assert result["RESULT"] == "ERROR"
    assert "its latest value couldn't be fetched" in result["DIAGNOSTICS"]["error"]


def _undated(values: list[str], accessor: str = "", **options: Any) -> dict:  # noqa: ANN401
    """Return the result of a FreshnessCheck without a date filter of a column with `values` (SQL)."""
    conn = duckdb.connect()
    if accessor:
        conn.execute(f"ATTACH ':memory:' AS {accessor}")
    table = f"{accessor}.events" if accessor else "events"
    conn.execute(f"CREATE TABLE {table} AS SELECT unnest([{', '.join(values)}]) AS ts")
    check = {"check_type": "FreshnessCheck", "table": "events", "check_column": "ts", "unit": "hours", **options}
    config = Config.model_validate(
        {
            "name": "freshness",
            "database_setup": "",
            "database_accessor": accessor,
            "defaults": {},
            "check_bundles": [{"name": "b", "checks": [check]}],
        },
    )
    (result,) = CheckExecutor(config, duckdb_client=conn, send_alerts=False).run()
    return result


def _ahead(hours: float, accessor: str = "", **options: Any) -> dict:  # noqa: ANN401
    """Return the result of a FreshnessCheck of rows ten days old and one `hours` in the future."""
    now = dt.datetime.now(tz=dt.UTC).replace(tzinfo=None)
    values = [f"TIMESTAMP '{now + dt.timedelta(hours=age)}'" for age in (-240, hours)]
    return _undated(values, accessor, **options)


@pytest.mark.parametrize("options", [{}, {"unit": "days", "upper_threshold": 1}, {"severity": "warning"}])
def test_a_row_from_the_future_doesnt_pass_a_stale_table(accessor: str, options: dict[str, Any]) -> None:
    """Its negative age was below any `upper_threshold` (https://github.com/ottogroup/koality/issues/865)."""
    result = _ahead(24 * 365, accessor, **{"upper_threshold": 24, **options})

    assert (result["RESULT"], result["VALUE"]) == ("ERROR", None)
    assert "in the future" in result["DIAGNOSTICS"]["error"]


@pytest.mark.parametrize(
    ("hours", "options", "status"),
    [
        # A clock that is off, or a local time read as UTC
        (0.1, {"upper_threshold": 24}, "SUCCESS"),
        (14, {"upper_threshold": 24}, "SUCCESS"),
        # Its thresholds judge a negative age, or nothing does
        (48, {"lower_threshold": 0, "upper_threshold": 24}, "FAIL"),
        (48, {"lower_threshold": -72, "upper_threshold": 24}, "SUCCESS"),
        (48, {"upper_threshold": -24}, "SUCCESS"),
        (48, {"lower_threshold": -72}, "SUCCESS"),
        (48, {"monitor_only": True}, "MONITOR_ONLY"),
    ],
)
def test_a_negative_age_that_is_small_or_allowed_is_a_value(
    hours: float,
    options: dict[str, Any],
    status: str,
) -> None:
    """Up to a day ahead, or with a threshold that says what a negative age means."""
    result = _ahead(hours, **options)

    assert (result["RESULT"], result["VALUE"]) == (status, pytest.approx(-hours, abs=0.1))


@pytest.mark.parametrize(
    "value",
    ["TIME '08:00:00'", "TIMETZ '08:00:00+02'", "CAST('08:00:00' AS TIME_NS)", "INTERVAL 1 HOUR"],
)
def test_a_time_without_a_day_has_no_age(value: str, accessor: str) -> None:
    """DuckDB's epoch_us counted it from 1970 (https://github.com/ottogroup/koality/issues/868)."""
    result = _undated([value], accessor, lower_threshold=0)

    assert (result["RESULT"], result["VALUE"]) == ("ERROR", None)
    assert "which has no day" in result["DIAGNOSTICS"]["error"]


@pytest.mark.parametrize(
    ("ages", "adaptive", "thresholds", "status"),
    [
        # A future row in the history, whose lower threshold it learns: not the user's leave
        ([1.0, 1.5, 1.2, 0.9, 1.1, 1.3, 1.0, -500000.0], {"method": "zscore"}, {"upper_threshold": 24}, "ERROR"),
        # Ages that are negative as a rule, with learned thresholds only
        ([-40.0, -20.0, 10.0, -30.0, -50.0, 5.0, -45.0], {"method": "iqr", "how": "upper"}, {}, "SUCCESS"),
    ],
)
def test_learned_thresholds_dont_say_whether_an_age_may_be_negative(
    ages: list[float],
    adaptive: dict[str, Any],
    thresholds: dict[str, Any],
    status: str,
) -> None:
    """Only the configured ones do, which those of `adaptive_thresholds` replace."""
    conn = duckdb.connect()
    ahead = "(now() AT TIME ZONE 'UTC') + INTERVAL 40 HOUR"
    conn.execute(f"CREATE TABLE events AS SELECT {ahead} AS ts")
    check = {"check_type": "FreshnessCheck", "table": "events", "check_column": "ts", "unit": "hours"}

    def run(**options: object) -> dict:
        config = Config.model_validate(
            {
                "name": "freshness",
                "database_setup": "",
                "database_accessor": "",
                "defaults": {"result_table": "results"},
                "check_bundles": [{"name": "b", "checks": [{**check, **options}]}],
            },
        )
        (result,) = CheckExecutor(config, duckdb_client=conn, send_alerts=False).run()
        return result

    run(lower_threshold=-1000)
    conn.execute("CREATE TABLE first AS FROM results; DELETE FROM results")
    for days, age in enumerate(ages, start=1):
        conn.execute(
            "INSERT INTO results SELECT * REPLACE "  # noqa: S608
            f"(CAST(CAST(DATE AS DATE) - {days} AS VARCHAR) AS DATE, {age} AS VALUE) FROM first",
        )

    assert run(adaptive_thresholds=adaptive, **thresholds)["RESULT"] == status


def test_a_row_of_a_later_checked_day_is_a_value() -> None:
    """With a date filter of a day to come, e.g. of rows loaded ahead, its rows may be as far in the future."""
    tomorrow = dt.datetime.now(tz=dt.UTC).date() + dt.timedelta(days=1)
    conn = duckdb.connect()
    conn.execute(f"CREATE TABLE events AS SELECT DATE '{tomorrow}' AS d, TIMESTAMP '{tomorrow} 23:59:59' AS ts")
    check = {"check_type": "FreshnessCheck", "check_column": "ts", "unit": "hours", "upper_threshold": 24}
    config = _config("", {**check, "lower_threshold": float("-inf")}, day="tomorrow")

    (result,) = CheckExecutor(config, duckdb_client=conn, send_alerts=False).run()

    assert result["RESULT"] == "SUCCESS"
    assert -48 <= result["VALUE"] < -23
