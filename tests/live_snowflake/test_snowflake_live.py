# Copyright (c) 2026 koality maintainers
"""Opt-in live tests against a real Snowflake account (https://github.com/ottogroup/koality/issues/448).

Skipped unless KOALITY_SNOWFLAKE_LIVE=1 (see conftest.py); never run by CI. They check what can't be checked without
Snowflake: that the community `snowflake` extension installs and attaches with a secret, that the backend's Snowflake
SQL (the fetch query's literals and `CAST(… AS DATE)`, the aggregates computed at the source, INFORMATION_SCHEMA)
runs there with the same values, and that results are written to and read back from a Snowflake table.
"""

import datetime as dt
import uuid
from typing import Any

import duckdb
import pytest

from koality.backends import SnowflakeBackend
from koality.executor import CheckExecutor
from koality.models import Config
from koality.utils import split_table_name
from tests.live_snowflake.conftest import Snowflake

pytestmark = pytest.mark.snowflake_live


def _config(snowflake: Snowflake, **defaults: Any) -> Config:  # noqa: ANN401
    return Config.model_validate(
        {
            "name": "snowflake-live",
            "extensions": [{"name": "snowflake", "repository": "community"}],
            "database_setup": snowflake.database_setup,
            "database_accessor": "sf",
            "defaults": {
                "table": snowflake.table,
                "filters": {"day": {"column": snowflake.date_column, "value": snowflake.date, "type": "date"}},
                **defaults,
            },
            "check_bundles": [
                {
                    "name": "live",
                    # Not compared with thresholds: the test table's values aren't known here
                    "defaults": {"monitor_only": True},
                    "checks": [
                        {"check_type": "CountCheck", "check_column": "*"},
                        {"check_type": "NullRatioCheck", "check_column": snowflake.column},
                        {"check_type": "CountCheck", "check_column": snowflake.column, "distinct": True},
                        {"check_type": "DuplicateCheck", "check_columns": [snowflake.column, snowflake.date_column]},
                        {"check_type": "RegexMatchCheck", "check_column": snowflake.column, "regex_to_match": "[0-9]"},
                    ],
                },
            ],
        },
    )


def test_checks_run_through_the_snowflake_backend(snowflake: Snowflake) -> None:
    """The extension installs and attaches; the checks run on the rows of the day fetched through snowflake_query."""
    executor = CheckExecutor(_config(snowflake))

    results = executor.run()

    assert isinstance(executor.backend, SnowflakeBackend)
    assert not executor.check_errored, results
    assert [result["RESULT"] for result in results] == ["MONITOR_ONLY"] * 5


def test_aggregates_computed_in_snowflake_equal_those_from_fetched_rows(snowflake: Snowflake) -> None:
    """With aggregate_at_source, Snowflake computes the values (https://github.com/ottogroup/koality/issues/238)."""
    fetched = CheckExecutor(_config(snowflake)).run()
    executor = CheckExecutor(_config(snowflake, aggregate_at_source=True))

    aggregated = executor.run()

    assert [result["VALUE"] for result in aggregated] == pytest.approx([result["VALUE"] for result in fetched])
    assert all(check.aggregate_table is not None for check in executor.checks)


def test_results_are_written_to_snowflake_and_read_back(snowflake: Snowflake) -> None:
    """result_table is created in Snowflake, and its rows are what adaptive thresholds read."""
    if not snowflake.results_schema:
        pytest.skip("Set KOALITY_SNOWFLAKE_RESULTS_SCHEMA to a schema the user may create tables in.")
    result_table = f"{snowflake.results_schema}.KOALITY_LIVE_{uuid.uuid4().hex.upper()}"
    executor = CheckExecutor(_config(snowflake, result_table=result_table))
    try:
        executor.run()
        day = dt.date.fromisoformat(snowflake.date)

        history = executor.backend.read_results(
            result_table,
            "IDENTIFIER",
            ["row_count"],
            (day, day + dt.timedelta(days=1)),
        )

        assert [(row["DATE"], row["METRIC_NAME"]) for row in history] == [(day, "row_count")]
    finally:
        executor.backend.query(f"DROP TABLE IF EXISTS {result_table}")


def test_columns_come_from_information_schema(snowflake: Snowflake) -> None:
    """`validate --connect` finds the configured columns, with Snowflake's names of their types."""
    executor = CheckExecutor(_config(snowflake), writes_log=False)

    assert executor.find_missing_columns() == []
    types = executor.backend.column_types(snowflake.table)
    assert snowflake.column.upper() in {column.upper() for column in types}


def test_the_tables_are_listed_for_init(snowflake: Snowflake) -> None:
    """`koality init --tables` finds the configured table (https://github.com/ottogroup/koality/issues/761)."""
    executor = CheckExecutor(_config(snowflake), writes_log=False)

    tables = executor.backend.tables(["*"])

    name = split_table_name(snowflake.table)[-1].lower()
    assert name in {split_table_name(table)[-1].lower() for table in tables}


@pytest.mark.parametrize("type_", ["TIMESTAMP_LTZ", "TIMESTAMP_TZ"])
@pytest.mark.parametrize("aggregate_at_source", [False, True])
def test_a_timestamp_with_a_time_zone_belongs_to_its_utc_day(
    snowflake: Snowflake,
    type_: str,
    *,
    aggregate_at_source: bool,
) -> None:
    """The day's rows are those of its UTC day, with and without aggregate_at_source.

    https://github.com/ottogroup/koality/issues/574

    Five instants written with the offset -08:00 (America/Los_Angeles, Snowflake's default TIMEZONE), so that their UTC
    day and their day there differ: two are on 2024-01-10 UTC, three on 2024-01-10 there, and one on both. For a
    TIMESTAMP_LTZ, Snowflake's day follows the session's TIMEZONE, so it's skipped if that gives the UTC day.
    """
    if not snowflake.results_schema:
        pytest.skip("Set KOALITY_SNOWFLAKE_RESULTS_SCHEMA to a schema the user may create tables in.")
    table = f"{snowflake.results_schema}.KOALITY_LIVE_TZ_{uuid.uuid4().hex.upper()}"
    config = Config.model_validate(
        {
            "name": "snowflake-live-tz",
            "extensions": [{"name": "snowflake", "repository": "community"}],
            "database_setup": snowflake.database_setup,
            "database_accessor": "sf",
            "defaults": {
                "table": table,
                "aggregate_at_source": aggregate_at_source,
                "filters": {"day": {"column": "TS", "value": "2024-01-10", "type": "date"}},
            },
            "check_bundles": [
                {"name": "tz", "checks": [{"check_type": "CountCheck", "check_column": "*", "monitor_only": True}]},
            ],
        },
    )
    executor = CheckExecutor(config)
    try:
        ((_, timezone, *_),) = executor.backend.query("SHOW PARAMETERS LIKE 'TIMEZONE' IN SESSION").fetchall()
    except duckdb.Error:
        # Only for the messages
        timezone = "unknown"
    days = executor.backend.query(
        "SELECT CAST(CAST('2024-01-10 00:30:00 +00:00' AS TIMESTAMP_LTZ) AS DATE), "
        "CAST(CAST('2024-01-10 23:30:00 +00:00' AS TIMESTAMP_LTZ) AS DATE)",
    ).fetchall()
    if type_ == "TIMESTAMP_LTZ" and days == [(dt.date(2024, 1, 10), dt.date(2024, 1, 10))]:
        pytest.skip(f"The session's TIMEZONE is {timezone}, where a TIMESTAMP_LTZ's day is its UTC day")
    executor.backend.query(f"CREATE TABLE {table} (TS {type_})")
    try:
        executor.backend.query(
            f"INSERT INTO {table} VALUES ('2024-01-09 16:30:00 -08:00'), ('2024-01-10 15:30:00 -08:00'), "  # noqa: S608
            "('2024-01-10 16:30:00 -08:00'), ('2024-01-09 15:30:00 -08:00'), ('2024-01-10 23:00:00 -08:00')",
        )

        (result,) = executor.run()

        # 2024-01-10 00:30 and 23:30 UTC (not Snowflake's 3 on its day, nor the 1 on both)
        assert result["VALUE"] == 2, f"session TIMEZONE {timezone}"
    finally:
        executor.backend.query(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("aggregate_at_source", [False, True])
def test_a_pattern_of_a_column_that_is_not_text_is_an_error(snowflake: Snowflake, *, aggregate_at_source: bool) -> None:
    """Snowflake doesn't match the date's text (https://github.com/ottogroup/koality/issues/615)."""
    config = _config(snowflake, aggregate_at_source=aggregate_at_source)
    regex = {"check_type": "RegexMatchCheck", "check_column": snowflake.date_column, "regex_to_match": "^2"}
    config = Config.model_validate(
        {**config.model_dump(exclude_unset=True), "check_bundles": [{"name": "live", "checks": [regex]}]},
    )

    (result,) = CheckExecutor(config).run()

    assert result["RESULT"] == "ERROR"


def test_a_share_computed_in_snowflake_is_a_float(snowflake: Snowflake) -> None:
    """Not a NUMBER with 6 decimals, as a share of `1e0` would be (https://github.com/ottogroup/koality/issues/752)."""
    backend = SnowflakeBackend(duckdb.connect(), "sf", None)
    executor = CheckExecutor(_config(snowflake), writes_log=False)

    ((type_, share),) = executor.backend.query(
        f"SELECT SYSTEM$TYPEOF(1 * {backend.float_one} / 3000000), 1 * {backend.float_one} / 3000000",
    ).fetchall()

    assert type_.startswith("FLOAT"), type_
    assert share == pytest.approx(1 / 3_000_000)


@pytest.mark.parametrize("aggregate_at_source", [False, True])
def test_a_table_with_a_collated_column_compares_its_text_as_duckdb(
    snowflake: Snowflake,
    *,
    aggregate_at_source: bool,
) -> None:
    """A column `COLLATE 'en-ci'` (`'ok' = 'OK'` there) gives DuckDB's values, with and without aggregate_at_source.

    DESCRIBE TABLE tells its collation, so its checks comparing or counting text are computed on its fetched rows
    (https://github.com/ottogroup/koality/issues/963).
    """
    if not snowflake.results_schema:
        pytest.skip("Set KOALITY_SNOWFLAKE_RESULTS_SCHEMA to a schema the user may create tables in.")
    table = f"{snowflake.results_schema}.KOALITY_LIVE_CI_{uuid.uuid4().hex.upper()}"
    checks = [
        {"check_type": "CountCheck", "check_column": "*", "filters": {"open": {"column": "STATUS", "value": "ok"}}},
        {"check_type": "DistinctRatioCheck", "check_column": "STATUS"},
        {"check_type": "CountCheck", "check_column": "STATUS", "distinct": True},
        {"check_type": "ValueSetCheck", "check_column": "STATUS", "direction": "values_in_set", "value_set": ["ok"]},
        {"check_type": "RangeRatioCheck", "check_column": "STATUS", "min_value": "a", "max_value": "z"},
        {"check_type": "RegexMatchCheck", "check_column": "STATUS", "regex_to_match": "^o"},
    ]
    config = Config.model_validate(
        {
            "name": "snowflake-live-collation",
            "extensions": [{"name": "snowflake", "repository": "community"}],
            "database_setup": snowflake.database_setup,
            "database_accessor": "sf",
            "defaults": {
                "table": table,
                "aggregate_at_source": aggregate_at_source,
                "monitor_only": True,
                "filters": {"day": {"column": "D", "value": "2024-01-10", "type": "date"}},
            },
            "check_bundles": [{"name": "ci", "checks": checks}],
        },
    )
    executor = CheckExecutor(config)
    executor.backend.query(f"CREATE TABLE {table} (D DATE, STATUS VARCHAR COLLATE 'en-ci')")
    try:
        executor.backend.query(
            f"INSERT INTO {table} VALUES ('2024-01-10', 'ok'), ('2024-01-10', 'OK'), ('2024-01-10', 'Ok'), "  # noqa: S608
            "('2024-01-10', 'no')",
        )
        # Snowflake's own comparison, by the collation
        ((matched,),) = executor.backend.query(f"SELECT COUNT(*) FROM {table} WHERE STATUS = 'ok'").fetchall()  # noqa: S608
        assert matched == 3

        results = executor.run()

        assert not executor.check_errored, results
        assert [result["VALUE"] for result in results] == pytest.approx([1, 1, 4, 0.25, 0.5, 0.25])
        assert executor.backend._collated_columns(table) == {"status"}  # noqa: SLF001
    finally:
        executor.backend.query(f"DROP TABLE IF EXISTS {table}")
