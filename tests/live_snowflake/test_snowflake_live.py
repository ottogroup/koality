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

import pytest

from koality.backends import SnowflakeBackend
from koality.executor import CheckExecutor
from koality.models import Config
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
