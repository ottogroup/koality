# Copyright (c) 2026 koality maintainers
"""Opt-in live tests against a real Databricks SQL warehouse (https://github.com/ottogroup/koality/issues/572).

Skipped unless KOALITY_DATABRICKS_LIVE=1 (see conftest.py); never run by CI. They check what can't be checked without
Databricks: that the community `databricks` extension installs and attaches a catalog, that koality's default backend
reads it (its fetch query's filters sent to the warehouse), that the values are the same with `aggregate_at_source`,
and that results are written to a table in the catalog and read back.
"""

import datetime as dt
import re
import uuid
import warnings
from typing import Any

import duckdb
import pytest

from koality.backends import DuckDBBackend
from koality.checks import SourceQueryCheck
from koality.executor import CheckExecutor, data_requirements, fetch_query
from koality.models import Config
from koality.utils import sql_literal
from tests.live_databricks.conftest import Databricks

pytestmark = pytest.mark.databricks_live


def _config(databricks: Databricks, **defaults: Any) -> Config:  # noqa: ANN401
    return Config.model_validate(
        {
            "name": "databricks-live",
            "extensions": [{"name": "databricks", "repository": "community"}],
            "database_setup": databricks.database_setup,
            "database_accessor": "dbx",
            "defaults": {
                "table": databricks.table,
                "filters": {"day": {"column": databricks.date_column, "value": databricks.date, "type": "date"}},
                **defaults,
            },
            "check_bundles": [
                {
                    "name": "live",
                    # Not compared with thresholds: the test table's values aren't known here
                    "defaults": {"monitor_only": True},
                    "checks": [
                        {"check_type": "CountCheck", "check_column": "*"},
                        {"check_type": "NullRatioCheck", "check_column": databricks.column},
                        {"check_type": "CountCheck", "check_column": databricks.column, "distinct": True},
                        {"check_type": "DuplicateCheck", "check_columns": [databricks.column, databricks.date_column]},
                        {"check_type": "FreshnessCheck", "check_column": databricks.date_column, "unit": "days"},
                    ],
                },
            ],
        },
    )


def test_checks_run_through_the_default_backend(databricks: Databricks) -> None:
    """The extension installs and attaches; the checks run on the rows of the day read from the warehouse."""
    executor = CheckExecutor(_config(databricks))

    results = executor.run()

    assert type(executor.backend) is DuckDBBackend
    assert not executor.check_errored, results
    assert [result["RESULT"] for result in results] == ["MONITOR_ONLY"] * 5


def test_the_date_filter_reaches_the_warehouse(databricks: Databricks) -> None:
    """On a DATE or TIMESTAMP_NTZ date column, the scan sends it: DuckDB's plan has no filter of its own above it."""
    executor = CheckExecutor(_config(databricks))
    executor.run()
    query = fetch_query(databricks.table, data_requirements(executor.checks)[databricks.table], executor.backend)

    plan = "\n".join(plan for _, plan in executor.duckdb_client.sql(f"EXPLAIN {query}").fetchall())

    # An operator's box is titled like "─ Filter ─"; the scan's pushed filters are a "Filters:" line in its box
    assert re.search(r"─\s*Filter\s*─", plan, re.IGNORECASE) is None, plan


def test_aggregates_at_source_equal_those_from_fetched_rows(databricks: Databricks) -> None:
    """Computed in DuckDB on the columns streamed from the warehouse (https://github.com/ottogroup/koality/issues/238)."""
    fetching = CheckExecutor(_config(databricks))
    fetched = fetching.run()
    executor = CheckExecutor(_config(databricks, aggregate_at_source=True))

    aggregated = executor.run()

    assert not fetching.check_errored, fetched
    assert not executor.check_errored, aggregated
    assert [result["VALUE"] for result in aggregated] == pytest.approx([result["VALUE"] for result in fetched])
    assert all(
        check.aggregate_table is not None for check in executor.checks if not isinstance(check, SourceQueryCheck)
    )


def test_results_are_written_to_the_catalog_and_read_back(databricks: Databricks) -> None:
    """result_table is created in the catalog through the warehouse, and its rows are what adaptive thresholds read."""
    if not databricks.results_schema:
        pytest.skip("Set KOALITY_DATABRICKS_RESULTS_SCHEMA to a schema the user may create tables in.")
    result_table = f"{databricks.results_schema}.koality_live_{uuid.uuid4().hex}"
    executor = CheckExecutor(_config(databricks, result_table=result_table))
    try:
        executor.run()
        day = dt.date.fromisoformat(databricks.date)

        history = executor.backend.read_results(
            result_table,
            "IDENTIFIER",
            ["row_count"],
            (day, day + dt.timedelta(days=1)),
        )

        assert [(row["DATE"], row["METRIC_NAME"]) for row in history] == [(day, "row_count")]
    finally:
        # databricks_execute(database, statement) runs it in the warehouse, in Databricks' SQL
        catalog = "`" + databricks.catalog.replace("`", "``") + "`"
        drop = f"DROP TABLE IF EXISTS {catalog}.{result_table}"
        try:
            executor.duckdb_client.execute(f"CALL databricks_execute('dbx', {sql_literal(drop)})")
        except duckdb.Error as e:
            # Not instead of the test's own failure
            warnings.warn(f"Could not drop {result_table}: {e}", stacklevel=1)


def test_columns_are_found(databricks: Databricks) -> None:
    """`validate --connect` finds the configured columns (information_schema is hidden: SELECT * ... LIMIT 0)."""
    executor = CheckExecutor(_config(databricks), writes_log=False)

    assert executor.find_missing_columns() == []
