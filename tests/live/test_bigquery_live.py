# Copyright (c) 2026 koality maintainers
"""Opt-in live tests against a real BigQuery project.

Skipped by default. Enable by setting KOALITY_BIGQUERY_LIVE=1 (see
tests/live/conftest.py and CONTRIBUTING.md for required environment
variables and authentication setup).
"""

from textwrap import dedent

import duckdb
import pytest

from koality.backends import BigQueryBackend
from koality.exceptions import DatabaseError
from koality.executor import CheckExecutor
from koality.models import Config

pytestmark = pytest.mark.bigquery_live


def test_attach_lists_tables(duckdb_bigquery_client: duckdb.DuckDBPyConnection) -> None:
    """Authenticate and attach to the configured BigQuery project."""
    rows = duckdb_bigquery_client.query(
        "SELECT * FROM duckdb_databases() WHERE database_name = 'bq'",
    ).fetchall()
    assert len(rows) == 1


def test_null_ratio_check_runs_against_real_table(
    bigquery_project: str,
    bigquery_table_ref: tuple[str, str],
    bigquery_column: str,
    bigquery_secret_setup_sql: str,
) -> None:
    """Run a real koality check end-to-end against a live BigQuery table."""
    dataset, table = bigquery_table_ref
    config = Config.model_validate(
        {
            "name": "bigquery-live-smoke-test",
            # Declared rather than installed in database_setup (test_bigquery_persist_live keeps INSTALL/LOAD)
            "extensions": [{"name": "bigquery", "repository": "community"}],
            "database_setup": dedent(
                f"""
                {bigquery_secret_setup_sql}
                ATTACH 'project={bigquery_project}' AS bq (TYPE bigquery, READ_ONLY);
                """,
            ),
            "database_accessor": "bq",
            "defaults": {},
            "check_bundles": [
                {
                    "name": "bigquery-live-bundle",
                    "checks": [
                        {
                            "check_type": "NullRatioCheck",
                            "table": f"{dataset}.{table}",
                            "check_column": bigquery_column,
                            "upper_threshold": 1.0,
                            "monitor_only": True,
                        },
                    ],
                },
            ],
        },
    )

    results = CheckExecutor(config).run()

    assert len(results) == 1


def test_backend_columns_of_real_table(
    duckdb_bigquery_client: duckdb.DuckDBPyConnection,
    bigquery_table_ref: tuple[str, str],
    bigquery_column: str,
) -> None:
    """BigQueryBackend.columns reads a real table's columns from INFORMATION_SCHEMA, and fails for a missing one."""
    dataset, table = bigquery_table_ref
    backend = BigQueryBackend(duckdb_bigquery_client, "bq", None)

    columns = backend.columns(f"{dataset}.{table}")

    assert bigquery_column.lower() in {column.lower() for column in columns}
    with pytest.raises(DatabaseError, match="not found in BigQuery"):
        backend.columns(f"{dataset}.koality_no_such_table")
