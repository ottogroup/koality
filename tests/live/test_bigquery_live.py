# Copyright (c) 2026 koality maintainers
"""Opt-in live tests against a real BigQuery project.

Skipped by default. Enable by setting KOALITY_BIGQUERY_LIVE=1 (see
tests/live/conftest.py and CONTRIBUTING.md for required environment
variables and authentication setup).
"""

import time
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


def test_the_tables_of_a_real_dataset_are_listed(
    duckdb_bigquery_client: duckdb.DuckDBPyConnection,
    bigquery_project: str,
    bigquery_table_ref: tuple[str, str],
) -> None:
    """From the dataset's INFORMATION_SCHEMA.TABLES, also with its project; a missing dataset is BigQuery's error.

    https://github.com/ottogroup/koality/issues/761.
    """
    dataset, table = bigquery_table_ref
    backend = BigQueryBackend(duckdb_bigquery_client, "bq", None)
    pattern = f"{dataset}.{table[:3]}*"

    assert f"{dataset}.{table}" in backend.tables([pattern])
    assert f"{bigquery_project}.{dataset}.{table}" in backend.tables([f"{bigquery_project}.{pattern}"])
    assert backend.tables([f"{dataset}.koality_no_such_table*"]) == []
    with pytest.raises(duckdb.Error):
        backend.tables(["koality_no_such_dataset.*"])


def test_explain_estimates_the_bytes_of_a_real_query(
    duckdb_bigquery_client: duckdb.DuckDBPyConnection,
    bigquery_table_ref: tuple[str, str],
    bigquery_column: str,
) -> None:
    """A dry run says the bytes a query would process, billed at least 10 MiB.

    https://github.com/ottogroup/koality/issues/405
    """
    dataset, table = bigquery_table_ref
    backend = BigQueryBackend(duckdb_bigquery_client, "bq", None)

    plan, processed = backend.plan_estimate(f"SELECT {bigquery_column} FROM `{dataset}.{table}`")  # noqa: S608

    assert plan.startswith("BigQuery dry run: ")
    assert isinstance(processed, int)
    assert processed >= 0
    assert BigQueryBackend.min_billed_bytes == 10 * 2**20


def test_a_query_over_bq_query_timeout_ms_raises_and_isnt_retried(
    duckdb_bigquery_client: duckdb.DuckDBPyConnection,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A read that BigQuery doesn't complete in `bq_query_timeout_ms` fails the read, as an error not retried.

    So a stuck or queued job ends the run with an error instead of hanging it
    (https://github.com/ottogroup/koality/issues/374). The query reads no table, so it processes no bytes.
    """
    client = duckdb_bigquery_client
    client.execute("SET bq_query_timeout_ms = 1000")
    backend = BigQueryBackend(client, "bq", None)
    # Seconds of work: a count over a cross join of generated arrays; CURRENT_TIMESTAMP() keeps BigQuery from
    # answering from its cache, which the job the timeout doesn't cancel fills
    slow = (
        "SELECT COUNT(*) AS n, CURRENT_TIMESTAMP() AS started_at FROM UNNEST(GENERATE_ARRAY(1, 100000)) AS a "
        "CROSS JOIN UNNEST(GENERATE_ARRAY(1, 100000)) AS b"
    )
    started = time.monotonic()

    try:
        with caplog.at_level("WARNING", logger="koality.backends.bigquery"), pytest.raises(duckdb.Error) as raised:
            backend.query(slow)
    finally:
        # The extension keeps the setting for the whole process, also for other connections (e.g. the next tests')
        client.execute("SET bq_query_timeout_ms = 0")

    # Not before the timeout, so not another error
    assert 1 <= time.monotonic() - started < 60, raised.value
    assert "retrying" not in caplog.text, raised.value
