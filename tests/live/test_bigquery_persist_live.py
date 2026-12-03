# Copyright (c) 2026 koality maintainers
"""Opt-in live tests for persisting results to a real BigQuery `result_table`.

Each test writes to its own uniquely named table in the test dataset and drops it afterwards.
Skipped unless KOALITY_BIGQUERY_LIVE=1 (see tests/live/conftest.py).
"""

import math
import uuid
from collections.abc import Iterator
from textwrap import dedent

import pytest

from koality.executor import CheckExecutor
from koality.models import Config

pytestmark = pytest.mark.bigquery_live


def _setup_sql(project: str, secret_sql: str) -> str:
    # Not READ_ONLY: results are written through BigQuery
    return dedent(
        f"""
        INSTALL bigquery FROM community;
        LOAD bigquery;
        {secret_sql}
        ATTACH 'project={project}' AS bq (TYPE bigquery);
        """,
    )


@pytest.fixture
def result_table(bigquery_table_ref: tuple[str, str]) -> str:
    """Return a unique `dataset.table` name for this test's results."""
    dataset, _ = bigquery_table_ref
    return f"{dataset}.koality_live_results_{uuid.uuid4().hex[:12]}"


@pytest.fixture
def executor(
    bigquery_project: str,
    bigquery_secret_setup_sql: str,
    result_table: str,
) -> Iterator[CheckExecutor]:
    """Return an executor writing to `result_table`; drop the table afterwards."""
    config = Config.model_validate(
        {
            "name": "bigquery-live-persist",
            "database_setup": _setup_sql(bigquery_project, bigquery_secret_setup_sql),
            "database_accessor": "bq",
            "defaults": {"result_table": result_table},
            "check_bundles": [],
        },
    )
    check_executor = CheckExecutor(config)
    try:
        yield check_executor
    finally:
        check_executor.duckdb_client.execute(f"CALL bigquery_execute('bq', 'DROP TABLE IF EXISTS `{result_table}`')")
        check_executor.duckdb_client.close()


def _read_back(check_executor: CheckExecutor, result_table: str) -> list[dict]:
    relation = check_executor.duckdb_client.sql(
        f"SELECT * FROM bigquery_query('bq', $q$SELECT * FROM `{result_table}` ORDER BY METRIC_NAME$q$)",  # noqa: S608
    )
    return [dict(zip(relation.columns, row, strict=True)) for row in relation.fetchall()]


def _result(**overrides: object) -> dict:
    return {
        "DATE": "2024-01-01",
        "METRIC_NAME": "row_count",
        "IDENTIFIER": "ALL",
        "TABLE": "orders",
        "COLUMN": "*",
        "VALUE": 5.0,
        "LOWER_THRESHOLD": -math.inf,
        "UPPER_THRESHOLD": math.inf,
        "RESULT": "SUCCESS",
    } | overrides


def test_persist_roundtrip(executor: CheckExecutor, result_table: str) -> None:
    """A plain result row with open thresholds is written and can be read back."""
    executor.result_dicts = [_result(VALUE=0.5, UPPER_THRESHOLD=1.0)]

    executor.load_to_database()

    rows = _read_back(executor, result_table)
    print("schema/rows:", rows)  # noqa: T201
    assert len(rows) == 1
    row = rows[0]
    assert (str(row["DATE"]), row["METRIC_NAME"], row["IDENTIFIER"], row["TABLE"], row["COLUMN"]) == (
        "2024-01-01",
        "row_count",
        "ALL",
        "orders",
        "*",
    )
    assert float(row["VALUE"]) == 0.5
    assert float(row["LOWER_THRESHOLD"]) == -math.inf
    assert float(row["UPPER_THRESHOLD"]) == 1.0
    assert row["RESULT"] == "SUCCESS"
    assert row["INSERT_TIMESTAMP"] is not None


def test_persist_quotes_and_nulls(executor: CheckExecutor, result_table: str) -> None:
    """Quotes and NULLs in result values are stored as-is."""
    executor.result_dicts = [_result(IDENTIFIER="shop=O'Brien", TABLE='weird"table', COLUMN=None, VALUE=None)]

    executor.load_to_database()

    rows = _read_back(executor, result_table)
    assert [(r["IDENTIFIER"], r["TABLE"], r["COLUMN"], r["VALUE"]) for r in rows] == [
        ("shop=O'Brien", 'weird"table', None, None),
    ]


def test_run_persists_results(
    bigquery_project: str,
    bigquery_table_ref: tuple[str, str],
    bigquery_column: str,
    bigquery_secret_setup_sql: str,
    result_table: str,
) -> None:
    """A full run against the live test table persists one result row."""
    dataset, table = bigquery_table_ref
    config = Config.model_validate(
        {
            "name": "bigquery-live-persist-run",
            "database_setup": _setup_sql(bigquery_project, bigquery_secret_setup_sql),
            "database_accessor": "bq",
            "defaults": {"result_table": result_table},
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
    check_executor = CheckExecutor(config)
    try:
        results = check_executor()
        rows = _read_back(check_executor, result_table)
        source_rows = check_executor.duckdb_client.sql(
            f"SELECT * FROM bigquery_query('bq', $q$SELECT COUNT(*) AS n FROM `{dataset}.{table}`$q$)",  # noqa: S608
        ).fetchall()[0][0]
        print("source rows:", source_rows, "results:", results)  # noqa: T201
    finally:
        check_executor.duckdb_client.execute(f"CALL bigquery_execute('bq', 'DROP TABLE IF EXISTS `{result_table}`')")
        check_executor.duckdb_client.close()

    assert len(rows) == 1
    assert rows[0]["METRIC_NAME"] == results[0]["METRIC_NAME"]
    # With data in the source table, the check must have computed its metric
    if source_rows:
        assert rows[0]["METRIC_NAME"] == f"{bigquery_column}_null_ratio"
