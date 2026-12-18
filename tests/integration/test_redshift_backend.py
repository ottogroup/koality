# Copyright (c) 2026 koality maintainers
"""A run through the Redshift backend, with DuckDB standing in for Redshift behind `redshift_query`.

https://github.com/ottogroup/koality/issues/567: there's no Redshift emulator, so a table macro named `redshift_query`
runs the SQL in DuckDB (which has Redshift's CHR, `||` and CURRENT_SCHEMA()), and a view stands in for SVV_ALL_COLUMNS.
That checks the backend's way through the executor (the handle, the staged results, the literals, aggregates fetched
as rows, source queries), not Redshift's SQL; `tests/live_redshift/` does that against a real Redshift. DuckDB's
`query` table function runs only a SELECT, so writes are checked in `tests/unit/test_redshift_backend.py`.
"""

import dataclasses
import datetime as dt
from pathlib import Path
from typing import Any

import duckdb
import pytest
from click.testing import CliRunner

from koality.backends import RedshiftBackend
from koality.cli import cli
from koality.executor import CheckExecutor
from koality.models import Config, DatabaseProvider
from koality.utils import identify_database_provider

pytestmark = pytest.mark.integration

CHECKS = [
    {"check_type": "NullRatioCheck", "check_column": "amount", "upper_threshold": 0.5},
    {"check_type": "RegexMatchCheck", "check_column": "sku", "regex_to_match": "^[A-Z][0-9]?$", "lower_threshold": 1},
    {"check_type": "DuplicateCheck", "check_columns": ["sku", "amount"], "upper_threshold": 0},
    {
        "check_type": "ValueSetCheck",
        "direction": "values_in_set",
        "check_column": "shop",
        "value_set": ["x"],
        "lower_threshold": 0.5,
    },
    {"check_type": "CountCheck", "check_column": "*", "lower_threshold": 1},
]


@pytest.fixture
def client() -> duckdb.DuckDBPyConnection:
    """Return a connection whose `redshift_query` runs the SQL in DuckDB, which holds the table `orders`."""
    client = duckdb.connect()
    client.execute("ATTACH ':memory:' AS rs")
    client.execute(
        "CREATE TABLE orders AS SELECT * FROM (VALUES "
        "(DATE '2024-01-10', 'A1', NULL, 'x'), (DATE '2024-01-10', 'B2', 3, 'y'), (DATE '2024-01-10', 'B2', 3, 'y'), "
        "(DATE '2024-01-10', 'b-3', NULL, 'x?\\'), (DATE '2024-01-09', 'C', 1, 'z')) t(d, sku, amount, shop)",
    )
    # DuckDB's `query` runs only a SELECT: an EXPLAIN (the backend's `plan`) binds its query and gives no rows
    client.execute(
        "CREATE MACRO redshift_query(handle, sql) AS TABLE SELECT * FROM query("
        "CASE WHEN starts_with(sql, 'EXPLAIN ') "
        "THEN 'SELECT 1 AS plan FROM (' || sql[9:] || chr(10) || ') LIMIT 0' ELSE sql END)",
    )
    client.execute(
        "CREATE VIEW svv_all_columns AS SELECT table_catalog AS database_name, table_schema AS schema_name, "
        "table_name, column_name, ordinal_position, data_type FROM information_schema.columns",
    )
    return client


def _executor(
    client: duckdb.DuckDBPyConnection,
    checks: list[dict] = CHECKS,
    **defaults: Any,  # noqa: ANN401
) -> CheckExecutor:
    config = Config.model_validate(
        {
            "name": "rs",
            "database_setup": "",
            "database_accessor": "rs",
            "defaults": {
                "table": "orders",
                "filters": {"day": {"column": "d", "value": "2024-01-10", "type": "date"}},
                **defaults,
            },
            "check_bundles": [{"name": "orders", "checks": checks}],
        },
    )
    executor = CheckExecutor(config, duckdb_client=client, send_alerts=False)
    provider = identify_database_provider(client, "rs")
    # As DuckDB lists a handle attached with ATTACH '' AS rs (TYPE redshift, ...)
    provider.type = "redshift"
    executor.backend = RedshiftBackend(client, "rs", provider)
    return executor


def test_checks_run_on_rows_fetched_through_redshift_query(client: duckdb.DuckDBPyConnection) -> None:
    """The fetch query runs once in the source, and the checks run on its staged result."""
    executor = _executor(client)
    executor.run()

    assert not executor.check_errored, executor.result_dicts
    assert [(result["METRIC_NAME"], result["VALUE"]) for result in executor.result_dicts] == [
        ("amount_null_ratio", 0.5),
        ("sku_regex_match_ratio", 0.75),
        ("sku_amount_duplicates", 1.0),
        ("shop_values_in_set_ratio", 0.25),
        ("row_count", 4.0),
    ]


def test_aggregate_at_source_fetches_the_rows(client: duckdb.DuckDBPyConnection) -> None:
    """Redshift computes no aggregate (its AVG keeps a DECIMAL's scale), so the values are those of fetched rows."""
    fetched = _executor(client)
    fetched.run()

    executor = _executor(client, aggregate_at_source=True)
    executor.run()

    assert [result["VALUE"] for result in executor.result_dicts] == [result["VALUE"] for result in fetched.result_dicts]
    assert all(check.aggregate_table is None for check in executor.checks)


def test_a_filter_value_with_a_question_mark_and_a_backslash(client: duckdb.DuckDBPyConnection) -> None:
    """Written with CHR(63) and CHR(92), which the extension's driver doesn't take for a parameter marker."""
    executor = _executor(
        client,
        [{"check_type": "CountCheck", "check_column": "*", "lower_threshold": 1}],
        filters={
            "day": {"column": "d", "value": "2024-01-10", "type": "date"},
            "shop": {"column": "shop", "value": "x?\\", "type": "identifier"},
        },
    )
    executor.run()

    assert [result["VALUE"] for result in executor.result_dicts] == [1.0]


def test_a_filter_on_a_text_with_a_backslash_is_applied_in_duckdb(client: duckdb.DuckDBPyConnection) -> None:
    r"""`'\\'` is one backslash in Redshift, two in DuckDB: the filter isn't sent, DuckDB applies it to fetched rows.

    The stand-in reads the text as DuckDB does, so that it's not sent is what's checked
    (https://github.com/ottogroup/koality/issues/949).
    """
    queries: list[str] = []

    class Recording(RedshiftBackend):
        def query(self, sql: str) -> duckdb.DuckDBPyRelation:
            queries.append(sql)
            return super().query(sql)

    executor = _executor(
        client,
        [{"check_type": "CountCheck", "check_column": "*", "lower_threshold": 1}],
        filters={
            "day": {"column": "d", "value": "2024-01-10", "type": "date"},
            "length": {"column": r"LENGTH(CONCAT(sku, '\\'))", "value": 4},
        },
    )
    executor.backend = Recording(client, "rs", executor.backend.database_provider)
    executor.run()

    assert not executor.check_errored, executor.result_dicts
    # A1, B2 and B2, each with DuckDB's two backslashes
    assert [result["VALUE"] for result in executor.result_dicts] == [3.0]
    assert queries
    assert not any("\\" in sql for sql in queries), queries


def test_a_reconciliation_side_s_rows_are_fetched_with_only_the_columns_it_reads(
    client: duckdb.DuckDBPyConnection,
) -> None:
    """Its aggregate's and filters' columns, not all of them (https://github.com/ottogroup/koality/issues/968).

    Redshift computes no aggregate, so a side there is computed in DuckDB on its fetched rows; the values are those of
    all columns, `*` if the aggregate's can't be told.
    """
    client.execute("ATTACH ':memory:' AS loc; CREATE TABLE loc.orders AS SELECT * FROM orders")
    aggregates = {
        "amount": ("SUM(amount)", "SELECT amount, d FROM"),
        "skus": ('COUNT(DISTINCT "SKU")', "SELECT d, sku FROM"),
        "rows": ("COUNT(*)", "SELECT d FROM"),
        "unknown": ("SUM(amount) + (SELECT 0)", "SELECT * FROM"),
    }
    checks = [
        {
            "check_type": "ReconciliationCheck",
            "left_table": "orders",
            "right_table": "orders",
            "right_accessor": "rs",
            "name": name,
            "aggregate": aggregate,
            "difference": "absolute",
            "monitor_only": True,
        }
        for name, (aggregate, _) in aggregates.items()
    ]
    config = Config.model_validate(
        {
            "name": "rs",
            "database_setup": "",
            "database_accessor": "loc",
            "defaults": {"filters": {"day": {"column": "d", "value": "2024-01-10", "type": "date"}}},
            "check_bundles": [{"name": "orders", "checks": checks}],
        },
    )
    executor = CheckExecutor(config, duckdb_client=client, send_alerts=False)
    provider = identify_database_provider(client, "rs")
    provider.type = "redshift"
    redshift = RedshiftBackend(client, "rs", provider)
    sent: list[str] = []
    original = redshift.query
    redshift.query = lambda sql: sent.append(sql) or original(sql)  # ty: ignore[invalid-assignment]
    executor._accessor_backends["rs"] = redshift  # noqa: SLF001

    executor.run()

    assert not executor.check_errored, executor.result_dicts
    assert {result["METRIC_NAME"]: result["VALUE"] for result in executor.result_dicts} == dict.fromkeys(
        aggregates,
        0.0,
    )
    # Not the lookups of its columns and schema
    fetches = [sql.lstrip() for sql in sent if " FROM orders " in sql]
    assert [sql[: len(selected)] for sql, (_, selected) in zip(fetches, aggregates.values(), strict=True)] == [
        selected for _, selected in aggregates.values()
    ]


def test_source_queries_run_in_redshift(client: duckdb.DuckDBPyConnection) -> None:
    """A FreshnessCheck's latest value, a DateGapCheck's rows per day, a SchemaCheck's types from SVV_ALL_COLUMNS."""
    executor = _executor(
        client,
        [
            {"check_type": "FreshnessCheck", "check_column": "d", "unit": "days", "upper_threshold": 1},
            {"check_type": "DateGapCheck", "window_days": 3, "upper_threshold": 0},
            {"check_type": "SchemaCheck", "expected": {"sku": "VARCHAR", "amount": "INTEGER"}, "upper_threshold": 0},
        ],
    )
    executor.run()

    assert [(result["RESULT"], result["VALUE"]) for result in executor.result_dicts] == [
        # The end of the date filter's day is a day after its latest date
        ("SUCCESS", 1.0),
        # 2024-01-08 has no rows
        ("FAIL", 1.0),
        ("SUCCESS", 0.0),
    ]
    assert executor.find_missing_columns() == []


def test_adaptive_thresholds_read_their_history_through_redshift(client: duckdb.DuckDBPyConnection) -> None:
    """From result_table, as the backend writes it."""
    client.execute(
        'CREATE TABLE dqm_results ("DATE" DATE, "METRIC_NAME" VARCHAR, "TABLE" VARCHAR, "IDENTIFIER" VARCHAR, '
        '"COLUMN" VARCHAR, "VALUE" DOUBLE, "LOWER_THRESHOLD" DOUBLE, "UPPER_THRESHOLD" DOUBLE, "RESULT" VARCHAR, '
        '"INSERT_TIMESTAMP" TIMESTAMP)',
    )
    for day in (dt.date(2024, 1, 8), dt.date(2024, 1, 9)):
        client.execute(
            "INSERT INTO dqm_results VALUES (?, 'row_count', 'orders', 'ALL', '*', 1, 0, NULL, 'SUCCESS', ?)",
            [day, dt.datetime(2024, 1, 10)],  # noqa: DTZ001
        )
    executor = _executor(
        client,
        [{"check_type": "CountCheck", "check_column": "*", "lower_threshold": 0}],
        adaptive_thresholds={"method": "pct_change", "window_days": 2},
        result_table="dqm_results",
    )
    executor.backend.write_results = lambda *_: "dqm_results"  # ty: ignore[invalid-assignment]

    executor.run()

    assert [(result["UPPER_THRESHOLD"], result["RESULT"]) for result in executor.result_dicts] == [(1.5, "FAIL")]


def test_init_proposes_checks_of_the_tables_of_a_pattern(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """`koality init --tables` lists the tables through `redshift_query` and profiles each.

    https://github.com/ottogroup/koality/issues/761.
    """
    setup = (
        "ATTACH ':memory:' AS rs; CREATE SCHEMA sales; CREATE VIEW sales.v AS SELECT 1 AS x; "
        "CREATE TABLE sales.orders AS SELECT i AS id FROM range(5) t(i); "
        'CREATE TABLE sales."open" AS SELECT i AS id FROM range(5) t(i); '
        "CREATE TABLE sales.tmp AS SELECT 1 AS x; CREATE TABLE other AS SELECT 1 AS x; "
        "CREATE VIEW svv_redshift_tables AS SELECT table_catalog AS database_name, table_schema AS schema_name, "
        "table_name, IF(table_type = 'VIEW', 'VIEW', 'TABLE') AS table_type FROM information_schema.tables; "
        "CREATE VIEW svv_all_columns AS SELECT table_catalog AS database_name, table_schema AS schema_name, "
        "table_name, column_name, ordinal_position, data_type FROM information_schema.columns; "
        "CREATE MACRO redshift_query(handle, sql) AS TABLE SELECT * FROM query(sql)"
    )

    def provider(client: duckdb.DuckDBPyConnection, accessor: str) -> DatabaseProvider:
        return dataclasses.replace(identify_database_provider(client, accessor), type="redshift")

    for module in ("init", "executor"):
        monkeypatch.setattr(f"koality.{module}.identify_database_provider", provider)
    output = tmp_path / "checks.yaml"
    arguments = ["--tables", "SALES.*", "--exclude", "*.tmp", "--database_setup", setup, "--database_accessor", "rs"]

    result = CliRunner().invoke(cli, ["init", *arguments, "--output", str(output)])

    assert result.exit_code == 0, result.output
    bundles = Config.from_yaml(output.read_text()).check_bundles
    assert {bundle.name: bundle.checks[0].table for bundle in bundles} == {
        "open": 'sales."open"',
        "orders": "sales.orders",
    }
