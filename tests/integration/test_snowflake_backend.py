# Copyright (c) 2026 koality maintainers
"""A run through the Snowflake backend, with DuckDB standing in for Snowflake behind `snowflake_query`.

https://github.com/ottogroup/koality/issues/448: there's no Snowflake emulator, so a table macro named
`snowflake_query` runs the SQL in DuckDB, with macros for the Snowflake functions the backend uses. That checks
the backend's way through the executor (the secret, the staged results, aggregates at the source), not Snowflake's
SQL; `tests/live_snowflake/` does that against a real account.
"""

import dataclasses
from pathlib import Path
from typing import Any

import duckdb
import pytest
from click.testing import CliRunner

from koality.backends import SnowflakeBackend
from koality.cli import cli
from koality.exceptions import DatabaseError
from koality.executor import CheckExecutor
from koality.models import Config, DatabaseProvider
from koality.utils import identify_database_provider

pytestmark = pytest.mark.integration

CHECKS = [
    {"check_type": "NullRatioCheck", "check_column": "amount", "upper_threshold": 0.5},
    {"check_type": "RegexMatchCheck", "check_column": "sku", "regex_to_match": "^[A-Z][0-9]$", "lower_threshold": 1},
    {"check_type": "DuplicateCheck", "check_columns": ["sku", "amount"], "upper_threshold": 0},
    {"check_type": "ValuesInSetCheck", "check_column": "shop", "value_set": ["x"], "lower_threshold": 0.5},
    {"check_type": "CountCheck", "check_column": "*", "lower_threshold": 1},
]


@pytest.fixture
def client() -> duckdb.DuckDBPyConnection:
    """Return a connection whose `snowflake_query` runs the SQL in DuckDB, which holds the table `orders`."""
    client = duckdb.connect()
    client.execute("ATTACH ':memory:' AS sf")
    client.execute(
        "CREATE TABLE orders AS SELECT * FROM (VALUES "
        "(DATE '2024-01-10', 'A1', NULL, 'x'), (DATE '2024-01-10', 'B2', 3, 'y'), (DATE '2024-01-10', 'B2', 3, 'y'), "
        "(DATE '2024-01-10', 'b-3', NULL, 'x'), (DATE '2024-01-09', 'C', 1, 'z')) t(d, sku, amount, shop)",
    )
    # DuckDB's `query` runs only a SELECT: an EXPLAIN (the backend's `plan`) binds its query and gives no rows
    client.execute(
        "CREATE MACRO snowflake_query(sql, profile) AS TABLE SELECT * FROM query("
        "CASE WHEN starts_with(sql, 'EXPLAIN USING TEXT ') "
        "THEN 'SELECT 1 AS plan FROM (' || sql[20:] || chr(10) || ') LIMIT 0' ELSE sql END)",
    )
    client.execute("CREATE MACRO TO_VARCHAR(x) AS CAST(x AS VARCHAR)")
    client.execute("CREATE MACRO REGEXP_INSTR(v, p) AS CASE WHEN regexp_matches(v, p) THEN 1 ELSE 0 END")
    return client


def _run(
    client: duckdb.DuckDBPyConnection,
    day: str = "2024-01-10",
    backend: type[SnowflakeBackend] = SnowflakeBackend,
    **defaults: Any,  # noqa: ANN401
) -> CheckExecutor:
    config = Config.model_validate(
        {
            "name": "sf",
            "database_setup": "",
            "database_accessor": "sf",
            "defaults": {
                "table": "orders",
                "filters": {"day": {"column": "d", "value": day, "type": "date"}},
                **defaults,
            },
            "check_bundles": [{"name": "orders", "checks": CHECKS}],
        },
    )
    executor = CheckExecutor(config, duckdb_client=client)
    provider = identify_database_provider(client, "sf")
    # As DuckDB lists a database attached with ATTACH '' AS sf (TYPE snowflake, SECRET my_secret, READ_ONLY)
    provider.type = "snowflake"
    provider.options = {"secret": "my_secret"}
    executor.backend = backend(client, "sf", provider)
    executor.run()
    return executor


def test_checks_run_on_rows_fetched_through_snowflake_query(client: duckdb.DuckDBPyConnection) -> None:
    """The fetch query runs once in the source, and the checks run on its staged result."""
    executor = _run(client)

    assert not executor.check_errored, executor.result_dicts
    assert [(result["METRIC_NAME"], result["VALUE"]) for result in executor.result_dicts] == [
        ("amount_null_ratio", 0.5),
        ("sku_regex_match_ratio", 0.75),
        ("sku_amount_duplicates", 1.0),
        ("shop_values_in_set_ratio", 0.5),
        ("row_count", 4.0),
    ]


def test_aggregates_computed_at_the_source_equal_those_of_fetched_rows(client: duckdb.DuckDBPyConnection) -> None:
    """With aggregate_at_source, each value comes from one aggregate query sent through `snowflake_query`.

    But a composite key's duplicates, counted on fetched rows (https://github.com/ottogroup/koality/issues/753).
    """
    fetched = [result["VALUE"] for result in _run(client).result_dicts]

    executor = _run(client, aggregate_at_source=True)

    assert not executor.check_errored, executor.result_dicts
    assert [result["VALUE"] for result in executor.result_dicts] == pytest.approx(fetched)
    assert [check.aggregate_table is not None for check in executor.checks] == [True, True, False, True, True]


def test_result_accessor_keeps_results_keys_and_history_in_another_database(
    client: duckdb.DuckDBPyConnection,
) -> None:
    """With result_accessor, results and keys go to that database, and adaptive thresholds read their history there.

    Nothing is written to Snowflake (whose stand-in runs SQL in the `memory` database), so a read-only role suffices
    (https://github.com/ottogroup/koality/issues/561).
    """
    client.execute("ATTACH ':memory:' AS results")
    tables = {"result_accessor": "results", "result_table": "main.dqm_results", "keys_table": "main.dqm_keys"}
    _run(client, day="2024-01-09", **tables)
    # A second day of history: the first's row count, a day earlier
    client.execute(
        "INSERT INTO results.main.dqm_results SELECT * REPLACE (DATE '2024-01-08' AS \"DATE\") "
        "FROM results.main.dqm_results WHERE \"METRIC_NAME\" = 'row_count'",
    )

    executor = _run(
        client,
        adaptive_thresholds={"method": "pct_change", "window_days": 2},
        diagnostics={"key_columns": ["sku"]},
        **tables,
    )

    assert not executor.check_errored, executor.result_dicts
    # The mean of the 1 row on each of the two days before, ± 50%
    (count,) = [result for result in executor.result_dicts if result["METRIC_NAME"] == "row_count"]
    assert (count["UPPER_THRESHOLD"], count["RESULT"]) == (1.5, "FAIL")
    assert client.execute(
        "SELECT count(*) FROM results.main.dqm_results WHERE \"DATE\" = DATE '2024-01-10'",
    ).fetchone() == (len(CHECKS),)
    assert client.execute("SELECT count(*) FROM results.main.dqm_keys").fetchone()[0] > 0
    written = client.execute(
        "SELECT database_name, table_name FROM duckdb_tables() WHERE table_name LIKE 'dqm%' ORDER BY ALL",
    ).fetchall()
    assert written == [("results", "dqm_keys"), ("results", "dqm_results")]


def test_result_accessor_not_attached_stops_the_run_before_the_checks(client: duckdb.DuckDBPyConnection) -> None:
    """A result_accessor that isn't attached is a config error, found before the checks query the source."""
    queries: list[str] = []

    class Recording(SnowflakeBackend):
        def query(self, sql: str) -> duckdb.DuckDBPyRelation:
            queries.append(sql)
            return super().query(sql)

    with pytest.raises(
        DatabaseError,
        match="result_accessor: Database accessor 'results' isn't an attached database; attached databases: sf\\.",
    ):
        _run(client, backend=Recording, result_accessor="results", result_table="main.dqm_results")
    assert queries == []


def test_init_proposes_checks_of_the_tables_of_a_pattern(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """`koality init --tables` lists the tables through `snowflake_query` and profiles each.

    https://github.com/ottogroup/koality/issues/761.
    """
    setup = (
        'ATTACH \':memory:\' AS sf; CREATE SCHEMA "SALES"; CREATE VIEW "SALES"."V" AS SELECT 1 AS x; '
        'CREATE TABLE "SALES"."ORDERS" AS SELECT i AS "ID" FROM range(5) t(i); '
        'CREATE TABLE "SALES"."my orders" AS SELECT i AS "ID" FROM range(5) t(i); '
        'CREATE TABLE "SALES"."TMP" AS SELECT 1 AS x; CREATE TABLE other AS SELECT 1 AS x; '
        "CREATE MACRO snowflake_query(sql, profile) AS TABLE SELECT * FROM query(sql)"
    )

    def provider(client: duckdb.DuckDBPyConnection, accessor: str) -> DatabaseProvider:
        real = identify_database_provider(client, accessor)
        return dataclasses.replace(real, type="snowflake", options={"secret": "my_secret"})

    for module in ("init", "executor"):
        monkeypatch.setattr(f"koality.{module}.identify_database_provider", provider)
    output = tmp_path / "checks.yaml"
    arguments = ["--tables", "sales.*", "--exclude", "*.tmp", "--database_setup", setup, "--database_accessor", "sf"]

    result = CliRunner().invoke(cli, ["init", *arguments, "--output", str(output)])

    assert result.exit_code == 0, result.output
    bundles = Config.from_yaml(output.read_text()).check_bundles
    assert {bundle.name: bundle.checks[0].table for bundle in bundles} == {
        "ORDERS": "SALES.ORDERS",
        "my_orders": 'SALES."my orders"',
    }
