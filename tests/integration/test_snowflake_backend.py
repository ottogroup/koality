# Copyright (c) 2026 koality maintainers
"""A run through the Snowflake backend, with DuckDB standing in for Snowflake behind `snowflake_query`.

https://github.com/ottogroup/koality/issues/448: there's no Snowflake emulator, so a table macro named
`snowflake_query` runs the SQL in DuckDB, with macros for the Snowflake functions the backend uses. That checks
the backend's way through the executor (the secret, the staged results, aggregates at the source), not Snowflake's
SQL; `tests/live_snowflake/` does that against a real account.
"""

from typing import Any

import duckdb
import pytest

from koality.backends import SnowflakeBackend
from koality.executor import CheckExecutor
from koality.models import Config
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
    client.execute("CREATE MACRO snowflake_query(sql, profile) AS TABLE SELECT * FROM query(sql)")
    client.execute("CREATE MACRO REGEXP_INSTR(v, p) AS CASE WHEN regexp_matches(v, p) THEN 1 ELSE 0 END")
    client.execute(
        "CREATE MACRO OBJECT_CONSTRUCT_KEEP_NULL(k1, v1, k2, v2) AS json_object(k1::VARCHAR, v1, k2::VARCHAR, v2)",
    )
    return client


def _run(client: duckdb.DuckDBPyConnection, **defaults: Any) -> CheckExecutor:  # noqa: ANN401
    config = Config.model_validate(
        {
            "name": "sf",
            "database_setup": "",
            "database_accessor": "sf",
            "defaults": {
                "table": "orders",
                "filters": {"day": {"column": "d", "value": "2024-01-10", "type": "date"}},
                **defaults,
            },
            "check_bundles": [{"name": "orders", "checks": CHECKS}],
        },
    )
    executor = CheckExecutor(config, duckdb_client=client)
    provider = identify_database_provider(client, "sf")
    # As DuckDB lists a database attached with ATTACH '' AS sf (TYPE snowflake, SECRET my_secret, READ_ONLY)
    provider.type = "snowflake"
    provider.options = {"secret": "my_secret"}  # ty: ignore[invalid-assignment]
    executor.backend = SnowflakeBackend(client, "sf", provider)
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
    """With aggregate_at_source, each value comes from one aggregate query sent through `snowflake_query`."""
    fetched = [result["VALUE"] for result in _run(client).result_dicts]

    executor = _run(client, aggregate_at_source=True)

    assert not executor.check_errored, executor.result_dicts
    assert [result["VALUE"] for result in executor.result_dicts] == pytest.approx(fetched)
    assert all(check.aggregate_table is not None for check in executor.checks)
