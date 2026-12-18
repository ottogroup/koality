# Copyright (c) 2026 koality maintainers
"""Integration tests: values with quotes, backslashes and unicode must not break the generated SQL."""

import duckdb
import pytest

from koality.backends import BigQueryBackend
from koality.checks import IqrOutlierCheck
from koality.executor import CheckExecutor
from koality.models import Config, DatabaseProvider
from koality.utils import sql_literal

pytestmark = pytest.mark.integration

TRICKY_SHOPS = ["O'Brien", "back\\slash", "Zoë ✓", "NOWHERE"]
ROWS_PER_SHOP_AND_DAY = 3


def _setup(catalog: str) -> str:
    shops = ", ".join(sql_literal(shop) for shop in TRICKY_SHOPS)
    prefix = f"{catalog}.main." if catalog else ""
    attach = f"ATTACH ':memory:' AS {catalog};" if catalog else ""
    return f"""
        {attach}
        CREATE TABLE {prefix}orders AS
        SELECT DATE '2024-01-01' - CAST(day AS INTEGER) AS d, shop, shop || ' item' AS name,
               CAST(i + day AS DOUBLE) AS amount, i AS id
        FROM (SELECT unnest([{shops}]) AS shop), range(4) days(day), range({ROWS_PER_SHOP_AND_DAY}) items(i);
    """  # noqa: S608


def _config(shop: str, accessor: str) -> Config:
    filters = {
        "d": {"column": "d", "value": "2024-01-01", "type": "date"},
        "shop": {"column": "shop", "value": shop, "type": "identifier"},
    }
    checks = [
        {"check_type": "CountCheck", "check_column": "*", "lower_threshold": 1},
        {"check_type": "NullRatioCheck", "check_column": "name", "upper_threshold": 0},
        {"check_type": "DuplicateCheck", "check_column": "id", "upper_threshold": 0},
        {"check_type": "AverageCheck", "check_column": "amount", "lower_threshold": 0},
        {"check_type": "MaxCheck", "check_column": "amount", "lower_threshold": 0},
        {"check_type": "MinCheck", "check_column": "amount", "lower_threshold": 0},
        {"check_type": "OccurrenceCheck", "check_column": "id", "max_or_min": "max", "upper_threshold": 1},
        {"check_type": "RegexMatchCheck", "check_column": "name", "regex_to_match": "^O'Brien", "lower_threshold": 0},
        {
            "check_type": "ValueSetCheck",
            "direction": "values_in_set",
            "check_column": "shop",
            "value_set": [shop, "x'y"],
            "lower_threshold": 1,
        },
        {
            "check_type": "RollingValuesInSetCheck",
            "check_column": "shop",
            "value_set": [shop, "x'y"],
            "lower_threshold": 1,
        },
        {"check_type": "RelCountChangeCheck", "check_column": "id", "rolling_days": 2, "upper_threshold": 0.5},
        {
            "check_type": "IqrOutlierCheck",
            "check_column": "amount",
            "interval_days": 3,
            "how": "both",
            "iqr_factor": 1.5,
            "min_history": 1,
        },
        {
            "check_type": "MatchRateCheck",
            "left_table": "orders",
            "right_table": "orders",
            "check_column": "id",
            "join_columns": ["id"],
            "lower_threshold": 1,
        },
    ]
    return Config.model_validate(
        {
            "name": "sql-literals",
            "database_setup": "",
            "database_accessor": accessor,
            "defaults": {"filters": filters},
            "check_bundles": [{"name": "orders", "defaults": {"table": "orders"}, "checks": checks}],
        },
    )


@pytest.mark.parametrize("accessor", ["", "warehouse"], ids=["in-memory", "attached"])
@pytest.mark.parametrize("shop", TRICKY_SHOPS)
def test_tricky_filter_values_for_every_check_type(shop: str, accessor: str) -> None:
    """Every check type runs without SQL errors and filters exactly on a value with quotes, backslashes or unicode."""
    conn = duckdb.connect()
    conn.execute(_setup(accessor))

    executor = CheckExecutor(_config(shop, accessor), duckdb_client=conn)
    results = {result["METRIC_NAME"]: result for result in executor.run()}

    assert not executor.check_errored, [check.message for check in executor.checks if check.status == "ERROR"]
    assert results["row_count"]["VALUE"] == ROWS_PER_SHOP_AND_DAY
    assert results["shop_values_in_set_ratio"]["VALUE"] == 1.0
    assert results["shop_rolling_values_in_set_ratio"]["VALUE"] == 1.0
    assert results["name_regex_match_ratio"]["VALUE"] == (1.0 if shop == "O'Brien" else 0.0)
    assert results["id_matchrate"]["VALUE"] == 1.0
    assert results["id_count_change"]["VALUE"] == 0.0
    assert results["row_count"]["IDENTIFIER"] == f"shop={shop}"


def test_table_name_with_quote(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """A table name with a quote works in the data-exists query, which names the table in a string literal."""
    duckdb_client.execute("""CREATE TABLE "o'rders" AS SELECT 1 AS id""")
    config = Config.model_validate(
        {
            "name": "quoted-table",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {},
            "check_bundles": [
                {
                    "name": "b",
                    "checks": [
                        {"check_type": "CountCheck", "table": "o'rders", "check_column": "*", "lower_threshold": 1},
                    ],
                },
            ],
        },
    )

    results = CheckExecutor(config, duckdb_client=duckdb_client).run()

    assert results[0]["VALUE"] == 1


def test_bigquery_fetch_uses_bigquery_escaping(monkeypatch: pytest.MonkeyPatch) -> None:
    """Filter values in the fetch query sent to BigQuery use BigQuery's backslash escaping."""
    executor = CheckExecutor(_config("O'Brien", ""))
    executor.config.database_accessor = "bq"
    executor.database_provider = DatabaseProvider(
        database_name="bq",
        database_oid=1,
        path="",
        comment=None,
        tags={},
        internal=False,
        type="bigquery",
        readonly=False,
        encrypted=False,
        cipher=None,
    )
    queries: list[str] = []

    def fake_query(backend: BigQueryBackend, sql: str) -> duckdb.DuckDBPyRelation:
        queries.append(sql)
        return backend.duckdb_client.query("SELECT 1 WHERE FALSE")

    monkeypatch.setattr(BigQueryBackend, "query", fake_query)
    executor.fetch_data_into_memory({"orders": {"columns": {"shop"}, "filters": {_shop_filter_key("O'Brien")}}})

    assert r"shop = 'O\'Brien'" in queries[0]
    assert "O''Brien" not in queries[0]


def _shop_filter_key(shop: str) -> frozenset:
    config = {"column": "shop", "value": shop, "operator": "=", "type": "identifier"}
    return frozenset((("shop", frozenset(config.items())),))


def test_iqr_outlier_check_with_naming_only_identifier(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """A naming-only identifier filter (no column, no value) adds no dangling AND to the IQR query."""
    duckdb_client.execute(
        "CREATE TABLE orders AS SELECT DATE '2024-01-01' - CAST(i % 4 AS INTEGER) AS d, CAST(i AS DOUBLE) AS amount "
        "FROM range(12) t(i)",
    )
    check = IqrOutlierCheck(
        database_accessor="",
        database_provider=None,
        table="orders",
        check_column="amount",
        interval_days=3,
        how="both",
        iqr_factor=1.5,
        min_history=1,
        filters={
            "d": {"column": "d", "value": "2024-01-01", "type": "date"},
            "shop": {"type": "identifier", "value": None},
        },
    )

    assert check(duckdb_client)["RESULT"] != "ERROR"
