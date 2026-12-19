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
    """Return a connection whose `snowflake_query` runs the SQL in DuckDB, which holds the table `orders`."""
    client = duckdb.connect()
    # As koality's own connection
    client.execute("SET TimeZone = 'UTC'")
    client.execute("ATTACH ':memory:' AS sf")
    client.execute(
        "CREATE TABLE orders AS SELECT * FROM (VALUES "
        "(DATE '2024-01-10', 'A1', NULL, 'x'), (DATE '2024-01-10', 'B2', 3, 'y'), (DATE '2024-01-10', 'B2', 3, 'y'), "
        "(DATE '2024-01-10', 'b-3', NULL, 'x'), (DATE '2024-01-09', 'C', 1, 'z')) t(d, sku, amount, shop)",
    )
    # Five instants in the session's time zone below: two on 2024-01-10 UTC, three on 2024-01-10 there, one on both
    client.execute(
        "CREATE TABLE events AS SELECT ts::TIMESTAMPTZ AS ts, id FROM (VALUES ('2024-01-09 16:30:00-08', 'a'), "
        "('2024-01-10 15:30:00-08', 'b'), ('2024-01-10 16:30:00-08', 'c'), ('2024-01-09 15:30:00-08', 'd'), "
        "('2024-01-10 23:00:00-08', 'e')) t(ts, id)",
    )
    # What Snowflake's INFORMATION_SCHEMA.COLUMNS has
    client.execute(
        "CREATE VIEW snowflake_columns AS SELECT table_schema, upper(table_name) AS table_name, "
        "upper(column_name) AS column_name, ordinal_position, CASE data_type WHEN 'VARCHAR' THEN 'TEXT' "
        "WHEN 'TIMESTAMP WITH TIME ZONE' THEN 'TIMESTAMP_LTZ' WHEN 'INTEGER' THEN 'NUMBER' ELSE data_type END "
        "AS data_type FROM information_schema.columns",
    )
    # And Snowflake's DESCRIBE TABLE, whose type has the column's collation (a test's rows of snowflake_collations)
    client.execute("CREATE TABLE snowflake_collations (table_name VARCHAR, column_name VARCHAR, spec VARCHAR)")
    client.execute(
        "CREATE VIEW snowflake_describe AS SELECT upper(c.table_name) AS table_name, upper(c.column_name) AS name, "
        "CASE c.data_type WHEN 'VARCHAR' THEN 'VARCHAR(16777216)' WHEN 'INTEGER' THEN 'NUMBER(38,0)' "
        "WHEN 'TIMESTAMP WITH TIME ZONE' THEN 'TIMESTAMP_LTZ(9)' ELSE c.data_type END "
        "|| coalesce(' COLLATE ''' || s.spec || '''', '') AS type, c.ordinal_position "
        "FROM information_schema.columns c LEFT JOIN snowflake_collations s "
        "ON upper(c.table_name) = upper(s.table_name) AND upper(c.column_name) = upper(s.column_name)",
    )
    # DuckDB's `query` runs only a SELECT: an EXPLAIN (the backend's `plan`) binds its query and gives no rows. A
    # TIMESTAMP_LTZ's day is the session's, by default America/Los_Angeles
    client.execute(
        "CREATE MACRO snowflake_query(sql, profile) AS TABLE SELECT * FROM query(replace(replace(replace(replace("
        "replace(CASE WHEN starts_with(sql, 'EXPLAIN USING TEXT ') "
        "THEN 'SELECT 1 AS plan FROM (' || sql[20:] || chr(10) || ') LIMIT 0' "
        "WHEN starts_with(sql, 'DESCRIBE TABLE ') THEN 'SELECT name, type FROM snowflake_describe "
        "WHERE table_name = upper(''' || sql[16:] || ''') ORDER BY ordinal_position' ELSE sql END, "
        # Snowflake's escaped quote in a text, as DuckDB writes it (no other escape)
        r"'\''', ''''''), "
        "'INFORMATION_SCHEMA.COLUMNS', 'snowflake_columns'), "
        "'CAST(ts AS DATE)', 'CAST(timezone(''America/Los_Angeles'', ts) AS DATE)'), "
        # A keyword in DuckDB, so no macro's name
        "'COLLATE(', 'without_collation('), "
        "'TRY_CAST(ts AS TIMESTAMP_TZ)', 'text_timestamp_tz(ts)'))",
    )
    client.execute(
        "CREATE MACRO CONVERT_TIMEZONE(tz, ts) AS timezone(tz, ts), "
        "(source, tz, ts) AS timezone(tz, timezone(source, ts))",
    )
    # Of a text without an offset in the session's time zone
    client.execute(
        "CREATE MACRO text_timestamp_tz(x) AS CASE WHEN regexp_matches(x, ':[0-9.]+([+-][0-9:]+|Z)$') "
        "THEN TRY_CAST(x AS TIMESTAMPTZ) ELSE timezone('America/Los_Angeles', TRY_CAST(x AS TIMESTAMP)) END",
    )
    client.execute("CREATE MACRO without_collation(x, collation) AS x")
    client.execute("CREATE TYPE TIMESTAMP_NTZ AS TIMESTAMP")
    client.execute("CREATE MACRO TO_VARCHAR(x) AS CAST(x AS VARCHAR)")
    client.execute("CREATE MACRO REGEXP_INSTR(v, p) AS CASE WHEN regexp_matches(v, p) THEN 1 ELSE 0 END")
    return client


def _run(
    client: duckdb.DuckDBPyConnection,
    day: str = "2024-01-10",
    backend: type[SnowflakeBackend] = SnowflakeBackend,
    checks: list[dict[str, Any]] = CHECKS,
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
            "check_bundles": [{"name": "orders", "checks": checks}],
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


def test_a_check_of_a_division_is_computed_on_fetched_rows(client: duckdb.DuckDBPyConnection) -> None:
    """Snowflake divides to 6 decimals: with aggregate_at_source too (https://github.com/ottogroup/koality/issues/883)."""
    checks = [
        {"check_type": "AverageCheck", "check_column": "amount / 3", "lower_threshold": 0},
        {"check_type": "AverageCheck", "check_column": "amount", "lower_threshold": 0},
    ]
    fetched = [result["VALUE"] for result in _run(client, checks=checks).result_dicts]

    executor = _run(client, checks=checks, aggregate_at_source=True)

    assert [result["VALUE"] for result in executor.result_dicts] == pytest.approx(fetched)
    assert [check.aggregate_table is not None for check in executor.checks] == [False, True]


class _Transferred(SnowflakeBackend):
    """Its results' texts without the stand-in's collation, as they arrive from Snowflake."""

    def query(self, sql: str) -> duckdb.DuckDBPyRelation:
        relation = super().query(sql)
        for name, type_ in zip(relation.columns, relation.types, strict=True):
            if str(type_) == "VARCHAR":
                self.duckdb_client.execute(
                    f'ALTER TABLE "temp".main.{self.RESULT_TABLE} ALTER "{name}" TYPE VARCHAR',
                )
        return self.duckdb_client.query(f'SELECT * FROM "temp".main.{self.RESULT_TABLE}')  # noqa: S608


COLLATED_CHECKS = [
    {"check_type": "CountCheck", "check_column": "*", "filters": {"open": {"column": "status", "value": "ok"}}},
    {"check_type": "DistinctRatioCheck", "check_column": "status"},
    {"check_type": "CountCheck", "check_column": "status", "distinct": True},
    {"check_type": "DuplicateCheck", "check_column": "status"},
    {"check_type": "ValueSetCheck", "check_column": "status", "direction": "values_in_set", "value_set": ["ok"]},
    {"check_type": "RangeRatioCheck", "check_column": "status", "min_value": "a", "max_value": "z"},
    {
        "check_type": "CountCheck",
        "check_column": "*",
        "filters": {"status": {"column": "status", "type": "identifier", "each": True, "value": "*"}},
    },
]


@pytest.mark.parametrize("collation", ["en-ci", None])
def test_a_table_with_a_collated_column_compares_its_text_in_duckdb(
    client: duckdb.DuckDBPyConnection,
    collation: str | None,
) -> None:
    """Snowflake compares, groups and counts a collated column's text by it, `'ok'` and `'OK'` as one value.

    So with aggregate_at_source, a check comparing or counting text on a table with such a column (by DESCRIBE TABLE)
    is computed on its fetched rows (https://github.com/ottogroup/koality/issues/963). The stand-in's column compares
    case-insensitively too (NOCASE): without the collation in DESCRIBE TABLE, the values computed there are its.
    """
    client.execute(
        "CREATE TABLE tickets (d DATE, status VARCHAR COLLATE NOCASE); INSERT INTO tickets VALUES "
        "('2024-01-10', 'ok'), ('2024-01-10', 'OK'), ('2024-01-10', 'Ok'), ('2024-01-10', 'no')",
    )
    if collation is not None:
        client.execute("INSERT INTO snowflake_collations VALUES ('tickets', 'status', ?)", [collation])
    checks = [{**check, "table": "tickets", "monitor_only": True} for check in COLLATED_CHECKS]

    executor = _run(client, backend=_Transferred, checks=checks, aggregate_at_source=True)

    assert not executor.check_errored, executor.result_dicts
    values = [(result["METRIC_NAME"], result["IDENTIFIER"], result["VALUE"]) for result in executor.result_dicts]
    fetched = [
        ("row_count", "ALL", 1.0),
        ("status_distinct_ratio", "ALL", 1.0),
        ("status_distinct_count", "ALL", 4.0),
        ("status_duplicates", "ALL", 0.0),
        ("status_values_in_set_ratio", "ALL", 0.25),
        ("status_range_ratio", "ALL", 0.5),
        *(("row_count", f"status={value}", 1.0) for value in ("OK", "Ok", "no", "ok")),
    ]
    if collation is None:
        # The stand-in's own collation, as Snowflake's computes them
        assert values != fetched
        assert all(check.aggregate_table is not None for check in executor.checks)
    else:
        assert sorted(values) == sorted(fetched)
        assert all(check.aggregate_table is None for check in executor.checks)


def test_an_expression_s_column_of_a_case_sensitive_name_is_fetched_quoted(client: duckdb.DuckDBPyConnection) -> None:
    """A column created quoted (`"MyCol"`, `"lower"`) in a filter's or a check column's expression is fetched so.

    Snowflake would read it unquoted as `MYCOL` (https://github.com/ottogroup/koality/issues/972); the stand-in's
    INFORMATION_SCHEMA keeps their case, as Snowflake's does, and its other names upper-cased. One created unquoted
    (`ORDER`), which an expression quotes as DuckDB needs a keyword quoted (`"order"`), is fetched as stored.
    """
    client.execute(
        "CREATE TABLE cased AS SELECT * FROM (VALUES (DATE '2024-01-10', 1, 'a', 0), (DATE '2024-01-10', 2, NULL, 0), "
        "(DATE '2024-01-10', 3, 'c', 0), (DATE '2024-01-09', 4, NULL, 0)) t(d, \"MyCol\", \"lower\", \"order\")",
    )
    client.execute(
        "CREATE OR REPLACE VIEW snowflake_columns AS SELECT table_schema, upper(table_name) AS table_name, "
        "CASE WHEN column_name IN ('MyCol', 'lower') THEN column_name ELSE upper(column_name) END AS column_name, "
        "ordinal_position, CASE data_type WHEN 'VARCHAR' THEN 'TEXT' WHEN 'INTEGER' THEN 'NUMBER' ELSE data_type END "
        "AS data_type FROM information_schema.columns",
    )
    checks = [
        {
            "check_type": "CountCheck",
            "check_column": "*",
            "filters": {
                "big": {"column": 'CAST("MyCol" AS DOUBLE)', "value": 2, "operator": ">="},
                "ordered": {"column": 'CAST("order" AS DOUBLE)', "value": 0, "operator": ">="},
            },
        },
        {"check_type": "NullRatioCheck", "check_column": 'UPPER("lower")'},
    ]
    sent: list[str] = []

    class _Recorded(SnowflakeBackend):
        def query(self, sql: str) -> duckdb.DuckDBPyRelation:
            sent.append(sql)
            return super().query(sql)

    executor = _run(client, backend=_Recorded, checks=checks, table="cased", monitor_only=True)

    assert not executor.check_errored, executor.result_dicts
    assert [result["VALUE"] for result in executor.result_dicts] == [2.0, 1 / 3]
    (fetch,) = [sql for sql in sent if "FROM cased" in sql]
    assert 'SELECT "MyCol", "lower", "ORDER", d' in fetch


def test_a_reconciliation_side_s_rows_are_fetched_with_only_the_columns_it_reads(
    client: duckdb.DuckDBPyConnection,
) -> None:
    """Its aggregate's and filters' columns, not all of them (https://github.com/ottogroup/koality/issues/968).

    Each as Snowflake stores it, also one the aggregate quotes in another case; the values are those of all columns.
    """
    rows = (
        "('2024-01-10', 'ok', 1, 'a'), ('2024-01-10', 'OK', 2, 'b'), ('2024-01-10', 'Ok', 3, 'c'), "
        "('2024-01-10', 'no', 4, 'd'), ('2024-01-09', 'no', 5, 'e')"
    )
    client.execute(
        "CREATE TABLE tickets (d DATE, status VARCHAR COLLATE NOCASE, amount INTEGER, note VARCHAR); "  # noqa: S608
        f"INSERT INTO tickets VALUES {rows}; ATTACH ':memory:' AS loc; "
        "CREATE TABLE loc.tickets AS SELECT d::DATE AS d, status, amount, note "
        f"FROM (VALUES {rows}) v(d, status, amount, note)",
    )
    client.execute("INSERT INTO snowflake_collations VALUES ('tickets', 'status', 'en-ci')")
    aggregates = {
        "distinct_status": ("COUNT(DISTINCT status)", "SELECT d, STATUS FROM"),
        # As Snowflake stores them, which DuckDB binds on the fetched rows ignoring case
        "ok_amount": ("""SUM(CASE WHEN "status" = 'ok' THEN "amount" ELSE 0 END)""", "SELECT AMOUNT, d, STATUS FROM"),
        "unknown": ("COUNT(DISTINCT status) + (SELECT 0)", "SELECT * FROM"),
    }
    checks = [
        {
            "check_type": "ReconciliationCheck",
            "left_table": "tickets",
            "right_table": "tickets",
            "right_accessor": "sf",
            "name": name,
            "aggregate": aggregate,
            "difference": "absolute",
            "filters": {"day": {"column": "d", "value": "2024-01-10", "type": "date"}},
            "monitor_only": True,
        }
        for name, (aggregate, _) in aggregates.items()
    ]
    config = Config.model_validate(
        {
            "name": "sf",
            "database_setup": "",
            "database_accessor": "loc",
            "defaults": {},
            "check_bundles": [{"name": "tickets", "checks": checks}],
        },
    )
    executor = CheckExecutor(config, duckdb_client=client)
    provider = identify_database_provider(client, "sf")
    provider.type = "snowflake"
    provider.options = {"secret": "my_secret"}
    snowflake = _Transferred(client, "sf", provider)
    sent: list[str] = []
    original = snowflake.query
    snowflake.query = lambda sql: sent.append(sql) or original(sql)  # ty: ignore[invalid-assignment]
    executor._accessor_backends["sf"] = snowflake  # noqa: SLF001

    executor.run()

    assert not executor.check_errored, executor.result_dicts
    assert {result["METRIC_NAME"]: result["VALUE"] for result in executor.result_dicts} == dict.fromkeys(
        aggregates,
        0.0,
    )
    fetches = [sql.lstrip() for sql in sent if sql.lstrip().startswith("SELECT") and "INFORMATION_SCHEMA" not in sql]
    assert [sql[: len(selected)] for sql, (_, selected) in zip(fetches, aggregates.values(), strict=True)] == [
        selected for _, selected in aggregates.values()
    ]


@pytest.mark.parametrize("collation", ["en-ci", None])
def test_a_reconciliation_side_reading_a_collated_column_is_computed_in_duckdb(
    client: duckdb.DuckDBPyConnection,
    collation: str | None,
) -> None:
    """A side in Snowflake whose aggregate reads a collated column: 4 distinct values of 'ok', 'OK', 'Ok', 'no'.

    Its rows are fetched and DuckDB computes it; `SUM(amount)` is still computed in Snowflake
    (https://github.com/ottogroup/koality/issues/966). Without the collation in DESCRIBE TABLE (the control), the
    stand-in's case-insensitive values are those the side gets.
    """
    rows = "('2024-01-10', 'ok', 1), ('2024-01-10', 'OK', 2), ('2024-01-10', 'Ok', 3), ('2024-01-10', 'no', 4)"
    client.execute(
        "CREATE TABLE tickets (d DATE, status VARCHAR COLLATE NOCASE, amount INTEGER); "  # noqa: S608
        f"INSERT INTO tickets VALUES {rows}; ATTACH ':memory:' AS loc; "
        f"CREATE TABLE loc.tickets AS SELECT d::DATE AS d, status, amount FROM (VALUES {rows}) v(d, status, amount)",
    )
    if collation is not None:
        client.execute("INSERT INTO snowflake_collations VALUES ('tickets', 'status', ?)", [collation])
    aggregates = {
        "distinct_status": "COUNT(DISTINCT status)",
        "ok_status": "SUM(CASE WHEN status = 'ok' THEN 1 ELSE 0 END)",
        "amount": "SUM(amount)",
    }
    checks = [
        {
            "check_type": "ReconciliationCheck",
            "left_table": "tickets",
            "right_table": "tickets",
            "right_accessor": "sf",
            "name": name,
            "aggregate": aggregate,
            "difference": "absolute",
            "filters": {"day": {"column": "d", "value": "2024-01-10", "type": "date"}},
            "monitor_only": True,
        }
        for name, aggregate in aggregates.items()
    ]
    config = Config.model_validate(
        {
            "name": "sf",
            "database_setup": "",
            "database_accessor": "loc",
            "defaults": {},
            "check_bundles": [{"name": "tickets", "checks": checks}],
        },
    )
    executor = CheckExecutor(config, duckdb_client=client)
    provider = identify_database_provider(client, "sf")
    provider.type = "snowflake"
    provider.options = {"secret": "my_secret"}
    snowflake = _Transferred(client, "sf", provider)
    sent: list[str] = []
    original = snowflake.query
    snowflake.query = lambda sql: sent.append(sql) or original(sql)  # ty: ignore[invalid-assignment]
    executor._accessor_backends["sf"] = snowflake  # noqa: SLF001

    executor.run()

    assert not executor.check_errored, executor.result_dicts
    values = {result["METRIC_NAME"]: result["VALUE"] for result in executor.result_dicts}
    # Not the lookups of its types and columns
    aggregated = [
        "koality_rows" in sql for sql in sent if not sql.startswith("DESCRIBE") and "INFORMATION_SCHEMA" not in sql
    ]
    if collation is None:
        # 2 and 3 in the stand-in, by its collation
        assert values == {"distinct_status": -2.0, "ok_status": 2.0, "amount": 0.0}
        assert aggregated == [True, True, True]
    else:
        assert values == dict.fromkeys(aggregates, 0.0)
        assert aggregated == [False, False, True]


def test_the_latest_value_of_a_division_is_computed_on_fetched_rows(
    client: duckdb.DuckDBPyConnection,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A FreshnessCheck's maximum of it isn't Snowflake's, which divides to 6 decimals.

    Its rows up to the day are fetched, bounded by the date filter's column, and DuckDB computes the latest value
    (https://github.com/ottogroup/koality/issues/912); without a date filter all rows, with a warning.
    """
    client.execute(
        "CREATE TABLE loads AS SELECT * FROM (VALUES (DATE '2024-01-10', 1704888000000), "
        "(DATE '2024-01-09', 1704801600000), (DATE '2024-01-11', 1704974400000)) t(d, ms)",
    )
    queries: list[str] = []

    class Recording(SnowflakeBackend):
        def query(self, sql: str) -> duckdb.DuckDBPyRelation:
            queries.append(sql)
            return super().query(sql)

    check = {"check_type": "FreshnessCheck", "check_column": "to_timestamp(ms / 1000)", "unit": "hours"}
    executor = _run(client, backend=Recording, checks=[{**check, "table": "loads", "upper_threshold": 24}])

    # From 2024-01-10 12:00 UTC to the day's end
    assert [result["VALUE"] for result in executor.result_dicts] == [12]
    (fetch,) = [sql for sql in queries if "loads" in sql and not sql.startswith("DESCRIBE TABLE ")]
    assert "MAX(" not in fetch
    assert "/" not in fetch
    assert "on all its rows" not in caplog.text

    executor = _run(client, checks=[{**check, "table": "loads", "drop_filters": ["day"], "monitor_only": True}])

    assert not executor.check_errored, executor.result_dicts
    assert "The latest to_timestamp(ms / 1000) of loads is computed in DuckDB on all its rows" in caplog.text


def test_a_text_with_an_escaped_quote_is_read_as_snowflake_reads_it(client: duckdb.DuckDBPyConnection) -> None:
    r"""`payload['it\'s']` is a key, which Snowflake computes as DuckDB (https://github.com/ottogroup/koality/issues/932).

    Read as DuckDB reads it, its text would end at the backslash, and the rest look like an array's index: the check
    would be computed in DuckDB, which can't parse it.
    """
    client.execute(
        "CREATE TABLE tags AS SELECT * FROM (VALUES (DATE '2024-01-10', MAP {'it''s': 1}), "
        "(DATE '2024-01-10', MAP {'it''s': NULL}), (DATE '2024-01-10', MAP {'it''s': 1})) t(d, payload)",
    )
    column = r"payload['it\'s']"
    checks = [
        {"check_type": "NullRatioCheck", "check_column": column, "upper_threshold": 1},
        {
            "check_type": "CountCheck",
            "check_column": "*",
            "lower_threshold": 0,
            "filters": {"tag": {"column": column, "value": 1}},
        },
    ]

    executor = _run(client, checks=[{**check, "table": "tags"} for check in checks], aggregate_at_source=True)

    assert [result["VALUE"] for result in executor.result_dicts] == pytest.approx([1 / 3, 2])
    assert [check.aggregate_table is not None for check in executor.checks] == [True, True]


def test_a_text_with_a_backslash_is_computed_on_fetched_rows(client: duckdb.DuckDBPyConnection) -> None:
    r"""`'\\d'` is `\d` in Snowflake, `\\d` in DuckDB: with aggregate_at_source too, a check of it and a filter on it.

    Computed in DuckDB on the fetched rows, without the expression in the fetch, whose text the stand-in reads as
    DuckDB does (https://github.com/ottogroup/koality/issues/938).
    """
    queries: list[str] = []

    class Recording(SnowflakeBackend):
        def query(self, sql: str) -> duckdb.DuckDBPyRelation:
            queries.append(sql)
            return super().query(sql)

    column = r"LENGTH(CONCAT(sku, '\\d'))"
    checks = [
        {"check_type": "AverageCheck", "check_column": column, "lower_threshold": 0},
        {
            "check_type": "CountCheck",
            "check_column": "*",
            "lower_threshold": 0,
            "filters": {"len": {"column": column, "value": 5}},
        },
    ]

    executor = _run(client, backend=Recording, checks=checks, aggregate_at_source=True)

    assert not executor.check_errored, executor.result_dicts
    # A1, B2, B2 and b-3, each with three characters more
    assert [result["VALUE"] for result in executor.result_dicts] == pytest.approx([5.25, 3])
    assert [check.aggregate_table for check in executor.checks] == [None, None]
    assert queries
    assert not any("\\" in sql for sql in queries), queries


@pytest.mark.parametrize("aggregate_at_source", [False, True])
@pytest.mark.parametrize(("zone", "values"), [("UTC", [2, 1, 30, 2]), ("America/Los_Angeles", [3, 1 / 3, 30, 1])])
def test_a_timestamp_with_a_time_zone_belongs_to_its_day_in_duckdb(
    client: duckdb.DuckDBPyConnection,
    zone: str,
    values: list[float],
    *,
    aggregate_at_source: bool,
) -> None:
    """In UTC the day's two rows, not the one (fetched) or three (computed there) of the session's TIMEZONE.

    And those of another time zone the DuckDB session has.

    https://github.com/ottogroup/koality/issues/574
    """
    client.execute(f"SET TimeZone = '{zone}'")
    checks = [
        {"check_type": "CountCheck", "check_column": "*"},
        {"check_type": "RegexMatchCheck", "check_column": "id", "regex_to_match": "[ab]"},
        {"check_type": "FreshnessCheck", "check_column": "ts", "unit": "minutes"},
        {"check_type": "DateGapCheck", "window_days": 3, "min_rows": 2},
    ]

    executor = _run(
        client,
        checks=checks,
        table="events",
        filters={"day": {"column": "ts", "value": "2024-01-10", "type": "date"}},
        aggregate_at_source=aggregate_at_source,
        monitor_only=True,
    )

    assert not executor.check_errored, executor.result_dicts
    assert [check.aggregate_table is not None for check in executor.checks[:2]] == [aggregate_at_source] * 2
    # The latest by the end of the UTC day is at 23:30 UTC; 2024-01-08 has no rows and 2024-01-09 one (in UTC)
    assert [result["VALUE"] for result in executor.result_dicts] == pytest.approx(values)


@pytest.mark.parametrize("aggregate_at_source", [False, True])
def test_a_pattern_of_a_column_that_is_not_text_is_an_error(
    client: duckdb.DuckDBPyConnection,
    *,
    aggregate_at_source: bool,
) -> None:
    """Also with aggregate_at_source, where Snowflake would match the date's text.

    https://github.com/ottogroup/koality/issues/615
    """
    # As Snowflake coerces it
    client.execute(
        "CREATE OR REPLACE MACRO REGEXP_INSTR(v, p) AS "
        "CASE WHEN regexp_matches(CAST(v AS VARCHAR), p) THEN 1 ELSE 0 END",
    )
    checks = [{"check_type": "RegexMatchCheck", "check_column": "d", "regex_to_match": "^2024", "lower_threshold": 1}]

    executor = _run(client, checks=checks, aggregate_at_source=aggregate_at_source)

    (result,) = executor.result_dicts
    assert result["RESULT"] == "ERROR"
    assert "cast: VARCHAR" in str(executor.checks[0].message)


@pytest.mark.parametrize(
    ("latest", "minutes", "zone"),
    [
        # Without an offset: UTC, not the session's time zone, in which it would be 2024-01-11 04:00 UTC
        ("2024-01-10 20:00:00", 240, "UTC"),
        # As DuckDB's cast, in its session's time zone if it has another
        ("2024-01-10 20:00:00", 300, "Europe/Berlin"),
        # By its UTC day, not the one in its offset
        ("2024-01-11 01:00:00+02:00", 60, "UTC"),
        ("2024-01-11T01:30:00.5+0200", 30 - 0.5 / 60, "UTC"),
        ("2024-01-10 23:00:00Z", 60, "Europe/Berlin"),
        # 2024-01-11 in UTC, so not a row of the day
        ("2024-01-10 23:30:00-02:00", 1440, "UTC"),
    ],
)
def test_a_freshness_check_s_cast_reads_text_in_utc(
    client: duckdb.DuckDBPyConnection,
    latest: str,
    minutes: float,
    zone: str,
) -> None:
    """Whatever Snowflake's session's TIMEZONE, as DuckDB reads it (https://github.com/ottogroup/koality/issues/830)."""
    client.execute("CREATE TABLE texts AS SELECT unnest(['2024-01-10 00:00:00', ?]) AS ts", [latest])
    checks = [
        {"check_type": "FreshnessCheck", "check_column": "ts", "unit": "minutes", "cast": type_}
        for type_ in ("TIMESTAMPTZ", "TIMESTAMPTZ_NS")
    ]
    client.execute(f"SET TimeZone = '{zone}'")

    executor = _run(
        client,
        checks=checks,
        table="texts",
        filters={"day": {"column": "ts", "value": "2024-01-10", "type": "date"}},
        monitor_only=True,
    )

    assert not executor.check_errored, executor.result_dicts
    assert [result["VALUE"] for result in executor.result_dicts] == pytest.approx([minutes] * 2)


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
