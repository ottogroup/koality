# Copyright (c) 2026 koality maintainers
"""The Snowflake backend's SQL, without Snowflake: what it sends through `snowflake_query`, and how it reads the answer.

https://github.com/ottogroup/koality/issues/448 (not tested against Snowflake yet)
"""

import datetime as dt
import math
import re

import duckdb
import pytest

from koality.backends import DuckDBBackend, SnowflakeBackend, backend_for, snowflake_literal
from koality.backends.snowflake import _TEXT_OFFSET
from koality.checks import ReconciliationCheck, RegexMatchCheck
from koality.exceptions import DatabaseError
from koality.executor import (
    aggregate_staging,
    create_checks,
    data_requirements,
    fetch_query,
    remote_fetch,
    source_aggregate,
    source_fetch,
)
from koality.init import same_tables_once
from koality.models import Config, DatabaseProvider

pytestmark = pytest.mark.unit

NOW = dt.datetime(2024, 1, 10, 12, 30, tzinfo=dt.UTC)
NOT_FOUND = "SQL compilation error:\nTable 'DQ.RESULTS' does not exist or not authorized."


def _provider(options: dict[str, str] | None = None) -> DatabaseProvider:
    return DatabaseProvider(
        database_name="sf",
        database_oid=1,
        path="myaccount.ANALYTICS",
        comment=None,
        tags={},
        internal=False,
        type="snowflake",
        readonly=True,
        encrypted=False,
        cipher=None,
        options={"secret": "my_secret"} if options is None else options,
    )


class _Recording(SnowflakeBackend):
    """Records the SQL sent to Snowflake; answers with `answer`'s rows, or raises the next of `errors`."""

    def __init__(
        self,
        answer: str = "SELECT 1 AS n WHERE FALSE",
        errors: list[str | duckdb.Error] | None = None,
        described: str | None = None,
    ) -> None:
        super().__init__(duckdb.connect(), "sf", _provider())
        # As koality's own connection
        self.duckdb_client.execute("SET TimeZone = 'UTC'")
        self.sent: list[str] = []
        self.answer = answer
        self.errors = errors or []
        # DESCRIBE TABLE's answer, else `answer`'s rows of INFORMATION_SCHEMA.COLUMNS as its (an error of others)
        self.described = described

    def query(self, sql: str) -> duckdb.DuckDBPyRelation:
        self.sent.append(sql)
        if self.errors:
            error = self.errors.pop(0)
            raise error if isinstance(error, duckdb.Error) else duckdb.Error(error)
        if sql.startswith("DESCRIBE TABLE "):
            described = self.described or f"SELECT column_name AS name, data_type AS type FROM ({self.answer})"  # noqa: S608
            return self.duckdb_client.query(described)
        return self.duckdb_client.query(self.answer)


def test_a_snowflake_catalog_gets_the_snowflake_backend() -> None:
    """By the attached database's type, as the community `snowflake` extension attaches it."""
    client = duckdb.connect()

    assert type(backend_for(client, "sf", _provider())) is SnowflakeBackend
    assert type(backend_for(client, "src", None)) is DuckDBBackend


@pytest.mark.parametrize("options", [{"secret": "my_secret"}, {"SECRET": "my_secret"}])
def test_the_secret_is_the_one_the_database_was_attached_with(options: dict[str, str]) -> None:
    """`snowflake_query` takes a secret's name, which `duckdb_databases().options` keeps from the ATTACH."""
    assert SnowflakeBackend(duckdb.connect(), "sf", _provider(options)).secret == "my_secret"  # noqa: S105


def test_a_database_attached_without_a_secret_is_refused_with_how_to_attach_it() -> None:
    """Attached with a connection string, there's no secret to pass to `snowflake_query`."""
    backend = SnowflakeBackend(duckdb.connect(), "sf", _provider({}))

    with pytest.raises(DatabaseError, match=r"must be attached with a secret, e\.g\. ATTACH '' AS sf"):
        backend.query("SELECT 1")


def test_query_sends_the_sql_through_snowflake_query_with_the_secret() -> None:
    """The SQL and secret reach `snowflake_query` as DuckDB literals; a stand-in macro returns what it got."""
    client = duckdb.connect()
    client.execute("CREATE MACRO snowflake_query(sql, profile) AS TABLE SELECT sql, profile")
    backend = SnowflakeBackend(client, "sf", _provider())

    relation = backend.query("SELECT 'O''Brien' AS name")

    assert relation.fetchall() == [("SELECT 'O''Brien' AS name", "my_secret")]


def test_plan_sends_snowflake_s_explain_through_snowflake_query() -> None:
    """EXPLAIN USING TEXT compiles the query without running it; its rows are the plan's text.

    For `koality validate --connect` and `koality explain --connect` (https://github.com/ottogroup/koality/issues/650).
    """
    client = duckdb.connect()
    client.execute("CREATE MACRO snowflake_query(sql, profile) AS TABLE SELECT sql, profile")
    backend = SnowflakeBackend(client, "sf", _provider())

    assert backend.plan("SELECT 1") == "EXPLAIN USING TEXT SELECT 1"
    # Bound, but its columns unknown without running it
    assert backend.bind("SELECT 1") is None


@pytest.mark.parametrize(
    ("value", "literal"),
    [
        ("O'Brien", "'O''Brien'"),
        ("a\\b", "'a\\\\b'"),
        (None, "NULL"),
        (True, "TRUE"),
        (3, "3"),
        (0.5, "0.5"),
        (math.inf, "CAST('inf' AS FLOAT)"),
        (-math.inf, "CAST('-inf' AS FLOAT)"),
        (math.nan, "CAST('NaN' AS FLOAT)"),
        (dt.date(2024, 1, 10), "'2024-01-10'"),
    ],
)
def test_snowflake_literals(value: object, literal: str) -> None:
    """A backslash is escaped (it starts an escape sequence in Snowflake); special floats as Snowflake reads them."""
    assert snowflake_literal(value) == literal


@pytest.mark.parametrize(
    ("column", "written"),
    [
        ("amount", "amount"),
        ("order", '"ORDER"'),
        ("info.group", 'info."GROUP"'),
        ('"order"', '"order"'),
        ("`order`", '"order"'),
        ("Shop_Code", "Shop_Code"),
    ],
)
def test_a_keyword_column_is_quoted_as_snowflake_stores_it(column: str, written: str) -> None:
    """Snowflake upper-cases a plain name, so a keyword is quoted upper-cased; a quoted name keeps its case."""
    assert SnowflakeBackend(duckdb.connect(), "sf", None).column(column) == written


@pytest.mark.parametrize(
    ("table", "ref"),
    [
        ("sales.orders", "sales.orders"),
        ('SALES."Orders"', 'SALES."Orders"'),
        ("`sales`.`my``orders`", '"sales"."my`orders"'),
    ],
)
def test_a_table_is_passed_as_written_with_backticks_double_quoted(table: str, ref: str) -> None:
    """Snowflake resolves it; it doesn't read backticks, which koality takes for quotes elsewhere."""
    assert SnowflakeBackend(duckdb.connect(), "sf", None).table_ref(table) == ref


def test_the_fetch_query_is_in_snowflake_sql() -> None:
    """The columns, the table as written, the date filter and Snowflake literals."""
    config = Config.model_validate(
        {
            "name": "sf",
            "database_setup": "",
            "database_accessor": "sf",
            "defaults": {
                "table": "sales.orders",
                "filters": {
                    "day": {"column": "order_date", "value": "2024-01-10", "type": "date"},
                    "shop": {"column": "shop", "value": "O'Brien\\s"},
                },
            },
            "check_bundles": [
                {
                    "name": "b",
                    "checks": [{"check_type": "NullRatioCheck", "check_column": "order", "upper_threshold": 1}],
                },
            ],
        },
    )
    (check,) = create_checks(config)
    backend = SnowflakeBackend(duckdb.connect(), "sf", None)

    query = fetch_query("sales.orders", data_requirements([check])["sales.orders"], backend)

    assert " ".join(query.split()) == (
        'SELECT "ORDER", order_date, shop FROM sales.orders '
        "WHERE (CAST(order_date AS DATE) = DATE '2024-01-10' AND shop = 'O''Brien\\\\s')"
    )


def test_aggregates_computed_at_the_source_are_in_snowflake_sql() -> None:
    """No IF or COUNTIF (which Snowflake lacks); a regex matches anywhere; shares are floats."""
    config = Config.model_validate(
        {
            "name": "sf",
            "database_setup": "",
            "database_accessor": "sf",
            "defaults": {"table": "orders", "aggregate_at_source": True},
            "check_bundles": [
                {
                    "name": "b",
                    "checks": [
                        {"check_type": "NullRatioCheck", "check_column": "amount", "upper_threshold": 1},
                        {
                            "check_type": "RegexMatchCheck",
                            "check_column": "sku",
                            "regex_to_match": "\\d+",
                            "lower_threshold": 0,
                        },
                        {"check_type": "DuplicateCheck", "check_columns": ["sku", "shop"], "upper_threshold": 0},
                        {"check_type": "AverageCheck", "check_column": "amount", "lower_threshold": 0},
                    ],
                },
            ],
        },
    )
    backend = _Recording("SELECT * FROM (VALUES ('SKU', 'TEXT'), ('AMOUNT', 'NUMBER')) t(column_name, data_type)")

    ((make_query, _),) = aggregate_staging(create_checks(config), backend).values()

    query = " ".join(make_query().split())
    assert "IF(" not in query
    # Floats, not 1e0, a NUMBER in Snowflake: it would divide and average to 6 decimals
    # (https://github.com/ottogroup/koality/issues/752)
    assert "1e0" not in query
    assert "0e0" not in query
    assert "(COUNT(*) - COUNT(amount)) * CAST(1 AS DOUBLE) / COUNT(*)" in query
    assert "AVG(amount * CAST(1 AS DOUBLE))" in query
    assert ("AVG(CASE WHEN REGEXP_INSTR(sku, '\\\\d+') > 0 THEN CAST(1 AS DOUBLE) ELSE CAST(0 AS DOUBLE) END)") in query
    # A composite key's duplicates are counted on fetched rows (https://github.com/ottogroup/koality/issues/753)
    assert "DISTINCT" not in query
    assert query.endswith("FROM orders")


@pytest.mark.parametrize("aggregate", ["SUM(amount)", "AVG(amount)", "COUNT(*)"])
def test_a_reconciliation_side_s_query_has_no_float_literal(aggregate: str) -> None:
    """Its aggregate, rows and the scale of its rounding error, without 1e0 or 0e0, NUMBERs in Snowflake.

    https://github.com/ottogroup/koality/issues/752, https://github.com/ottogroup/koality/issues/676
    """
    check = ReconciliationCheck("", None, "l", "orders", "n", aggregate, right_accessor="sf")

    query = check.remote_query("right", SnowflakeBackend(duckdb.connect(), "sf", None), "orders")

    assert not re.search(r"\b[01]e0\b", query)
    assert ("ABS(TRY_CAST(TO_VARCHAR((amount)) AS FLOAT))" in query) == (aggregate != "COUNT(*)")


@pytest.mark.parametrize(
    ("aggregate", "expected"),
    [
        # A backslash escapes a quote in Snowflake's text: the placeholder is in the text
        (
            "COUNT_IF(note = 'it\\'s {column:amount}') + SUM({column:amount})",
            "COUNT_IF(note = 'it\\'s {column:amount}')",
        ),
        # Doubled quotes, and $$...$$, aren't BigQuery's triple quotes or a quote opening a text
        ("SUM(IFF(note = , {column:amount}, 0))", "SUM(IFF(note = , amount, 0))"),
        ("COUNT_IF(note = $$it's$$) + SUM({column:amount});", "COUNT_IF(note = $$it's$$) + SUM(amount)"),
        ("SUM({column:amount}) // a comment's {column:x}", "SUM(amount) // a comment's {column:x}"),
        # A name may have $ in it, which doesn't open a text
        ("SUM(fee$$usd) + SUM({column:amount})", "SUM(fee$$usd) + SUM(amount)"),
    ],
)
def test_a_reconciliation_side_s_aggregate_is_read_as_snowflake_reads_it(aggregate: str, expected: str) -> None:
    """Its placeholders in code are its columns, not those in texts (https://github.com/ottogroup/koality/issues/932)."""
    check = ReconciliationCheck("", None, "l", "orders", "n", aggregate, right_accessor="sf")

    (expression,) = check.remote_expressions("right", SnowflakeBackend(duckdb.connect(), "sf", None))

    assert expression.startswith(expected)


@pytest.mark.parametrize(
    ("table", "source", "schema", "name"),
    [
        ("orders", "INFORMATION_SCHEMA.COLUMNS", "CURRENT_SCHEMA()", "'ORDERS'"),
        ("sales.orders", "INFORMATION_SCHEMA.COLUMNS", "'SALES'", "'ORDERS'"),
        ("analytics.sales.orders", '"ANALYTICS".INFORMATION_SCHEMA.COLUMNS', "'SALES'", "'ORDERS'"),
        ('sales."Orders"', "INFORMATION_SCHEMA.COLUMNS", "'SALES'", "'Orders'"),
        ('"my db".sales . "o\'s"', '"my db".INFORMATION_SCHEMA.COLUMNS', "'SALES'", "'o''s'"),
    ],
)
def test_column_types_come_from_information_schema(table: str, source: str, schema: str, name: str) -> None:
    """Without reading the table; its name parts as Snowflake stores them (plain ones upper-cased)."""
    backend = _Recording("SELECT * FROM (VALUES ('ID', 'NUMBER'), ('SHOP', 'TEXT')) t(column_name, data_type)")

    assert backend.column_types(table) == {"ID": "NUMBER", "SHOP": "TEXT"}
    assert backend.columns(table) == ["ID", "SHOP"]
    assert backend.sent[0] == (
        f"SELECT column_name, data_type FROM {source} WHERE table_schema = {schema} AND table_name = {name} "  # noqa: S608
        "ORDER BY ordinal_position"
    )


@pytest.mark.parametrize("table", ["a.b.c.d", 'sales."orders', ""])
def test_column_types_of_a_name_snowflake_cannot_resolve(table: str) -> None:
    """At most database.schema.table, and a valid dotted name."""
    with pytest.raises(DatabaseError, match=r"must be written as table, schema\.table or database\.schema\.table"):
        _Recording().column_types(table)


def test_column_types_of_a_missing_table() -> None:
    """INFORMATION_SCHEMA has no rows for it."""
    with pytest.raises(DatabaseError, match=r"'sales\.returns' not found in Snowflake"):
        _Recording().column_types("sales.returns")


ROW = {
    "DATE": dt.date(2024, 1, 10),
    "METRIC_NAME": "row_count",
    "TABLE": "orders",
    "IDENTIFIER": "O'Brien",
    "COLUMN": "*",
    "VALUE": math.inf,
    "LOWER_THRESHOLD": 1,
    "UPPER_THRESHOLD": None,
    "RESULT": "SUCCESS",
}


def test_results_are_inserted_through_snowflake() -> None:
    """One INSERT with Snowflake literals; the insert timestamp as naive UTC, as TIMESTAMP_NTZ stores it."""
    backend = _Recording()

    target = backend.write_results("dq.results", [ROW], "IDENTIFIER", NOW)

    # As Snowflake names it: sf.dq.results would be in a database SF
    assert target == "dq.results"
    assert backend.sent == [
        (
            'INSERT INTO dq.results ("DATE", "METRIC_NAME", "TABLE", "IDENTIFIER", "COLUMN", "VALUE", '
            '"LOWER_THRESHOLD", "UPPER_THRESHOLD", "RESULT", "INSERT_TIMESTAMP") VALUES (\'2024-01-10\', '
            "'row_count', 'orders', 'O''Brien', '*', CAST('inf' AS FLOAT), 1, NULL, 'SUCCESS', '2024-01-10 12:30:00')"
        ),
    ]


def test_a_missing_result_table_is_created_and_the_rows_inserted_again() -> None:
    """Only when Snowflake doesn't find it, so a role that may only insert needs no privilege to create tables."""
    backend = _Recording(errors=[NOT_FOUND])

    backend.write_results("dq.results", [ROW], "IDENTIFIER", NOW)

    assert [sql.split(" (")[0] for sql in backend.sent] == [
        "INSERT INTO dq.results",
        "CREATE TABLE IF NOT EXISTS dq.results",
        "INSERT INTO dq.results",
    ]
    assert backend.sent[1] == (
        'CREATE TABLE IF NOT EXISTS dq.results ("DATE" DATE, "METRIC_NAME" VARCHAR, "TABLE" VARCHAR, '
        '"IDENTIFIER" VARCHAR, "COLUMN" VARCHAR, "VALUE" FLOAT, "LOWER_THRESHOLD" FLOAT, "UPPER_THRESHOLD" FLOAT, '
        '"RESULT" VARCHAR, "INSERT_TIMESTAMP" TIMESTAMP_NTZ)'
    )


def test_another_insert_error_is_raised_without_creating_the_table() -> None:
    """E.g. missing privileges: no CREATE TABLE is attempted."""
    backend = _Recording(errors=["Insufficient privileges to operate on table 'RESULTS'"])

    with pytest.raises(DatabaseError, match=r"Could not insert rows into table dq\.results"):
        backend.write_results("dq.results", [ROW], "IDENTIFIER", NOW)
    assert len(backend.sent) == 1


def test_keys_are_inserted_in_batches(monkeypatch: pytest.MonkeyPatch) -> None:
    """Snowflake takes at most 16,384 rows in one VALUES clause."""
    monkeypatch.setattr(SnowflakeBackend, "INSERT_BATCH_SIZE", 2)
    backend = _Recording()
    rows = [{"DATE": "2024-01-10", "KEYS": f'{{"id": {index}}}'} for index in range(5)]

    backend.write_keys("dq.keys", rows, "IDENTIFIER", NOW)

    assert [sql.count("), (") + 1 for sql in backend.sent] == [2, 2, 1]
    assert "'{\"id\": 4}'" in backend.sent[-1]


def test_the_history_is_read_through_snowflake() -> None:
    """The result_table columns adaptive thresholds learn from, of the metrics and dates."""
    backend = _Recording(
        "SELECT DATE '2024-01-09', 'row_count', 'orders', '*', 'ALL', 5.0, 'FAIL', TIMESTAMP '2024-01-09 06:00:00'",
    )

    rows = backend.read_results("dq.results", "IDENTIFIER", ["row_count"], (dt.date(2024, 1, 1), dt.date(2024, 1, 10)))

    assert rows == [
        {
            "DATE": dt.date(2024, 1, 9),
            "METRIC_NAME": "row_count",
            "TABLE": "orders",
            "COLUMN": "*",
            "IDENTIFIER": "ALL",
            "VALUE": 5.0,
            "RESULT": "FAIL",
            "INSERT_TIMESTAMP": dt.datetime(2024, 1, 9, 6),  # noqa: DTZ001 (stored as naive UTC)
        },
    ]
    assert backend.sent == [
        (
            'SELECT "DATE", "METRIC_NAME", "TABLE", "COLUMN", "IDENTIFIER" AS IDENTIFIER, "VALUE", "RESULT", '
            '"INSERT_TIMESTAMP" FROM dq.results '
            "WHERE \"DATE\" >= DATE '2024-01-01' AND \"DATE\" < DATE '2024-01-10' "
            'AND "METRIC_NAME" IN (\'row_count\') AND "RESULT" <> \'ERROR\' AND "VALUE" IS NOT NULL'
        ),
    ]


@pytest.mark.parametrize("error", [NOT_FOUND, NOT_FOUND.replace("Table", "Object")])
def test_no_history_before_the_result_table_exists(error: str, caplog: pytest.LogCaptureFixture) -> None:
    """Snowflake doesn't find it ("Object ..." when it's read): no run wrote results yet, or the role can't read them.

    Snowflake doesn't tell the two apart, so it's logged as a warning.
    """
    assert _Recording(errors=[error]).read_results("dq.results", "IDENTIFIER", ["x"], (NOW.date(), NOW.date())) == []
    assert "or the role may not read it: adaptive thresholds have no history" in caplog.text


def test_another_error_reading_the_history_is_raised() -> None:
    """E.g. a missing column: adaptive thresholds can't be computed."""
    with pytest.raises(DatabaseError, match=r"Could not read the history of adaptive thresholds from dq\.results"):
        _Recording(errors=["SQL compilation error: invalid identifier 'X'"]).read_results(
            "dq.results",
            "X",
            ["x"],
            (NOW.date(), NOW.date()),
        )


def test_an_error_repeating_a_value_is_no_missing_table() -> None:
    """Told by the exception's type too (https://github.com/ottogroup/koality/issues/226): no table is created."""
    backend = _Recording(
        errors=[duckdb.ConversionException("Could not convert 'Table 'X' does not exist or not authorized'")],
    )

    with pytest.raises(DatabaseError, match="Could not insert rows"):
        backend.write_results("dq.results", [ROW], "IDENTIFIER", NOW)
    assert len(backend.sent) == 1


def test_the_history_is_read_for_the_checks_keys() -> None:
    """Only the rows of the checks' tables, columns and identifiers (https://github.com/ottogroup/koality/issues/671)."""
    backend = _Recording()
    keys = [("row_count", "orders", "*", "shop=A"), ("row_count", "it's", None, "shop=A")]

    backend.read_results(
        "dq.results",
        "SHOP",
        ["row_count"],
        (dt.date(2024, 1, 1), dt.date(2024, 1, 10)),
        result_keys=keys,
    )

    assert (
        """AND "METRIC_NAME" IN ('row_count') AND "TABLE" IN ('it''s', 'orders') """
        """AND ("COLUMN" IN ('*') OR "COLUMN" IS NULL) AND "SHOP" IN ('shop=A') AND "RESULT" <> 'ERROR'"""
    ) in backend.sent[0]


TYPES = (
    "SELECT * FROM (VALUES ('STATUS', 'TEXT'), ('CREATED_AT', 'TIMESTAMP_NTZ'), ('AMOUNT', 'NUMBER'), "
    "('COLLATERAL_DATE', 'DATE')) "
    "t(column_name, data_type)"
)


@pytest.mark.parametrize(
    ("filter_", "at_source"),
    [
        ({"column": "status", "value": "ok", "operator": "!="}, "none"),
        ({"column": "status", "value": ["ok", "OK"], "operator": "NOT IN"}, "none"),
        ({"column": "status", "value": "o%", "operator": "NOT LIKE"}, "none"),
        ({"column": "status", "value": "m", "operator": ">"}, "none"),
        ({"column": "LOWER(status)", "value": "ok", "operator": "!="}, "none"),
        ({"column": "created_at", "value": "2024-01-10", "operator": ">="}, "exact"),
        ({"column": "collateral_date", "value": "2024-01-10", "operator": ">="}, "exact"),
        ({"column": "COLLATE(created_at, 'en-ci')", "value": "2024-01-10", "operator": ">="}, "none"),
        # A column the table hasn't: its type isn't known
        ({"column": "nope", "value": "ok", "operator": "!="}, "none"),
        # Divided to 6 decimals, or the array's second element (https://github.com/ottogroup/koality/issues/860)
        ({"column": "clicks / 3", "value": 0.3333333, "operator": ">="}, "none"),
        ({"column": "items[1]", "value": 1}, "none"),
        ({"column": "status || '/[1]'", "value": "ok/[1]"}, "exact"),
        ({"column": "payload['a']", "value": 1}, "exact"),
        # A comparison of its own, maybe of text (https://github.com/ottogroup/koality/issues/871)
        ({"column": "status != 'ok'", "value": True}, "none"),
        ({"column": "status IN ('ok')", "value": False}, "none"),
        ({"column": "amount > 0", "value": True}, "exact"),
        # Snowflake's own SQL, which DuckDB can't run
        ({"column": "IFF(status = 'ok', 1, 0)", "value": 1}, "exact"),
    ],
)
def test_a_text_filter_selecting_fewer_rows_by_a_collation_is_applied_in_duckdb(
    filter_: dict[str, object],
    at_source: str,
) -> None:
    """Snowflake's INFORMATION_SCHEMA doesn't tell a column's collation, which may be case-insensitive (`en-ci`).

    So `!= 'ok'` would drop 'OK' there; not on a column that isn't text (https://github.com/ottogroup/koality/issues/756).
    """
    backend = _Recording(TYPES)

    assert backend.filter_at_source(filter_, "orders") == at_source


@pytest.mark.parametrize(
    "filter_",
    [
        {"column": "amount", "value": 0, "operator": "!="},
        {"column": "status", "value": None, "operator": "!="},
        {"column": "d", "value": "2024-01-10", "type": "date", "operator": ">="},
    ],
)
def test_other_filters_are_exact_without_looking_up_the_types(filter_: dict[str, object]) -> None:
    """A filter without a text value compares no text by a collation."""
    backend = _Recording(TYPES)

    assert backend.filter_at_source(filter_, "orders") == "exact"
    assert backend.sent == []


# DESCRIBE TABLE's answer of a table with a case-insensitive collation on STATUS
COLLATED = (
    "SELECT * FROM (VALUES ('STATUS', 'VARCHAR(16777216) COLLATE ''en-ci'''), ('SKU', 'VARCHAR(30)'), "
    "('AMOUNT', 'NUMBER(38,0)'), ('LTZ', 'TIMESTAMP_LTZ(9)')) t(name, type)"
)
# And of one without
UNCOLLATED = (
    "SELECT * FROM (VALUES ('STATUS', 'VARCHAR(16777216)'), ('SKU', 'VARCHAR(30) COLLATE ''utf8'''), "
    "('AMOUNT', 'NUMBER(38,0)')) t(name, type)"
)


@pytest.mark.parametrize(
    "filter_",
    [
        {"column": "status", "value": "ok"},
        {"column": "status", "value": ["ok"], "operator": "IN"},
        {"column": "status", "value": "o%", "operator": "LIKE"},
        {"column": "LOWER(status)", "value": "ok"},
    ],
)
@pytest.mark.parametrize(("described", "at_source"), [(UNCOLLATED, "exact"), (COLLATED, "wider")])
def test_an_equal_text_filter_on_a_collated_column_is_wider(
    filter_: dict[str, object],
    described: str,
    at_source: str,
) -> None:
    """`=`, `IN` and `LIKE` select DuckDB's rows and maybe more there, `'OK'` for `= 'ok'` under `en-ci`.

    So a check with one isn't computed at the source (https://github.com/ottogroup/koality/issues/963). The collations
    come from DESCRIBE TABLE, as INFORMATION_SCHEMA doesn't tell them.
    """
    backend = _Recording(described=described)

    assert backend.filter_at_source(filter_, "orders") == at_source
    assert backend.sent == ["DESCRIBE TABLE orders"]


@pytest.mark.parametrize(
    ("filter_", "at_source"),
    [
        # Of other columns than the collated one
        ({"column": "sku", "value": "A1"}, "exact"),
        ({"column": "amount", "value": ["1"], "operator": "IN"}, "exact"),
        # A collation of its own, or a column the table hasn't
        ({"column": "COLLATE(sku, 'en-ci')", "value": "a1"}, "wider"),
        ({"column": "nope", "value": "ok"}, "wider"),
        ({"column": "sku || status", "value": "A1ok"}, "wider"),
    ],
)
def test_an_equal_text_filter_goes_by_the_columns_it_references(filter_: dict[str, object], at_source: str) -> None:
    """Not by the table's other columns, also as the table's dialect (`for_table`)."""
    backend = _Recording(described=COLLATED)

    assert backend.filter_at_source(filter_, "orders") == at_source
    assert backend.for_table("orders").filter_at_source(filter_, "orders") == at_source


def test_an_equal_text_filter_is_wider_where_the_collations_are_not_known(caplog: pytest.LogCaptureFixture) -> None:
    """DESCRIBE TABLE failed: the types come from INFORMATION_SCHEMA, which doesn't tell the collations."""
    backend = _Recording(ZONED, errors=["SQL compilation error: DESCRIBE not allowed"])

    assert backend.filter_at_source({"column": "sku", "value": "A1"}, "orders") == "wider"
    # The types are known: the day of a TIMESTAMP_LTZ column is DuckDB's
    assert backend.for_table("orders").date_column("ltz") == "CAST(CONVERT_TIMEZONE('UTC', ltz) AS DATE)"
    assert not backend.for_table("orders").compares_text_exactly
    assert len(backend.sent) == 2
    assert "Could not look up the collations of orders in Snowflake (DESCRIBE TABLE)" in caplog.text
    assert "DESCRIBE not allowed" in caplog.text


@pytest.mark.parametrize(
    ("type_", "exact"),
    [
        ("VARCHAR(16777216)", True),
        ("VARCHAR(16777216) COLLATE ''", True),
        ("VARCHAR(16777216) COLLATE 'utf8'", True),
        ("VARCHAR(16777216) COLLATE 'UTF8'", True),
        ("VARCHAR(16777216) COLLATE 'bin'", True),
        ("VARCHAR(16777216) COLLATE 'en-ci'", False),
        ("VARCHAR(16777216) COLLATE 'en'", False),
        ("VARCHAR(16777216) COLLATE 'de-ai'", False),
        ("VARCHAR(16777216) COLLATE 'utf8-upper'", False),
        ("VARCHAR(16777216) COLLATE 'utf8-rtrim'", False),
        ("VARCHAR(10) collate 'en-pi'", False),
    ],
)
def test_a_table_compares_text_exactly_without_a_collation_but_utf8(type_: str, *, exact: bool) -> None:
    """`utf8` (also `bin`) compares by the code points, as DuckDB; any other collation may not, e.g. by its locale.

    https://docs.snowflake.com/en/sql-reference/collation
    """
    sql_type = type_.replace("'", "''")
    backend = _Recording(described=f"SELECT * FROM (VALUES ('S', '{sql_type}'), ('N', 'NUMBER(38,0)')) t(name, type)")  # noqa: S608
    dialect = backend.for_table("orders")

    assert dialect.compares_text_exactly is exact
    assert dialect.counts_distinct_exactly is exact
    # The backend itself, of no table, looks nothing up
    assert backend.compares_text_exactly
    assert backend.counts_distinct_exactly
    assert backend.sent == ["DESCRIBE TABLE orders"]


def test_the_types_of_describe_table_are_named_as_information_schema_names_them() -> None:
    """A VARCHAR is TEXT, a NUMBER(38,0) a NUMBER and a TIMESTAMP_LTZ(9) a TIMESTAMP_LTZ, as `column_types` has them."""
    backend = _Recording(described=COLLATED)

    assert backend._types_of("orders") == {  # noqa: SLF001
        "STATUS": "TEXT",
        "SKU": "TEXT",
        "AMOUNT": "NUMBER",
        "LTZ": "TIMESTAMP_LTZ",
    }
    assert backend._collated_columns("orders") == {"status"}  # noqa: SLF001


def test_a_table_whose_types_cannot_be_looked_up_compares_text_otherwise() -> None:
    """Its columns may have a collation."""
    dialect = _Recording(errors=["connection reset", "connection reset"]).for_table("orders")

    assert not dialect.compares_text_exactly
    assert not dialect.counts_distinct_exactly


@pytest.mark.parametrize(("described", "computed_there"), [(UNCOLLATED, True), (COLLATED, False)])
@pytest.mark.parametrize(
    "check",
    [
        {"check_type": "DistinctRatioCheck", "check_column": "sku", "lower_threshold": 0},
        {"check_type": "CountCheck", "check_column": "amount", "distinct": True, "lower_threshold": 0},
        {"check_type": "DuplicateCheck", "check_column": "sku", "upper_threshold": 1},
        {
            "check_type": "ValueSetCheck",
            "check_column": "amount",
            "direction": "values_in_set",
            "value_set": ["1"],
            "lower_threshold": 0,
        },
        {"check_type": "RangeRatioCheck", "check_column": "sku", "min_value": "A", "lower_threshold": 0},
        {
            "check_type": "CountCheck",
            "check_column": "*",
            "lower_threshold": 0,
            "filters": {"open": {"column": "status", "value": "ok"}},
        },
    ],
)
def test_a_check_comparing_or_counting_text_is_not_computed_on_a_collated_table(
    check: dict[str, object],
    described: str,
    *,
    computed_there: bool,
) -> None:
    """Snowflake would compare and count a column's text by its collation, `'ok'` and `'OK'` as one value.

    Also of another column than the collated one, as SQL Server's checks are (https://github.com/ottogroup/koality/issues/963).
    """
    config = Config.model_validate(
        {
            "name": "sf",
            "database_setup": "",
            "database_accessor": "sf",
            "defaults": {"table": "orders", "aggregate_at_source": True},
            "check_bundles": [{"name": "b", "checks": [check]}],
        },
    )
    (created,) = create_checks(config)

    assert (source_aggregate(created, _Recording(described=described)) is not None) == computed_there


@pytest.mark.parametrize(
    ("aggregate", "collated"),
    [
        ("COUNT(DISTINCT status)", True),
        ("SUM(CASE WHEN status = 'ok' THEN 1 ELSE 0 END)", True),
        ("COUNT(DISTINCT sku)", False),
        ("SUM(amount)", False),
        ("COUNT(*)", False),
        # `day` is no column: DuckDB would read it as one
        ("MAX(DATEDIFF(day, ltz, ltz) + LENGTH(status))", False),
    ],
)
def test_a_reconciliation_aggregate_reading_a_collated_column_collates(aggregate: str, *, collated: bool) -> None:
    """By the columns it reads; any column where the collations aren't known (https://github.com/ottogroup/koality/issues/966)."""
    assert _Recording(described=COLLATED).for_table("orders").collates(aggregate) is collated
    assert _Recording(described=UNCOLLATED).for_table("orders").collates(aggregate) is False
    # DESCRIBE TABLE failed, INFORMATION_SCHEMA tells the columns
    columns = (
        "SELECT * FROM (VALUES ('STATUS', 'TEXT'), ('SKU', 'TEXT'), ('AMOUNT', 'NUMBER')) t(column_name, data_type)"
    )
    unknown = _Recording(columns, errors=["DESCRIBE denied"]).for_table("orders")
    assert unknown.collates(aggregate) is (aggregate != "COUNT(*)" and "day" not in aggregate)


def test_a_pattern_on_a_collated_table_is_matched_without_the_collation() -> None:
    """Snowflake's regular expressions don't take a collated text (https://docs.snowflake.com/en/sql-reference/collation)."""
    collated = _Recording(described=COLLATED).for_table("orders")
    uncollated = _Recording(described=UNCOLLATED).for_table("orders")

    assert collated.regex_match("sku", "'^A'") == "REGEXP_INSTR(COLLATE(sku, ''), '^A') > 0"
    assert uncollated.regex_match("sku", "'^A'") == "REGEXP_INSTR(sku, '^A') > 0"


def test_a_text_column_named_as_another_column_but_in_case_counts() -> None:
    """`STATUS` (text) and `"status"` (a number) are both `status` to a filter's names, so it may be the text one."""
    backend = _Recording("SELECT * FROM (VALUES ('STATUS', 'TEXT'), ('status', 'NUMBER')) t(column_name, data_type)")

    assert backend.filter_at_source({"column": "STATUS", "value": "ok", "operator": "!="}, "orders") == "none"


def test_the_types_are_looked_up_once_per_table() -> None:
    """By DESCRIBE TABLE, with their collations."""
    backend = _Recording(TYPES)

    for _ in range(2):
        backend.filter_at_source({"column": "status", "value": "ok", "operator": "!="}, "orders")
        backend.filter_at_source({"column": "status", "value": "ok"}, "orders")
        backend.filter_at_source({"column": "created_at", "value": "2024", "operator": ">"}, "orders")
        assert backend.for_table("orders").compares_text_exactly

    assert backend.sent == ["DESCRIBE TABLE orders"]


def test_a_failed_type_lookup_applies_the_filter_in_duckdb(caplog: pytest.LogCaptureFixture) -> None:
    """The column may be text, with a collation."""
    backend = _Recording(errors=["SQL compilation error: Information schema not available"])

    assert backend.filter_at_source({"column": "created_at", "value": "2024", "operator": ">"}, "orders") == "none"
    assert "Could not look up the column types of orders in Snowflake" in caplog.text


def test_the_fetch_query_leaves_a_text_filter_on_a_collated_column_to_duckdb() -> None:
    """Also without aggregate_at_source: rows the source drops can't be brought back."""
    config = Config.model_validate(
        {
            "name": "sf",
            "database_setup": "",
            "database_accessor": "sf",
            "defaults": {
                "table": "orders",
                "filters": {
                    "day": {"column": "d", "value": "2024-01-10", "type": "date"},
                    "open": {"column": "status", "value": "ok", "operator": "!="},
                },
            },
            "check_bundles": [
                {"name": "b", "checks": [{"check_type": "CountCheck", "check_column": "*", "lower_threshold": 2}]},
            ],
        },
    )
    (check,) = create_checks(config)
    backend = _Recording(TYPES)

    query = fetch_query("orders", data_requirements([check])["orders"], backend)

    assert " ".join(query.split()) == "SELECT d, status FROM orders WHERE (CAST(d AS DATE) = DATE '2024-01-10')"


ZONED = (
    "SELECT * FROM (VALUES ('LTZ', 'TIMESTAMP_LTZ'), ('TZ', 'TIMESTAMP_TZ'), ('tz', 'DATE'), ('NTZ', 'TIMESTAMP_NTZ'), "
    "('D', 'DATE'), ('ORDER', 'TIMESTAMP_TZ'), ('SKU', 'TEXT'), ('N', 'NUMBER'), ('V', 'VARIANT')) "
    "t(column_name, data_type)"
)


@pytest.mark.parametrize(
    ("column", "day"),
    [
        ("ltz", "CAST(CONVERT_TIMEZONE('UTC', ltz) AS DATE)"),
        ("orders.tz", "CAST(CONVERT_TIMEZONE('UTC', orders.tz) AS DATE)"),
        ("order", "CAST(CONVERT_TIMEZONE('UTC', \"ORDER\") AS DATE)"),
        ('"tz"', 'CAST("tz" AS DATE)'),
        # CONVERT_TIMEZONE would read them in the session's time zone
        ("ntz", "CAST(ntz AS DATE)"),
        ("d", "CAST(d AS DATE)"),
        ("missing", "CAST(missing AS DATE)"),
    ],
)
def test_the_day_of_a_timestamp_with_a_time_zone_is_duckdb_s(column: str, day: str) -> None:
    """Not by Snowflake's session's TIMEZONE or the value's offset, where its type has one.

    https://github.com/ottogroup/koality/issues/574
    """
    dialect = _Recording(ZONED).for_table("orders")

    assert dialect.date_column(dialect.column(column)) == day


def test_the_day_is_the_one_of_duckdb_s_session() -> None:
    """In which DuckDB filters the fetched rows again; but it cuts a FreshnessCheck's rows at the UTC day's end."""
    backend = _Recording(ZONED)
    backend.duckdb_client.execute("SET TimeZone = 'Europe/Berlin'")
    dialect = backend.for_table("orders")

    assert dialect.date_column("ltz") == "CAST(CONVERT_TIMEZONE('Europe/Berlin', ltz) AS DATE)"
    assert dialect.through_day("ltz", "2024-01-10") == (
        "CAST(CONVERT_TIMEZONE('UTC', ltz) AS DATE) <= DATE '2024-01-10'"
    )


@pytest.mark.parametrize("error", [None, "connection reset"])
def test_a_failed_type_lookup_is_tried_again_later(error: str | None, monkeypatch: pytest.MonkeyPatch) -> None:
    """After a lost connection, or for a table that was missing; not for every check, nor within a query."""
    backend = _Recording("SELECT 1 AS n WHERE FALSE", errors=[error] if error else [])

    for _ in range(2):
        assert backend.for_table("orders").date_column("ltz") == "CAST(ltz AS DATE)"
        assert backend.filter_at_source({"column": "n", "value": "1", "operator": "!="}, "orders") == "none"
    # DESCRIBE TABLE, then INFORMATION_SCHEMA
    assert len(backend.sent) == 2
    backend.answer = ZONED
    monkeypatch.setattr(SnowflakeBackend, "TYPES_RETRY_DELAY", 0.0)

    assert backend.for_table("orders").date_column("ltz") == "CAST(CONVERT_TIMEZONE('UTC', ltz) AS DATE)"


def test_the_day_of_an_expression_of_such_a_column_is_warned_about_once(caplog: pytest.LogCaptureFixture) -> None:
    """Its type isn't known: CAST(ltz AS DATE) is a date already, which CONVERT_TIMEZONE would shift."""
    backend = _Recording(ZONED)

    for _ in range(2):
        assert backend.for_table("orders").date_column("CAST(ltz AS DATE)") == "CAST(CAST(ltz AS DATE) AS DATE)"
        assert backend.for_table("orders").date_column("COALESCE(d, ntz)") == "CAST(COALESCE(d, ntz) AS DATE)"

    assert [record.getMessage() for record in caplog.records if record.levelname == "WARNING"] == [
        (
            "Snowflake takes the day of CAST(ltz AS DATE) of orders, an expression of a TIMESTAMP_LTZ or TIMESTAMP_TZ "
            "column, in the session's TIMEZONE or the value's offset, not in DuckDB's time zone: filter on the column "
            "itself"
        ),
    ]
    assert len(backend.sent) == 1


def test_every_day_koality_asks_snowflake_for_is_the_utc_day() -> None:
    """Of the fetched rows, a rolling window, an aggregate, a latest value, the rows per day and a remote side."""
    day = {"day": {"column": "ltz", "value": "2024-01-10", "type": "date"}}
    config = Config.model_validate(
        {
            "name": "sf",
            "database_setup": "",
            "database_accessor": "sf",
            "defaults": {"table": "orders", "filters": day, "monitor_only": True},
            "check_bundles": [
                {
                    "name": "b",
                    "checks": [
                        {"check_type": "CountCheck", "check_column": "*"},
                        {"check_type": "RelCountChangeCheck", "check_column": "*", "rolling_days": 7},
                        {"check_type": "FreshnessCheck", "check_column": "tz", "unit": "hours"},
                        {"check_type": "DateGapCheck", "window_days": 3},
                    ],
                },
            ],
        },
    )
    count, change, freshness, gaps = create_checks(config)
    backend = _Recording(ZONED)
    remote = ReconciliationCheck(
        database_accessor="",
        database_provider=None,
        left_table="orders",
        right_table="orders",
        name="rows",
        aggregate="COUNT(*)",
        right_accessor="sf",
        filters_left=day,
        filters_right=day,
    )
    fetched = [fetch_query("orders", data_requirements([check])["orders"], backend) for check in (count, change)]
    ((aggregate_query, _),) = aggregate_staging([count], backend).values()
    queries = [
        *fetched,
        aggregate_query(),
        source_fetch(freshness, backend)[0],
        source_fetch(gaps, backend)[0],
        remote_fetch(remote, "right", backend)[0],
    ]

    for query in queries:
        assert "CONVERT_TIMEZONE('UTC', ltz) AS DATE)" in query
        assert "CAST(ltz AS DATE)" not in query
    assert "CAST(CONVERT_TIMEZONE('UTC', tz) AS DATE) <= DATE '2024-01-10'" in queries[3]
    # The types are looked up once
    assert len(backend.sent) == 1


@pytest.mark.parametrize(
    ("text", "has_offset"),
    [
        ("2024-01-10", False),
        ("2024-01-10 20:00", False),
        ("2024-01-10T20:00:00.123", False),
        ("Mon, 08 Jul 2013 18:09:51", False),
        ("2024-01-10 20", False),
        ("Thu, 21 Dec 2000 04:01:07 PM", False),
        ("2024-01-10 20:00+02:00", True),
        ("2024-01-10 9:05+02:00", True),
        ("2024-01-10 20:00:00.123 -0500", True),
        ("2024-01-10T20:00:00-07", True),
        ("2024-01-10T20:00:00Z", True),
        ("Thu, 21 Dec 2000 16:01:07 +0200", True),
        ("Thu, 21 Dec 2000 04:01:07.123 PM +0200", True),
        ("Mon Jul 08 18:09:51 +0000 2013", True),
    ],
)
def test_a_text_s_offset_is_found(text: str, *, has_offset: bool) -> None:
    """In the formats Snowflake reads by itself (https://docs.snowflake.com/en/user-guide/date-time-input-output)."""
    assert (re.search(_TEXT_OFFSET, text) is not None) == has_offset


@pytest.mark.parametrize("type_", ["TIMESTAMPTZ", "TIMESTAMP WITH TIME ZONE", "TIMESTAMPTZ_NS"])
def test_a_cast_to_a_timestamp_with_a_time_zone_is_its_utc_time(type_: str) -> None:
    """Independent of the session's TIMEZONE (https://github.com/ottogroup/koality/issues/830)."""
    backend = _Recording()

    assert backend.try_cast("ts", type_) == (
        "CASE WHEN REGEXP_INSTR(TRIM(COLLATE(ts, '')), "
        "'[0-9]:[0-9]{2}(:[0-9]{2}([.][0-9]+)?)?( *[AaPp][Mm])? *([+-][0-9:]+( +[0-9]{4})?|[Zz])$') > 0 "
        "THEN CAST(CONVERT_TIMEZONE('UTC', TRY_CAST(ts AS TIMESTAMP_TZ)) AS TIMESTAMP_NTZ) "
        "ELSE TRY_CAST(ts AS TIMESTAMP_NTZ) END"
    )
    backend.duckdb_client.execute("SET TimeZone = 'Europe/Berlin'")
    # Read in the DuckDB session's time zone, as DuckDB's cast reads it
    assert backend.try_cast("ts", type_).endswith(
        "ELSE CONVERT_TIMEZONE('Europe/Berlin', 'UTC', TRY_CAST(ts AS TIMESTAMP_NTZ)) END",
    )
    assert backend.try_cast("ts", "TIMESTAMP") == "TRY_CAST(ts AS TIMESTAMP_NTZ)"
    assert backend.try_cast("ts", "DATE") == "TRY_CAST(ts AS DATE)"


def test_a_failed_type_lookup_warns_about_the_day(caplog: pytest.LogCaptureFixture) -> None:
    """Also of a table INFORMATION_SCHEMA lacks, which its fetch may find by the SEARCH_PATH."""
    dialect = _Recording().for_table("orders")

    assert dialect.date_column("ltz") == "CAST(ltz AS DATE)"
    assert "the day of a TIMESTAMP_LTZ or TIMESTAMP_TZ column is Snowflake's, which may not be DuckDB's" in caplog.text
    assert "Table 'orders' not found in Snowflake" in caplog.text


@pytest.mark.parametrize(
    ("column", "computed_there"),
    [
        ("sku", True),
        ("d", False),
        ("ltz", False),
        ("n", False),
        ("v", False),
        ("missing", False),
        ("LOWER(sku)", False),
    ],
)
def test_only_a_text_column_s_pattern_is_matched_in_snowflake(column: str, *, computed_there: bool) -> None:
    """Snowflake would match e.g. a date's text, where DuckDB raises an error.

    https://github.com/ottogroup/koality/issues/615
    """
    check = RegexMatchCheck("sf", None, "orders", column, regex_to_match="^2024")

    aggregate = source_aggregate(check, _Recording(ZONED))

    assert (aggregate is not None) == computed_there


TABLES = "SELECT table_schema, table_name FROM INFORMATION_SCHEMA.TABLES WHERE table_type = 'BASE TABLE'"


@pytest.mark.parametrize(
    ("patterns", "condition"),
    [
        ([], ""),
        (["*"], ""),
        (["sales.*", "*.orders"], ""),
        (["sales_*.*"], ""),
        # The dot may be the schema's or the table's
        (["sales.a.*"], ""),
        (["sales.*", "sales.orders", "O'S.x"], " AND (table_schema ILIKE 'sales' OR table_schema ILIKE 'O''S')"),
    ],
)
def test_tables_come_from_information_schema(patterns: list[str], condition: str) -> None:
    """Of the schemas the patterns name if all do, as Snowflake refuses to return too much.

    A name Snowflake wouldn't resolve unquoted is quoted (https://github.com/ottogroup/koality/issues/761).
    """
    backend = _Recording("SELECT * FROM (VALUES ('SALES', 'ORDERS'), ('SALES', 'Orders'), ('sales', 'ORDER')) t")

    assert backend.tables(patterns) == ["SALES.ORDERS", 'SALES."Orders"', '"sales"."ORDER"']
    assert backend.sent == [f"{TABLES}{condition} ORDER BY table_schema, table_name"]


def test_a_table_is_named_as_snowflake_stores_it() -> None:
    """So that `koality init` takes `sales.orders` and the listed `SALES.ORDERS` for one table."""
    names = ["sales.orders", "SALES.ORDERS", 'SALES."orders"', '"sales"."ORDERS"', "`SALES`.orders"]

    assert same_tables_once(names, "sf", None, _Recording().stored_name) == [
        "sales.orders",
        'SALES."orders"',
        '"sales"."ORDERS"',
    ]
