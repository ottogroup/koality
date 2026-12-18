# Copyright (c) 2026 koality maintainers
"""The Redshift backend's SQL, without Redshift: what it sends through `redshift_query`, and how it reads the answer.

https://github.com/ottogroup/koality/issues/567 (not tested against Redshift yet)
"""

import datetime as dt
import logging
import math

import duckdb
import pytest

from koality.backends import DuckDBBackend, RedshiftBackend, backend_for, redshift_literal
from koality.checks import _is_missing_table
from koality.exceptions import DatabaseError
from koality.executor import create_checks, data_requirements, fetch_query, fetches_remote_rows, source_aggregate
from koality.init import same_tables_once
from koality.models import Config, DatabaseProvider

pytestmark = pytest.mark.unit

NOW = dt.datetime(2024, 1, 10, 12, 30, tzinfo=dt.UTC)
NOT_FOUND = 'ERROR: relation "dq.results" does not exist\nSQLSTATE: 42P01'


def _provider(name: str = "rs") -> DatabaseProvider:
    return DatabaseProvider(
        database_name=name,
        database_oid=1,
        path="",
        comment=None,
        tags={},
        internal=False,
        type="redshift",
        readonly=False,
        encrypted=False,
        cipher=None,
    )


class _Recording(RedshiftBackend):
    """Records the SQL sent to Redshift; answers with `answer`'s rows, or raises the next of `errors`."""

    def __init__(self, answer: str = "SELECT 1 AS n WHERE FALSE", errors: list[str] | None = None) -> None:
        super().__init__(duckdb.connect(), "rs", _provider())
        self.sent: list[str] = []
        self.answer = answer
        self.errors = errors or []

    def query(self, sql: str) -> duckdb.DuckDBPyRelation:
        self.sent.append(sql)
        if self.errors:
            raise duckdb.IOException(self.errors.pop(0))
        return self.duckdb_client.query(self.answer)


def _config(checks: list[dict], **filters: dict) -> Config:
    return Config.model_validate(
        {
            "name": "rs",
            "database_setup": "",
            "database_accessor": "rs",
            "defaults": {
                "table": "sales.orders",
                "filters": {"day": {"column": "order_date", "value": "2024-01-10", "type": "date"}, **filters},
            },
            "check_bundles": [{"name": "b", "checks": checks}],
        },
    )


def test_a_redshift_handle_gets_the_redshift_backend() -> None:
    """By the attached database's type, as AWS's `redshift` extension attaches it."""
    client = duckdb.connect()

    assert type(backend_for(client, "rs", _provider())) is RedshiftBackend
    assert type(backend_for(client, "rs", None)) is DuckDBBackend


def test_query_sends_the_sql_through_redshift_query_with_the_attached_name() -> None:
    """As the handle was attached (redshift_query takes its name), and held in a TEMP table, so it runs once."""
    client = duckdb.connect()
    client.execute("CREATE MACRO redshift_query(handle, sql) AS TABLE SELECT handle, sql")
    backend = RedshiftBackend(client, "RS", _provider("rs"))

    assert backend.query("SELECT 'it''s'").fetchall() == [("rs", "SELECT 'it''s'")]


def test_plan_sends_redshift_s_explain_through_redshift_query() -> None:
    """EXPLAIN plans the query without running it; its rows are the plan's text.

    For `koality validate --connect` and `koality explain --connect` (https://github.com/ottogroup/koality/issues/650).
    """
    client = duckdb.connect()
    client.execute("CREATE MACRO redshift_query(handle, sql) AS TABLE SELECT sql, handle")
    backend = RedshiftBackend(client, "rs", _provider("rs"))

    assert backend.plan("SELECT 1") == "EXPLAIN SELECT 1"
    # Bound, but its columns unknown without running it
    assert backend.bind("SELECT 1") is None


def test_a_question_mark_in_the_sql_is_refused() -> None:
    """The extension's driver would take it for a parameter marker, also in a quoted name."""
    backend = RedshiftBackend(duckdb.connect(), "rs", _provider())

    with pytest.raises(DatabaseError, match=r"reads a \? in SQL as a parameter marker"):
        backend.query('SELECT "why?" FROM orders')


@pytest.mark.parametrize(
    ("value", "literal"),
    [
        ("O'Brien", "'O''Brien'"),
        ("", "''"),
        ("a?b", "('a' || CHR(63) || 'b')"),
        ("?", "CHR(63)"),
        ("a\\b", "('a' || CHR(92) || 'b')"),
        (1.5, "1.5"),
        (True, "TRUE"),
        (None, "NULL"),
        (math.inf, "CAST('Infinity' AS DOUBLE PRECISION)"),
        (-math.inf, "CAST('-Infinity' AS DOUBLE PRECISION)"),
        (math.nan, "CAST('NaN' AS DOUBLE PRECISION)"),
    ],
)
def test_redshift_literals(value: object, literal: str) -> None:
    """A ? and a backslash as CHR(...); quotes doubled; special floats cast from text."""
    assert redshift_literal(value) == literal


@pytest.mark.parametrize("text", ["a?b\\c'?", "??", "\\", "x"])
def test_a_string_literal_is_the_string(text: str) -> None:
    """Evaluated (here by DuckDB, which has CHR and || too), the expression is the text again."""
    assert duckdb.sql(f"SELECT {redshift_literal(text)}").fetchall() == [(text,)]


def test_a_like_pattern_s_backslash_matches_itself() -> None:
    """Redshift's LIKE escapes with a backslash by default; DuckDB's, where checks run, doesn't."""
    backend = RedshiftBackend(duckdb.connect(), "rs", None)

    assert backend.format_filter_value("a\\_", "LIKE") == "('a' || CHR(92) || CHR(92) || '_')"
    assert backend.format_filter_value("a\\_", "=") == "('a' || CHR(92) || '_')"
    assert backend.format_filter_value(["x", "y?"], "IN") == "('x', ('y' || CHR(63)))"


@pytest.mark.parametrize(
    ("column", "written"),
    [("order", '"order"'), ("info.Open", 'info."open"'), ("amount", "amount"), ("`my col`", '"my col"')],
)
def test_a_reserved_word_column_is_quoted(column: str, written: str) -> None:
    """Redshift's reserved words (e.g. open, timestamp) in lower case, as stored; backticks as double quotes."""
    assert RedshiftBackend(duckdb.connect(), "rs", None).column(column) == written


def test_the_fetch_query_is_in_redshift_sql() -> None:
    """The columns, the table as written, the date filter and Redshift literals."""
    (check,) = create_checks(
        _config(
            [{"check_type": "NullRatioCheck", "check_column": "open", "upper_threshold": 1}],
            shop={"column": "shop", "value": "O'Brien?"},
        ),
    )
    backend = RedshiftBackend(duckdb.connect(), "rs", None)

    query = fetch_query("sales.orders", data_requirements([check])["sales.orders"], backend)

    assert " ".join(query.split()) == (
        'SELECT "open", order_date, shop FROM sales.orders '
        "WHERE (CAST(order_date AS DATE) = DATE '2024-01-10' AND shop = ('O''Brien' || CHR(63)))"
    )


def test_a_filter_on_a_division_is_applied_in_duckdb_only() -> None:
    """Redshift divides integers without a fraction, `3 / 2 = 1` (https://github.com/ottogroup/koality/issues/860)."""
    count = {"check_type": "CountCheck", "check_column": "*", "lower_threshold": 1}
    half = {"column": "id / 2", "value": 1.5, "type": "other"}
    (check,) = create_checks(_config([{**count, "filters": {"half": half}}], shop={"column": "shop", "value": "A"}))
    backend = RedshiftBackend(duckdb.connect(), "rs", None)

    query = fetch_query("sales.orders", data_requirements([check])["sales.orders"], backend)

    assert " ".join(query.split()) == (
        "SELECT id, order_date, shop FROM sales.orders "
        "WHERE (CAST(order_date AS DATE) = DATE '2024-01-10' AND shop = 'A')"
    )


@pytest.mark.parametrize(
    ("column", "at_source"),
    [
        # Which Redshift may compare by a case-insensitive collation (https://github.com/ottogroup/koality/issues/871)
        ("status != 'ok'", "none"),
        ("amount > 0", "none"),
        # Redshift's own SQL, which DuckDB can't run on the fetched rows
        ("DATEDIFF(day, created_at, GETDATE()) < 30", "exact"),
    ],
)
def test_a_filter_on_a_comparison_of_its_own_is_applied_in_duckdb(column: str, at_source: str) -> None:
    """As a filter with the comparison's operator."""
    backend = RedshiftBackend(duckdb.connect(), "rs", None)

    assert backend.filter_at_source({"column": column, "value": True}, "sales.orders") == at_source


def test_no_aggregate_is_computed_in_redshift() -> None:
    """Redshift's AVG keeps a DECIMAL's scale and an integer's type, so a check's rows are fetched instead."""
    checks = create_checks(
        _config(
            [
                {"check_type": "NullRatioCheck", "check_column": "amount", "upper_threshold": 1},
                {"check_type": "CountCheck", "check_column": "*", "lower_threshold": 1},
                {
                    "check_type": "ReconciliationCheck",
                    "name": "totals",
                    "left_table": "sales.orders",
                    "right_table": "dwh.orders",
                    "right_accessor": "other",
                    "aggregate": "sum",
                    "check_column": "amount",
                    "upper_threshold": 0,
                },
            ],
        ),
    )
    backend = RedshiftBackend(duckdb.connect(), "rs", None)

    assert [source_aggregate(check, backend) for check in checks[:2]] == [None, None]
    assert fetches_remote_rows(checks[2], "right", backend)


def test_column_types_come_from_svv_all_columns() -> None:
    """Of any database of the warehouse, by the names as Redshift stores them: a plain one in lower case.

    Without a function in the filters, which AWS advises against (https://github.com/ottogroup/koality/issues/817).
    """
    backend = _Recording("SELECT 'id' AS column_name, 'integer' AS data_type")

    assert backend.column_types("Other.Sales.orders") == {"id": "integer"}
    assert backend.sent == [
        (
            "SELECT column_name, data_type FROM svv_all_columns WHERE database_name = 'other' "
            "AND schema_name = 'sales' AND table_name = 'orders' ORDER BY ordinal_position"
        ),
    ]


def _stored(*tables: str) -> RedshiftBackend:
    """Return a backend that finds only `tables` of the schema `sales` of `dev`, and records what it sends."""

    class Stored(_Recording):
        def query(self, sql: str) -> duckdb.DuckDBPyRelation:
            self.sent.append(sql)
            return self.duckdb_client.query(sql)

    backend = Stored()
    values = ", ".join(f"('dev', 'sales', '{table}', 'of_{table}', 'integer', 1)" for table in tables)
    backend.duckdb_client.execute(
        f"CREATE TABLE svv_all_columns AS SELECT * FROM (VALUES {values}) "  # noqa: S608
        "t(database_name, schema_name, table_name, column_name, data_type, ordinal_position)",
    )
    return backend


@pytest.mark.parametrize(
    ("stored", "table", "found", "ignoring_case"),
    [
        (["orders"], "dev.sales.Orders", "of_orders", [False]),
        # A quoted name is stored as written with enable_case_sensitive_identifier on, else in lower case
        (["orders", "Orders"], 'dev.sales."Orders"', "of_Orders", [False]),
        (["orders", "Orders"], "dev.sales.Orders", "of_orders", [False]),
        (["orders"], 'dev.sales."Orders"', "of_orders", [False, False]),
        # Only then ignoring case
        (["Orders"], "dev.sales.orders", "of_Orders", [False, True]),
        (["ORDERS"], 'dev.sales."Orders"', "of_ORDERS", [False, False, True]),
    ],
)
def test_a_name_is_looked_up_as_stored_first(
    stored: list[str],
    table: str,
    found: str,
    ignoring_case: list[bool],
) -> None:
    """Then in lower case, and with LOWER() only if neither finds it."""
    backend = _stored(*stored)

    assert backend.columns(table) == [found]
    assert ["LOWER(" in sql for sql in backend.sent] == ignoring_case


@pytest.mark.parametrize(
    ("table", "condition"),
    [
        ("sales.orders", "database_name = 'Dev' AND schema_name = 'sales' AND table_name = 'orders'"),
        ("orders", "database_name = 'Dev' AND schema_name = 'public' AND table_name = 'orders'"),
    ],
)
def test_the_current_database_and_schema_are_asked_for_first(table: str, condition: str) -> None:
    """In a query of their own: CURRENT_SCHEMA() runs only on the leader node, a query of SVV_ALL_COLUMNS doesn't.

    Looked up in the case Redshift returns them.
    """
    backend = _Recording("SELECT 'Dev', 'public'")

    backend.column_types(table)

    assert backend.sent[0] == "SELECT CURRENT_DATABASE(), CURRENT_SCHEMA()"
    assert condition in backend.sent[1]
    assert "CURRENT_" not in backend.sent[1]


def test_a_table_without_a_schema_and_no_current_schema() -> None:
    """CURRENT_SCHEMA() is NULL if no schema of the search path exists."""
    with pytest.raises(DatabaseError, match="search path none that exists"):
        _Recording("SELECT 'dev', NULL").column_types("orders")


def test_column_types_of_a_missing_table() -> None:
    """SVV_ALL_COLUMNS has no rows for it."""
    with pytest.raises(DatabaseError, match="not found in Redshift"):
        _Recording().columns("dev.sales.missing")


ROW = {
    "DATE": "2024-01-10",
    "METRIC_NAME": "row_count",
    "TABLE": "orders",
    "IDENTIFIER": "shop=a?b",
    "COLUMN": "*",
    "VALUE": math.inf,
    "LOWER_THRESHOLD": 1,
    "UPPER_THRESHOLD": None,
    "RESULT": "SUCCESS",
}


def test_a_missing_result_table_is_created_and_the_rows_inserted_again() -> None:
    """Only when Redshift doesn't find it; its text columns hold more than a plain VARCHAR's 256 bytes."""
    backend = _Recording(errors=[NOT_FOUND])

    target = backend.write_results("dq.results", [ROW], "IDENTIFIER", NOW)

    assert target == "dq.results"
    assert [sql.split(" (")[0] for sql in backend.sent] == [
        "INSERT INTO dq.results",
        "CREATE TABLE IF NOT EXISTS dq.results",
        "INSERT INTO dq.results",
    ]
    assert backend.sent[0].endswith(
        "VALUES ('2024-01-10', 'row_count', 'orders', ('shop=a' || CHR(63) || 'b'), '*', "
        "CAST('Infinity' AS DOUBLE PRECISION), 1, NULL, 'SUCCESS', '2024-01-10 12:30:00')",
    )
    assert backend.sent[1] == (
        'CREATE TABLE IF NOT EXISTS dq.results ("DATE" DATE, "METRIC_NAME" VARCHAR(65535), "TABLE" VARCHAR(65535), '
        '"IDENTIFIER" VARCHAR(65535), "COLUMN" VARCHAR(65535), "VALUE" DOUBLE PRECISION, '
        '"LOWER_THRESHOLD" DOUBLE PRECISION, "UPPER_THRESHOLD" DOUBLE PRECISION, "RESULT" VARCHAR(65535), '
        '"INSERT_TIMESTAMP" TIMESTAMP)'
    )


def test_a_missing_table_of_another_error_type_is_created() -> None:
    """The extension's exception type for a failed statement isn't known; only a ConversionException isn't one."""
    backend = _Recording()
    backend.errors = []
    original = backend.query
    raised: list[bool] = []

    def query(sql: str) -> duckdb.DuckDBPyRelation:
        if not raised:
            raised.append(True)
            backend.sent.append(sql)
            raise duckdb.InvalidInputException(NOT_FOUND)
        return original(sql)

    backend.query = query  # ty: ignore[invalid-assignment]

    backend.write_results("dq.results", [ROW], "IDENTIFIER", NOW)

    assert [sql.split(" (")[0] for sql in backend.sent] == [
        "INSERT INTO dq.results",
        "CREATE TABLE IF NOT EXISTS dq.results",
        "INSERT INTO dq.results",
    ]


def test_another_insert_error_is_raised_without_creating_the_table() -> None:
    """E.g. missing privileges: no CREATE TABLE is attempted."""
    backend = _Recording(errors=["ERROR: permission denied for relation results"])

    with pytest.raises(DatabaseError, match=r"Could not insert rows into table dq\.results"):
        backend.write_keys("dq.results", [ROW], "IDENTIFIER", NOW)
    assert len(backend.sent) == 1


def test_keys_are_inserted_in_batches(monkeypatch: pytest.MonkeyPatch) -> None:
    """Of at most INSERT_BATCH_SIZE rows, and fewer for a statement below Redshift's 16 MB."""
    monkeypatch.setattr(RedshiftBackend, "INSERT_BATCH_SIZE", 2)
    backend = _Recording()
    rows = [{"DATE": "2024-01-10", "KEYS": f'{{"id": {index}}}'} for index in range(5)]

    backend.write_keys("dq.keys", rows, "IDENTIFIER", NOW)

    assert [sql.count("), (") + 1 for sql in backend.sent] == [2, 2, 1]
    monkeypatch.setattr(RedshiftBackend, "MAX_STATEMENT_BYTES", 400)
    backend.sent = []
    backend.write_keys("dq.keys", [*rows[:2], {"DATE": "2024-01-10", "KEYS": "x" * 200}], "IDENTIFIER", NOW)
    assert [sql.count("), (") + 1 for sql in backend.sent] == [2, 1]
    assert all(len(sql.encode()) <= 400 for sql in backend.sent)


def test_the_history_is_read_through_redshift() -> None:
    """The result_table columns adaptive thresholds learn from; none before the table exists."""
    backend = _Recording(
        "SELECT DATE '2024-01-09', 'row_count', 'orders', '*', 'ALL', 5.0, 'FAIL', TIMESTAMP '2024-01-09 06:00:00'",
    )
    dates = (dt.date(2024, 1, 1), dt.date(2024, 1, 10))

    rows = backend.read_results("dq.results", "IDENTIFIER", ["row_count"], dates)

    assert [(row["DATE"], row["VALUE"], row["RESULT"]) for row in rows] == [(dt.date(2024, 1, 9), 5.0, "FAIL")]
    assert "\"DATE\" >= DATE '2024-01-01' AND \"DATE\" < DATE '2024-01-10'" in backend.sent[0]
    assert _Recording(errors=[NOT_FOUND]).read_results("dq.results", "IDENTIFIER", ["row_count"], dates) == []
    with pytest.raises(DatabaseError, match="Could not read the history"):
        _Recording(errors=["ERROR: permission denied"]).read_results("dq.r", "IDENTIFIER", ["row_count"], dates)


def test_redshift_s_missing_table_stops_the_run_as_a_missing_table(caplog: pytest.LogCaptureFixture) -> None:
    """A relation or schema that doesn't exist; not an error that merely repeats such a value of the data."""
    caplog.set_level(logging.WARNING)

    assert _is_missing_table(duckdb.IOException(NOT_FOUND))
    assert _is_missing_table(duckdb.IOException('ERROR: schema "dq" does not exist'))
    assert _is_missing_table(duckdb.IOException('ERROR: database "dqdb" does not exist'))
    assert not _is_missing_table(duckdb.ConversionException("Could not convert 'relation \"x\" does not exist'"))
    # A missing column of an existing table
    missing_column = 'ERROR: column "shop_id" of relation "results" does not exist'
    assert not _is_missing_table(duckdb.IOException(missing_column))
    backend = _Recording(errors=[missing_column])
    with pytest.raises(DatabaseError, match="Could not insert rows"):
        backend.write_results("dq.results", [ROW], "IDENTIFIER", NOW)
    assert len(backend.sent) == 1


@pytest.mark.parametrize(
    ("type_", "redshift_type"),
    [
        ("TIMESTAMP_MS", "TIMESTAMP"),
        ("TIMESTAMPTZ", "TIMESTAMPTZ"),
        ("TIMESTAMPTZ_NS", "TIMESTAMPTZ"),
        ("DOUBLE", "DOUBLE PRECISION"),
        ("DECIMAL(18, 2)", "DECIMAL(18, 2)"),
        ("DATE", "DATE"),
    ],
)
def test_a_cast_names_the_type_as_redshift_does(type_: str, redshift_type: str) -> None:
    """For a FreshnessCheck's `cast`, whose latest value is read in Redshift."""
    backend = RedshiftBackend(duckdb.connect(), "rs", None)

    assert backend.try_cast("loaded_at", type_) == (
        f"TRY_CAST(NULLIF(TRIM(CAST(loaded_at AS VARCHAR(65535))), '') AS {redshift_type})"
    )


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


def test_tables_come_from_svv_redshift_tables(caplog: pytest.LogCaptureFixture) -> None:
    """Of the handle's database, without views, the tables of materialized ones and the system catalog's.

    A name Redshift wouldn't resolve unquoted is quoted (https://github.com/ottogroup/koality/issues/761).
    """
    listed = (
        "('pg_catalog', 'pg_class', 'TABLE'), ('information_schema', 'sql_features', 'TABLE'), "
        "('sales', 'orders', 'TABLE'), ('sales', 'orders_view', 'VIEW'), ('sales', 'Orders', 'TABLE'), "
        "('sales', 'open', 'TABLE'), ('sales', 'mv_tbl__daily__0', 'TABLE')"
    )

    class _Catalog(_Recording):
        def query(self, sql: str) -> duckdb.DuckDBPyRelation:
            self.answer = "SELECT 'de''v'" if "CURRENT_DATABASE" in sql else f"SELECT * FROM (VALUES {listed}) t"  # noqa: S608
            return super().query(sql)

    backend = _Catalog()

    assert backend.tables(["sales.*"]) == ["sales.orders", 'sales."Orders"', 'sales."open"']
    assert backend.sent == [
        "SELECT CURRENT_DATABASE()",
        (
            "SELECT schema_name, table_name, table_type FROM svv_redshift_tables WHERE database_name = 'de''v' "
            "ORDER BY schema_name, table_name"
        ),
    ]
    assert 'a name with upper-case letters (sales."Orders") in lower case' in caplog.text


def test_a_table_is_named_as_redshift_folds_it() -> None:
    """A quoted name is another one, which it is with `enable_case_sensitive_identifier`."""
    names = ["Sales.Orders", "sales.orders", 'sales."Orders"', 'sales."orders"', 'Sales."Sales"', 'sales."Sales"']

    assert same_tables_once(names, "rs", None, _Recording().stored_name) == [
        "Sales.Orders",
        'sales."Orders"',
        'Sales."Sales"',
    ]
