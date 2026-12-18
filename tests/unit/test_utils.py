# Copyright (c) 2026 koality maintainers
"""Unit tests for utility functions."""

import datetime as dt
import logging
import re
import time
import traceback
from collections.abc import Callable, Mapping
from typing import ClassVar

import duckdb
import pytest

from koality.backends import BigQueryBackend, bigquery_literal
from koality.models import DatabaseProvider
from koality.utils import (
    EscapingFormatter,
    TypedDialect,
    as_operand,
    bound_type,
    column_name_part,
    escape_control,
    escaped_error,
    escaped_traceback,
    execute_query,
    flat_column,
    format_filter_value,
    identify_database_provider,
    kept_types,
    mask_values,
    parse_date,
    qualify_table_name,
    quote_identifier,
    split_catalog,
    split_table_name,
    sql_literal,
    substitute_variables,
    to_set,
    without_query_context,
)

pytestmark = pytest.mark.unit


@pytest.mark.parametrize(
    ("input_date", "days"),
    [
        ("today", 0),
        ("yesterday", -1),
        ("tomorrow", 1),
        ("today+1", 1),
        ("yesterday+1", 0),
        ("tomorrow+1", 2),
        ("today-2", -2),
        ("yesterday-2", -3),
        ("tomorrow-2", -1),
    ],
)
def test_parse_date_relative(input_date: str, days: int) -> None:
    """A relative date is today's (UTC) plus its offset in days.

    Today is taken just before and just after the call, so a test that crosses midnight passes with either day
    (https://github.com/ottogroup/koality/issues/380).
    """
    before = dt.datetime.now(tz=dt.UTC).date()
    parsed = parse_date(input_date)
    after = dt.datetime.now(tz=dt.UTC).date()

    assert parsed in {(today + dt.timedelta(days=days)).isoformat() for today in (before, after)}


@pytest.mark.parametrize("input_date", ["today-20240105", "tomorrow+99999999999", "yesterday+3000000"])
def test_parse_date_out_of_the_range_of_dates(input_date: str) -> None:
    """A ValueError, as of any other value that isn't a date (https://github.com/ottogroup/koality/issues/685)."""
    with pytest.raises(ValueError, match=re.escape(f"'{input_date}' is out of the range of dates")):
        parse_date(input_date)


@pytest.mark.parametrize(
    "input_date",
    # A timestamp ending in Z, or with a lower-case t (https://github.com/ottogroup/koality/issues/424)
    ["19901003", "1990-10-03", " 1990-10-03 ", "1990-10-03T12:00:00Z", "1990-10-03t12:00:00z"],
)
def test_parse_date_absolute(input_date: str) -> None:
    """A date, with or without dashes, is that day."""
    assert parse_date(input_date) == "1990-10-03"


@pytest.mark.parametrize(
    ("test_input", "expected"),
    [
        ('("toys", "clothing")', {"clothing", "toys"}),
        ('("toys")', {"toys"}),
        ('"toys"', {"toys"}),
        ("toys", {"toys"}),
        ('("toys", "toys", "clothing")', {"clothing", "toys"}),
        ('("clothing", "toys")', {"clothing", "toys"}),
        (True, {True}),
        (1, {1}),
        (["toys"], {"toys"}),
        ({"toys"}, {"toys"}),
    ],
)
def test_to_set(test_input: object, expected: set[object]) -> None:
    """Test to_set function with various input types."""
    assert to_set(test_input) == expected


class TestSubstituteVariables:
    """Tests for substitute_variables function."""

    def test_single_variable_substitution(self) -> None:
        """Test substitution of a single variable."""
        result = substitute_variables(
            "ATTACH 'project=${PROJECT_ID}' AS bq",
            {"PROJECT_ID": "my-gcp-project"},
        )
        assert result == "ATTACH 'project=my-gcp-project' AS bq"

    def test_multiple_variable_substitution(self) -> None:
        """Test substitution of multiple variables."""
        result = substitute_variables(
            "ATTACH 'project=${PROJECT_ID}' AS ${ACCESSOR}",
            {"PROJECT_ID": "my-project", "ACCESSOR": "bq"},
        )
        assert result == "ATTACH 'project=my-project' AS bq"

    def test_no_variables_in_text(self) -> None:
        """Test text without variables is returned unchanged."""
        text = "INSTALL bigquery; LOAD bigquery;"
        result = substitute_variables(text, {"PROJECT_ID": "my-project"})
        assert result == text

    def test_empty_variables_dict_with_no_placeholders(self) -> None:
        """Test with empty variables dict and no placeholders returns text unchanged."""
        text = "ATTACH 'project=my-project' AS bq"
        result = substitute_variables(text, {})
        assert result == text

    def test_undefined_variable_raises_error(self) -> None:
        """Test that referencing undefined variable raises ValueError."""
        with pytest.raises(ValueError, match=r"Variable '\$\{PROJECT_ID\}' is not defined"):
            substitute_variables("project=${PROJECT_ID}", {})

    def test_undefined_variable_error_message_includes_hint(self) -> None:
        """Test that error message includes hint for providing variable."""
        with pytest.raises(ValueError, match=r"--database_setup_variable PROJECT_ID="):
            substitute_variables("project=${PROJECT_ID}", {})

    def test_multiline_text(self) -> None:
        """Test substitution in multiline text."""
        text = """INSTALL bigquery;
LOAD bigquery;
ATTACH 'project=${PROJECT_ID}' AS ${ACCESSOR} (TYPE bigquery);"""
        result = substitute_variables(
            text,
            {"PROJECT_ID": "my-project", "ACCESSOR": "bq"},
        )
        expected = """INSTALL bigquery;
LOAD bigquery;
ATTACH 'project=my-project' AS bq (TYPE bigquery);"""
        assert result == expected

    def test_variable_used_multiple_times(self) -> None:
        """Test that same variable can be used multiple times."""
        result = substitute_variables(
            "${VAR}-${VAR}-${VAR}",
            {"VAR": "x"},
        )
        assert result == "x-x-x"

    def test_variable_with_underscore(self) -> None:
        """Test variable names with underscores."""
        result = substitute_variables(
            "${MY_VAR_NAME}",
            {"MY_VAR_NAME": "value"},
        )
        assert result == "value"

    def test_variable_with_numbers(self) -> None:
        """Test variable names with numbers."""
        result = substitute_variables(
            "${VAR123}",
            {"VAR123": "value"},
        )
        assert result == "value"

    def test_dollar_sign_without_braces_not_substituted(self) -> None:
        """Test that $VAR (without braces) is not substituted."""
        result = substitute_variables(
            "$VAR ${VAR}",
            {"VAR": "value"},
        )
        assert result == "$VAR value"

    def test_special_characters_in_value(self) -> None:
        """Test that special characters in value are preserved."""
        result = substitute_variables(
            "project=${PROJECT_ID}",
            {"PROJECT_ID": "my-project-123_test"},
        )
        assert result == "project=my-project-123_test"


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (None, "NULL"),
        (float("inf"), "CAST('+Infinity' AS FLOAT64)"),
        (float("-inf"), "CAST('-Infinity' AS FLOAT64)"),
        (float("nan"), "CAST('NaN' AS FLOAT64)"),
        (0.5, "0.5"),
        (1e-07, "1e-07"),
        (3, "3"),
        (True, "TRUE"),
        ("plain", "'plain'"),
        ("O'Brien", r"'O\'Brien'"),
        ("back\\slash", r"'back\\slash'"),
        ("line\nbreak", r"'line\nbreak'"),
    ],
)
def test_bigquery_literal(value: object, expected: str) -> None:
    """Test that values become valid BigQuery literals, with escaped strings and cast special floats."""
    assert bigquery_literal(value) == expected


@pytest.mark.parametrize(
    ("value", "operator", "expected"),
    [
        (True, "foo", "TRUE"),
        (False, "bar", "FALSE"),
        (1, "IN", "(1)"),
        (1.0, "NOT IN", "(1.0)"),
        ((1, 2, 3), "IN", "(1, 2, 3)"),
        (["a", "b", "c"], "NOT IN", "('a', 'b', 'c')"),
        (["x", "y"], "IN", "('x', 'y')"),
        ("single_value", "=", "'single_value'"),
        (3.14, "<>", "3.14"),
    ],
)
def test_format_filter_value(value: str | float | None, operator: str, expected: str) -> None:
    """Test format_filter_value with various inputs."""
    assert format_filter_value(value, operator) == expected


@pytest.mark.parametrize(
    ("accessor", "table", "expected"),
    [
        ("warehouse", "orders", '"warehouse"."orders"'),
        ("warehouse", "sales.orders", '"warehouse"."sales"."orders"'),
        ("warehouse", "warehouse.orders", '"warehouse"."orders"'),
        ("Warehouse", "warehouse.orders", '"warehouse"."orders"'),
        ("warehouse", "warehouse.sales.orders", '"warehouse"."sales"."orders"'),
        ("warehouse", "other.sales.orders", '"other"."sales"."orders"'),
        ("warehouse", 'weird"name', '"warehouse"."weird""name"'),
        ("warehouse", '"my.orders"', '"warehouse"."my.orders"'),
        ("warehouse", 'sales."my.orders"', '"warehouse"."sales"."my.orders"'),
        ("", "orders", '"orders"'),
        ("", "sales.orders", '"sales"."orders"'),
        ("", '"my.orders"', '"my.orders"'),
    ],
)
def test_qualify_table_name(accessor: str, table: str, expected: str) -> None:
    """Test that tables are qualified with the accessor catalog and each part is quoted."""
    assert qualify_table_name(accessor, table) == expected


@pytest.mark.parametrize(
    ("table", "expected"),
    [
        ("orders", ["orders"]),
        ("sales.orders", ["sales", "orders"]),
        ('"my.orders"', ["my.orders"]),
        ('sales."my.orders"', ["sales", "my.orders"]),
        ('"a""b".c', ['a"b', "c"]),
        # Backtick-quoted parts and whitespace around the dots, as DuckDB reads them
        # (https://github.com/ottogroup/koality/issues/296)
        ("`meta`.shop", ["meta", "shop"]),
        ("`a.b`.c", ["a.b", "c"]),
        ("`meta`.`x``y`", ["meta", "x`y"]),
        ('sales. "my.orders"', ["sales", "my.orders"]),
        ('"meta" . shop', ["meta", "shop"]),
        ("meta . shop", ["meta", "shop"]),
    ],
)
def test_split_table_name(table: str, expected: list[str]) -> None:
    """Test that dotted names are split, except inside quoted parts."""
    assert split_table_name(table) == expected


@pytest.mark.parametrize(
    "table",
    ['"orders"x', '"orders', "", "sales.", ".orders", "sales..orders", '""', 'sales. "my.orders', "``", "a.`b", "`a`x"],
)
def test_split_table_name_rejects_malformed_names(table: str) -> None:
    """Test that unbalanced quotes, text after a quoted part and empty parts are rejected."""
    with pytest.raises(ValueError, match="Invalid table name"):
        split_table_name(table)


def test_quote_identifier_escapes_quotes() -> None:
    """Test that embedded double quotes are doubled."""
    assert quote_identifier('a"b') == '"a""b"'


@pytest.mark.parametrize(
    ("table", "expected"),
    [
        ("orders", (None, ["orders"])),
        ("sales.orders", (None, ["sales", "orders"])),
        ("warehouse.orders", ("warehouse", ["orders"])),
        ("WAREHOUSE.orders", ("WAREHOUSE", ["orders"])),
        ("warehouse.sales.orders", ("warehouse", ["sales", "orders"])),
        ("other.sales.orders", ("other", ["sales", "orders"])),
    ],
)
def test_split_catalog(table: str, expected: tuple[str | None, list[str]]) -> None:
    """Test that a catalog is recognized for three-part names and for two-part names starting with the accessor."""
    assert split_catalog("warehouse", table) == expected


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (None, "NULL"),
        ("plain", "'plain'"),
        ("O'Brien", "'O''Brien'"),
        ("back\\slash", "'back\\slash'"),
        ("Zoë ✓", "'Zoë ✓'"),
        (3, "3"),
        (0.5, "0.5"),
        (True, "TRUE"),
        (float("inf"), "CAST('+Infinity' AS DOUBLE)"),
        (float("nan"), "CAST('NaN' AS DOUBLE)"),
    ],
)
def test_sql_literal(value: object, expected: str) -> None:
    """Test that values become DuckDB literals: quotes doubled, backslashes kept as-is."""
    assert sql_literal(value) == expected


@pytest.mark.parametrize(
    ("value", "operator", "bigquery", "expected"),
    [
        ("O'Brien", "=", False, "'O''Brien'"),
        ("O'Brien", "=", True, r"'O\'Brien'"),
        (["O'Brien", "x"], "IN", False, "('O''Brien', 'x')"),
        (["O'Brien", "x"], "IN", True, r"('O\'Brien', 'x')"),
        ("back\\slash", "=", True, r"'back\\slash'"),
        # BigQuery's LIKE treats backslash as an escape, DuckDB's not: keep it literal for BigQuery too
        ("a\\_b", "LIKE", True, r"'a\\\\_b'"),
        ("a\\_b", "LIKE", False, "'a\\_b'"),
    ],
)
def test_format_filter_value_escapes_per_dialect(value: object, operator: str, bigquery: bool, expected: str) -> None:  # noqa: FBT001
    """Test that filter values are escaped for DuckDB, or for BigQuery by its backend."""
    if bigquery:
        assert BigQueryBackend(duckdb.connect(), "bq", None).format_filter_value(value, operator) == expected
    else:
        assert format_filter_value(value, operator) == expected


class _CapturingClient:
    """Stand-in for a DuckDB connection that records the SQL it is given."""

    def __init__(self) -> None:
        self.queries: list[str] = []

    def query(self, sql: str) -> None:
        self.queries.append(sql)

    execute = query

    @property
    def bigquery(self) -> list[str]:
        """The statements calling BigQuery (a read's, into the TEMP table, without the TEMP table's own query)."""
        prefix = "CREATE OR REPLACE TEMP TABLE koality_bigquery_result AS "
        return [
            sql.removeprefix(prefix) for sql in self.queries if "bigquery_query(" in sql or "bigquery_execute(" in sql
        ]


@pytest.mark.parametrize(
    ("query", "expected_tag"),
    [("SELECT 'plain'", "$bq$"), ("SELECT 'x$bq$y'", "$bq_$"), ("SELECT 1 AS $bq", "$bq_$")],
)
def test_bigquery_query_dollar_tag_does_not_occur_in_query(query: str, expected_tag: str) -> None:
    """Test that the dollar-quote tag around a BigQuery query never occurs inside the query (e.g. in a value)."""
    client = _CapturingClient()
    provider = DatabaseProvider("o'x", 1, "", None, {}, False, "BigQuery", False, False, None)  # noqa: FBT003

    execute_query(query, client, "o'x", provider)  # ty: ignore[invalid-argument-type]

    assert client.bigquery == [f"SELECT * FROM bigquery_query('o''x', {expected_tag}{query}{expected_tag})"]  # noqa: S608


def test_a_query_of_several_statements_isn_t_run() -> None:
    """DuckDB would run each and return the last one's result (https://github.com/ottogroup/koality/issues/792)."""
    conn = duckdb.connect()

    with pytest.raises(duckdb.ParserException, match="another statement"):
        execute_query("SELECT 1; CREATE TABLE made AS SELECT 2", conn, None, None)

    assert conn.execute("SELECT COUNT(*) FROM duckdb_tables()").fetchall() == [(0,)]
    # One statement: a semicolon in a string, at the end, or in a comment
    for query in ("SELECT ';'", "SELECT ';';", "SELECT ';' -- a; b"):
        assert execute_query(query, conn, None, None).fetchall() == [(";",)]


def test_bigquery_query_options_are_passed_to_reads_only() -> None:
    """Test that a BigQuery backend's query_options are appended to bigquery_query calls, not bigquery_execute."""

    class RestApiBackend(BigQueryBackend):
        query_options: ClassVar[Mapping[str, object]] = {"use_rest_api": True}

    client = _CapturingClient()
    backend = RestApiBackend(client, "bq", None)  # ty: ignore[invalid-argument-type]

    backend.query("SELECT 1")
    backend.query("INSERT INTO t (a) VALUES (1)")

    assert client.bigquery == [
        "SELECT * FROM bigquery_query('bq', $bq$SELECT 1$bq$, use_rest_api := TRUE)",
        "CALL bigquery_execute('bq', $bq$INSERT INTO t (a) VALUES (1)$bq$)",
    ]


def test_identify_database_provider_with_quote_in_name() -> None:
    """Test that a database name containing a quote is looked up correctly."""
    conn = duckdb.connect()
    conn.execute("""ATTACH ':memory:' AS "o'x\"""")
    assert identify_database_provider(conn, "o'x").database_name == "o'x"


@pytest.mark.parametrize("value", ["O'Brien", "a b", "Zoë ✓", "back\\slash"])
def test_to_set_keeps_strings_that_are_not_python_literals(value: str) -> None:
    """Test that a single string with quotes, spaces or unicode becomes a one-element set instead of failing."""
    assert to_set(value) == {value}


def test_format_filter_value_writes_a_set_sorted() -> None:
    """A set's IN list is sorted (by type, then value), so the SQL is the same in every run (despite hash seeds)."""
    assert format_filter_value({"paypal", "card", "invoice"}, "IN") == "('card', 'invoice', 'paypal')"
    assert format_filter_value({"b", 2, True, "a"}, "NOT IN") == "(TRUE, 2, 'a', 'b')"
    assert format_filter_value({10, 9, 100}, "IN") == "(9, 10, 100)"
    assert format_filter_value({10.5, 9.5}, "IN") == "(9.5, 10.5)"
    assert format_filter_value(frozenset({"b", "a"}), "IN") == "('a', 'b')"


@pytest.mark.parametrize(
    ("column", "named"),
    [
        ("order", "`order`"),
        ("GROUP", "`GROUP`"),
        ("info.hash", "info.`hash`"),
        ("lookup", "`lookup`"),
        ("shop_code", "shop_code"),
        # A DuckDB keyword BigQuery doesn't reserve
        ("analyse", "analyse"),
        ("`order`", "`order`"),
        # Quoted as in DuckDB, which BigQuery reads as a string (https://github.com/ottogroup/koality/issues/313)
        ('"order"', "`order`"),
        ('info."group"', "`info`.`group`"),
        ('"my col"', "`my col`"),
        ('a."b.c"', "`a`.`b.c`"),
        ('"we`ird"', "`we\\`ird`"),
        ('"unclosed', '"unclosed'),
        # Backticks or spaces around a dot (https://github.com/ottogroup/koality/issues/296)
        ("meta . group", "`meta`.`group`"),
        ("`meta`.group", "`meta`.`group`"),
        ('`a`."b"', "`a`.`b`"),
    ],
)
def test_bigquery_quotes_its_reserved_keywords_in_backticks(column: str, named: str) -> None:
    """A BigQuery reserved keyword is backtick-quoted, part by part (https://github.com/ottogroup/koality/issues/305).

    So is every part of a name quoted as in DuckDB.
    """
    assert BigQueryBackend(duckdb.connect(), "bq", None).column(column) == named


@pytest.mark.parametrize(
    ("column", "flat"),
    [
        ("meta.shop", "meta_shop"),
        ('"meta".shop', '"meta_shop"'),
        ("`meta`.shop", '"meta_shop"'),
        ('"meta" . shop', '"meta_shop"'),
        ("meta . shop", "meta_shop"),
        ("`a.b`.c", '"a_b_c"'),
        ("`meta`.`x``y`", '"meta_x`y"'),
    ],
)
def test_flat_column_of_backtick_quoted_parts_and_spaces_around_dots(column: str, flat: str) -> None:
    """A struct field's fetched name is a valid name (https://github.com/ottogroup/koality/issues/296)."""
    assert flat_column(column) == flat


class _DryRun:
    """A connection whose `bigquery_query` dry run returns `row`, recording the statement."""

    def __init__(self, row: tuple) -> None:
        self.row = row
        self.statements: list[str] = []
        self.columns = ["total_bytes_processed", "cache_hit", "location"]

    def execute(self, statement: str) -> "_DryRun":
        self.statements.append(statement)
        return self

    def query(self, _statement: str) -> "_DryRun":
        return self

    def fetchall(self) -> list[tuple]:
        return [self.row]


@pytest.mark.parametrize(
    ("row", "plan"),
    [
        ((1610612736, False, "EU"), "BigQuery dry run: 1.5 GiB (1610612736 bytes) processed\nLocation: EU"),
        ((0, True, None), "BigQuery dry run: 0 bytes processed (cached)"),
        ((1048575, False, None), "BigQuery dry run: 1.0 MiB (1048575 bytes) processed"),
        ((None, False, "US"), "BigQuery dry run: unknown bytes processed\nLocation: US"),
    ],
)
def test_bigquery_plan_is_a_dry_run_of_the_query(row: tuple, plan: str) -> None:
    """The bytes the query would process, in binary units, and its location (https://github.com/ottogroup/koality/issues/373)."""
    backend = BigQueryBackend(duckdb.connect(), "bq", None)
    connection = _DryRun(row)
    backend.duckdb_client = connection  # ty: ignore[invalid-assignment]

    assert backend.plan("SELECT 'it''s' AS $bq") == plan
    assert connection.statements == [
        (
            "CREATE OR REPLACE TEMP TABLE koality_bigquery_result AS "
            "SELECT * FROM bigquery_query('bq', $bq_$SELECT 'it''s' AS $bq$bq_$, dry_run := TRUE)"
        ),
    ]
    assert backend.plan_estimate("SELECT 1") == (plan, row[0])


def test_checks_depending_on_nan_aren_t_computed_at_bigquery() -> None:
    """BigQuery's MIN returns NaN if any value is NaN, unlike DuckDB's (https://github.com/ottogroup/koality/issues/385)."""
    from koality.checks import AverageCheck, MaxCheck, MinCheck, RangeRatioCheck  # noqa: PLC0415
    from koality.utils import DUCKDB_DIALECT  # noqa: PLC0415

    bigquery = BigQueryBackend(duckdb.connect(), "bq", None)
    affected = [MinCheck("", None, "t", "x"), RangeRatioCheck("", None, "t", "x", min_value=0)]

    assert all(check.source_aggregate(bigquery) is None for check in affected)
    assert all(check.source_aggregate(DUCKDB_DIALECT) is not None for check in affected)
    # Their MAX is NaN and a NaN is outside a range with a maximum in both
    assert MaxCheck("", None, "t", "x").source_aggregate(bigquery) == "MAX(x)"
    assert RangeRatioCheck("", None, "t", "x", min_value=0, max_value=1).source_aggregate(bigquery) is not None
    assert AverageCheck("", None, "t", "x").source_aggregate(bigquery) == "AVG(x * 1e0)"


def test_a_backend_bounds_a_day_by_its_date_duckdb_also_text_with_an_offset() -> None:
    """A source's SQL (e.g. BigQuery's, a third party's) gets only the date comparison, DuckDB's the text rule."""
    from koality.backends import BigQueryBackend, DuckDBBackend  # noqa: PLC0415

    assert BigQueryBackend.through_day(object.__new__(BigQueryBackend), "`d`", "2024-01-10") == (
        "CAST(`d` AS DATE) <= DATE '2024-01-10'"
    )
    duckdb_backend = object.__new__(DuckDBBackend)
    # For no table, whose columns' types aren't known
    duckdb_backend._table = None
    duckdb_sql = DuckDBBackend.through_day(duckdb_backend, "d", "2024-01-10")
    assert "TIMESTAMPTZ '2024-01-11 00:00:00+00'" in duckdb_sql
    assert duckdb_sql.endswith("ELSE CAST(d AS DATE) <= DATE '2024-01-10' END")


def test_bigquery_names_a_dotted_identifier_column_with_an_underscore() -> None:
    """BigQuery column names can't have a dot: META.SHOP is META_SHOP (https://github.com/ottogroup/koality/issues/472)."""
    client = _CapturingClient()
    backend = BigQueryBackend(client, "bq", None)  # ty: ignore[invalid-argument-type]
    now = dt.datetime(2024, 1, 11, tzinfo=dt.UTC)

    backend.write_results("dq.results", [{"DATE": "2024-01-10", "META.SHOP": "s1"}], "META.SHOP", now)
    backend.write_keys("dq.keys", [{"DATE": "2024-01-10", "META.SHOP": "s1"}], "META.SHOP", now)
    # The stand-in returns no relation to read rows from
    with pytest.raises(AttributeError):
        backend.read_results("dq.results", "META.SHOP", ["m"], (dt.date(2024, 1, 1), dt.date(2024, 1, 10)))

    results, keys, history = client.bigquery
    assert "`META_SHOP`" in results
    assert "'s1'" in results
    assert "`META_SHOP`" in keys
    assert "'s1'" in keys
    assert "`META_SHOP` AS IDENTIFIER" in history
    assert "META.SHOP" not in results + keys + history


def test_a_remote_bigquery_aggregate_loses_a_semicolon_before_a_hash_comment() -> None:
    """Read as BigQuery reads it, where `#` starts a comment (https://github.com/ottogroup/koality/issues/472)."""
    from koality.checks import ReconciliationCheck  # noqa: PLC0415
    from koality.utils import DUCKDB_DIALECT  # noqa: PLC0415

    check = ReconciliationCheck(
        "pg",
        None,
        "mart.orders",
        "public.orders",
        "n",
        "SUM({column:amount}); # total",
        left_accessor="bq",
        right_accessor="pg",
    )
    bigquery = BigQueryBackend(duckdb.connect(), "bq", None)

    query = check.remote_query("left", bigquery, "`mart.orders`")

    assert "SUM(amount)\n" in query
    assert ";" not in query
    # DuckDB has no # comments: as DuckDB reads it, the semicolon isn't trailing
    assert ";" in check.remote_query("left", DUCKDB_DIALECT, "orders")


@pytest.mark.parametrize(
    ("type_name", "text"),
    [
        ("VARCHAR", True),
        ("MSSQL_VARCHAR(30)", True),
        ("MSSQL_NVARCHAR(10)", True),
        ("MSSQL_NVARCHAR(MAX)", True),
        ("VARCHAR[]", False),
        ("STRUCT(a VARCHAR)", False),
        ("MAP(VARCHAR, INTEGER)", False),
        ("JSON", False),
        ("TIMESTAMP", False),
    ],
)
def test_text_is_varchar_or_an_alias_of_it(type_name: str, text: bool) -> None:  # noqa: FBT001
    """The mssql extension's text types are text (https://github.com/ottogroup/koality/issues/477)."""
    from koality.utils import TEXT_TYPE_NAME  # noqa: PLC0415

    [(matches,)] = duckdb.sql(f"SELECT regexp_matches({sql_literal(type_name)}, '{TEXT_TYPE_NAME}')").fetchall()

    assert matches is text


def test_a_value_with_a_line_break_is_masked_in_escaped_text() -> None:
    """E.g. a key of several lines a DuckDB error repeats (https://github.com/ottogroup/koality/issues/739)."""
    secret = "-----BEGIN KEY-----\nAbc123secret"  # noqa: S105 - a test's

    assert mask_values(escape_control(f"Could not read '{secret}'"), [secret]) == "Could not read '***'"
    assert escape_control(mask_values(f"Could not read '{secret}'", [secret])) == "Could not read '***'"


@pytest.mark.parametrize("escaped", [False, True], ids=["raw", "escaped"])
@pytest.mark.parametrize("line_break", ["\n", "\r\n", "\r", "\u2028"], ids=["LF", "CRLF", "CR", "LS"])
def test_a_value_of_several_lines_is_masked_in_an_exception_groups_traceback(escaped: bool, line_break: str) -> None:  # noqa: FBT001
    """Where Python starts each of its lines with the group's margin (https://github.com/ottogroup/koality/issues/772).

    At each of `str.splitlines`'s line boundaries.
    """
    secret = f"-----BEGIN KEY-----{line_break}Abc123secret{line_break}end"
    try:
        message = f"could not read {secret}"
        inner = ExceptionGroup("inner", [ValueError(message)])
        group = "group"
        raise ExceptionGroup(group, [inner, KeyError(secret)])  # noqa: TRY301 - the error tested
    except ExceptionGroup as e:
        text = escaped_traceback(e) if escaped else "".join(traceback.format_exception(e))

    masked = mask_values(text, [secret])

    assert "Abc123secret" not in masked, masked
    assert "BEGIN KEY" not in masked, masked
    assert "ValueError: could not read ***\n" in masked
    assert "KeyError: '***'" in masked


def test_a_value_ending_in_a_line_break_keeps_the_next_lines_margin() -> None:
    """Which isn't the value's (https://github.com/ottogroup/koality/issues/772)."""
    text = "    | ValueError: abcd\n    | efgh\n    | next line\n"

    assert mask_values(text, ["\nabcd\nefgh\n"]) == "    | ValueError: ***\n    | next line\n"


LONG_VALUE = "".join(f"k{number:03d}" for number in range(80))


@pytest.mark.parametrize(
    ("sql", "value"),
    [
        pytest.param(
            "CREATE SECRET s (TYPE s3, KEY_ID '{}' SECRET 'x')",
            "one-aaaa\ntwo-bbbb\nthree-cccc",
            id="last line",
        ),
        pytest.param("CREATE SECRET s (TYPE s3 KEY_ID '{}')", "one-aaaa\r\ntwo-bbbb", id="first line"),
        pytest.param("SELECT '{}' 1", f"aaaa\n{LONG_VALUE}", id="line cut at its start"),
        pytest.param("SELECT '{}', 1", f"{LONG_VALUE}' bbbb cccc dddd' {LONG_VALUE}", id="line cut at both ends"),
        pytest.param("SELECT '{}' AS a", "aaaa' bbbb cccc'dddd", id="word after a quote"),
    ],
)
def test_the_part_of_a_value_a_parser_error_quotes_is_masked(sql: str, value: str) -> None:
    """Its line of the query and the word it couldn't read (https://github.com/ottogroup/koality/issues/810)."""
    with pytest.raises(duckdb.ParserException) as raised:
        duckdb.connect().execute(sql.format(value))
    error = str(raised.value)
    parts = re.findall(r"[a-z]*-?([a-d]{4}|k\d{3})", value)

    assert any(part in error for part in parts)
    for text in (mask_values(error, [value]), mask_values(escaped_error(error), [value])):
        assert not any(part in text for part in parts), text


@pytest.mark.parametrize(
    "value",
    [
        pytest.param("one-aaaa\ntwo-bbbb", id="lines"),
        pytest.param("aaaa" + "bbbb" * 200, id="cut"),
        pytest.param("aaaa " + "bbbb " * 300, id="wrapped"),
    ],
)
def test_the_parts_of_a_value_in_a_plan_are_masked(value: str) -> None:
    """The plan's box cuts a long word and wraps a long text (https://github.com/ottogroup/koality/issues/810)."""
    conn = duckdb.connect()
    conn.execute("CREATE TABLE t AS SELECT range::VARCHAR AS a, range AS b FROM range(9)")
    ((_, plan),) = conn.execute(f"EXPLAIN SELECT * FROM t WHERE a || b <> '{value}'").fetchall()  # noqa: S608

    assert "aaaa" in plan
    masked = mask_values(plan, [value])
    assert "aaaa" not in masked
    assert "bbbb" not in masked


@pytest.mark.parametrize(
    ("text", "value", "masked"),
    [
        pytest.param('missing "=" after "wordy" in', "abc wordy", 'missing "=" after "***" in', id="connection string"),
        pytest.param('near "SECRET"', "Pa55word", 'near "SECRET"', id="not the value's word"),
        pytest.param('Table "orders" of orders', "/data/orders.duckdb", 'Table "orders" of orders', id="a name"),
        pytest.param("read 'ab...cdef...gh'", "ab...cdef...gh", "read '***'", id="dots of its own"),
        pytest.param("a...bcde...f", "wxyz", "a...bcde...f", id="another line cut"),
        pytest.param(repr("back\\slash"), "back\\slash", "'***'", id="repr"),
        pytest.param('host name "sswd@localhost" to', "pa@sswd", 'host name "***@localhost" to', id="word's start"),
        pytest.param("""near "'bbbb'\"""", "aaaa' 'bbbb", """near "'***'\"""", id="word's end"),
        pytest.param('near ""cccc""', 'aaaa\' "cccc" 1', 'near ""***""', id="quoted word"),
        pytest.param(
            'server at "db.x.com", port 5432 failed: password authentication failed for user "koality"',
            "host=db.x.com port=5432 user=koality password=s3cr3t",
            'server at "***", port 5432 failed: password authentication failed for user "***"',
            id="two words",
        ),
        pytest.param(
            "denied for user 'koality'@'10.0.0.1'",
            "user=koality",
            "denied for user '***'@'10.0.0.1'",
            id="one quote",
        ),
        pytest.param('near "$$bbbb\ncccc\'"', "aaaa' $$bbbb\ncccc", 'near "***\'"', id="word of two lines"),
        pytest.param("'https://t-4711.s3.x/o.csv'", "s3://t-4711", "'https:***s3.x/o.csv'", id="bucket only"),
        pytest.param("?x=1&prefix=a%2Fb", "s3://t-4711/a/b*.csv", "?x=1&***", id="glob"),
        pytest.param("?sig=ab%2Fcd%2Bef&x", "ab/cd+ef", "?sig=***&x", id="URL parameter"),
        pytest.param("read caf\udce9-secret", "caf\udce9-secret", "read ***", id="not UTF-8"),
        pytest.param('configuration parameter "word" -', "Pa55 word=2", 'configuration parameter "***" -', id="option"),
        pytest.param(
            "to 'https://t-4711.s3.x/a%20b/c.csv'",
            "s3://t-4711/a b/c.csv",
            "to 'https:***s3.x***'",
            id="bucket",
        ),
        pytest.param(
            """database '/data/shop.duckdb' of database 'shop' or "shop\"""",
            "/data/shop.duckdb",
            """database '***' of database 'shop' or "shop\"""",
            id="a database's name",
        ),
        pytest.param(
            'role "reporting_user" does',
            "port=5432 user=etl",
            'role "reporting_user" does',
            id="within a word",
        ),
        pytest.param(
            'invalid connection option "pasword"',
            "host=db pasword=s3cr3t",
            'invalid connection option "pasword"',
            id="a connection string's option",
        ),
        pytest.param(
            'invalid connection option "word"',
            "host=db password=Pa55 word=2",
            'invalid connection option "***"',
            id="a password's part like an option",
        ),
        *(
            pytest.param(text, value, text, id=f"an option in {value[:12]}")
            for text, value in (
                ('invalid connection option "sslmod"', "host=db user=keycloak password=s3cr3t sslmod=require"),
                ('invalid connection option "sslmod"', "postgres:host=db user=u sslmod=require"),
                ('invalid URI query parameter: "sslmod"', "postgres://u:s3cr3t@db/shop?sslmod=require"),
                ('configuration parameter "databse" -', "host=db password=s3cr3t databse=shop"),
            )
        ),
        pytest.param('at or near "orders"', "/data/orders.duckdb", 'at or near "orders"', id="a word of the SQL"),
        pytest.param('at "host=db password=x"', "postgres:host=db password=x", 'at "***"', id="without its type"),
        pytest.param('option "YWJj" x', "host= YWJj==", 'option "YWJj" x', id="not after these words"),
        pytest.param('after "word_ro" in', "Pa55 word", 'after "***_ro" in', id="continued by the configuration"),
        pytest.param('after "ro_Pa55" in', "Pa55 word", 'after "ro_***" in', id="started by the configuration"),
        pytest.param(
            'database "tenant_acme" does',
            "host=db dbname=tenant_acme",
            'database "***" does',
            id="a connection string's database",
        ),
        pytest.param("x: } and ab", "long\n}\nab\n", "x: } and ab", id="short lines"),
    ],
)
def test_only_the_parts_of_a_value_are_masked(text: str, value: str, masked: str) -> None:
    """Not other text, nor a name that's also in a path (https://github.com/ottogroup/koality/issues/810)."""
    assert mask_values(text, [value]) == masked


def test_masking_a_long_text_takes_linear_time() -> None:
    """With many spaces, words or cuts, e.g. of a padded value an error quotes (https://github.com/ottogroup/koality/issues/810)."""
    texts = [f"x{' ' * 1_000_000}y", f'near "{"a b " * 250_000}"', "." * 1_000_000, "ab… " * 250_000]
    started = time.perf_counter()

    for text in texts:
        assert mask_values(text, ["secret", "host=db user=a b"]) == text
    # A quadratic search takes about an hour
    assert time.perf_counter() - started < 10


def test_a_value_within_another_doesn_t_unmask_its_part() -> None:
    """Each is looked for in the text as it is (https://github.com/ottogroup/koality/issues/810)."""
    key = f"{LONG_VALUE}-acme-9f8e7d6c5b4a"

    for values in (["acme", key], [key, "acme"]):
        assert mask_values("LINE 1: ...k079-acme-9f8e7d6c5b4a' 1", values) == "LINE 1: ...***' 1"
        assert mask_values("line-acme-x", [*values, "other\nline-acme-x"]) == "***"


def test_without_query_context_drops_only_duckdb_s_quote_of_the_query_at_the_end() -> None:
    """Not a line of a value the error quotes (https://github.com/ottogroup/koality/issues/773)."""
    text = "Conversion Error: Could not convert string 'x\nLINE 9: ok' to INT32"

    assert without_query_context(duckdb.ConversionException(text)) == text
    assert without_query_context(f"{text}\n\nLINE 1: SELECT CAST(s AS INT)\n               ^^^^") == text


def test_escape_control_escapes_bidirectional_controls() -> None:
    """Which would show the rest of a logged line reordered."""
    assert escape_control("a\u202eb\u2066c") == "a\\u202eb\\u2066c"


@pytest.mark.parametrize(
    ("text", "escaped"),
    [
        pytest.param(
            'Parser Error: near "SELEC"\n\nLINE 1: SELEC \x1b 1\n        ^^^^^',
            'Parser Error: near "SELEC"\n\nLINE 1: SELEC \\x1b 1\n        ^^^^^',
            id="query context on its lines",
        ),
        pytest.param(
            "Could not convert 'x\n\nLINE 1: a\n::error::b'",
            "Could not convert 'x\\n\\nLINE 1: a\\n::error::b'",
            id="not a context of the data's",
        ),
    ],
)
def test_escaped_error_keeps_duckdb_s_query_context(text: str, escaped: str) -> None:
    """Its LINE and marker of the error's position (https://github.com/ottogroup/koality/issues/739)."""
    assert escaped_error(duckdb.Error(text)) == escaped


def test_escaped_traceback_escapes_the_messages_only() -> None:
    """Its frames on their lines, also in an exception group, whose lines Python indents."""
    message = "bad\x1b[2J\n::error::x"
    try:
        try:
            raise ValueError(message)  # noqa: TRY301 - the error the group has
        except ValueError as e:
            group = "group"
            raise ExceptionGroup(group, [e]) from None
    except ExceptionGroup as e:
        text = escaped_traceback(e)

    assert "\x1b" not in text
    assert not any(line.startswith("::") for line in text.splitlines())
    assert "ValueError: bad\\x1b[2J\\n    | ::error::x" in text
    assert '  |   File "' in text


def test_the_escaping_formatter_escapes_a_records_message_and_exception() -> None:
    """The message's control characters but its line breaks, and the exception's messages (exc_info stays the error)."""
    error = ValueError("bad\x1b[2J\n::error::x")
    record = logging.LogRecord("koality", logging.ERROR, __file__, 1, "Failed:\n%s", ("a\x1b[0m",), None)
    record.exc_info = (ValueError, error, None)

    text = EscapingFormatter("%(message)s").format(record)

    assert record.exc_info[1] is error
    assert text.startswith("Failed:\na\\x1b[0m\n"), text
    assert text.endswith("ValueError: bad\\x1b[2J\\n::error::x"), text
    assert "\x1b" not in text


def test_kept_types_describe_each_table_once_as_binding_them_would() -> None:
    """A column's type by its name, of one DESCRIBE; other SQL bound; a table that doesn't bind gives none.

    https://github.com/ottogroup/koality/issues/892
    """
    conn = duckdb.connect()
    conn.execute('CREATE TABLE t ("Amount" DECIMAL(10, 2), "my col" VARCHAR, "order" INTEGER, s STRUCT(a INTEGER))')
    sql = ["amount", '"AMOUNT"', '"my col"', '"order"', "s.a", "amount + 1", "nope", "order", "CAST(1 AS"]
    bound = [bound_type(conn, column, "t") for column in sql]
    statements: list[str] = []
    traced = conn.query

    class Traced:
        def __getattr__(self, name: str) -> object:
            return getattr(conn, name)

        def query(self, query: str) -> duckdb.DuckDBPyRelation:
            statements.append(query)
            return traced(query)

    client = Traced()
    with kept_types(client):  # ty: ignore[invalid-argument-type]
        kept = [bound_type(client, column, "t") for column in [*sql, *sql]]  # ty: ignore[invalid-argument-type]
        missing = [bound_type(client, column, "nope") for column in sql]  # ty: ignore[invalid-argument-type]

    assert bound == [
        "DECIMAL(10,2)",
        "DECIMAL(10,2)",
        "VARCHAR",
        "INTEGER",
        "INTEGER",
        "DECIMAL(13,2)",
        None,
        None,
        None,
    ]
    assert kept == bound * 2
    assert missing == [None] * len(sql)
    # The tables described once, the SQL that isn't a name of one column bound once (not again outside)
    assert [query.split("\n")[0] for query in statements] == [
        "DESCRIBE SELECT * FROM t",
        "DESCRIBE SELECT (",
        "DESCRIBE SELECT (",
        "DESCRIBE SELECT (",
        "DESCRIBE SELECT (",
        "DESCRIBE SELECT (",
        "DESCRIBE SELECT * FROM nope",
    ]
    assert bound_type(client, "amount", "t") == "DECIMAL(10,2)"  # ty: ignore[invalid-argument-type]
    assert len(statements) == 8


@pytest.mark.parametrize(
    ("column", "written"),
    [
        ("a OR b -- why, or not\n", "(a OR b -- why, or not\n)"),
        ("a /* , */ OR b", "(a /* , */ OR b)"),
        ("a -- why\n", "a -- why\n"),
        # An open comment hides the closing parenthesis, so that the query fails
        ("a -- why", "(a -- why)"),
        ("'(' || a", "('(' || a)"),
        ("(a) + (b)", "((a) + (b))"),
        ("{'a': a, 'b': 1}.a", "{'a': a, 'b': 1}.a"),
        ("info.desc", "info.desc"),
        # A row is never NULL: `a, b IS NULL` fails
        ("a, b", "a, b"),
        ("DISTINCT a || b", "DISTINCT a || b"),
        ("* EXCLUDE (a)", "* EXCLUDE (a)"),
        ("a + 1 AS b", "a + 1 AS b"),
        ("a + 1 DESC NULLS LAST", "a + 1 DESC NULLS LAST"),
        ("a) FILTER (WHERE b", "a) FILTER (WHERE b"),
        ("amount NULLS FIRST", "amount NULLS FIRST"),
        ("id ORDER BY amount", "id ORDER BY amount"),
        # A keyword next to a quoted part
        ('NOT"flag"', '(NOT"flag")'),
        ('"a"OR"b"', '("a"OR"b")'),
        ("\"s\"LIKE'x%'", "(\"s\"LIKE'x%')"),
        ('"a".b."c"', '"a".b."c"'),
    ],
)
def test_a_column_is_in_parentheses_if_it_has_an_operator(column: str, written: str) -> None:
    """But not what isn't one value, which only some SQL takes (https://github.com/ottogroup/koality/issues/871).

    A filter's (`strict`) is, so that it's an error there.
    """
    assert as_operand(column) == written
    plain = column in ("a -- why\n", "info.desc", "{'a': a, 'b': 1}.a", '"a".b."c"')
    assert as_operand(column, strict=True) == (column if plain else f"({column})")


def test_the_operand_of_a_source_is_by_the_configured_column() -> None:
    """In parentheses by the configured column's doubled quotes (https://github.com/ottogroup/koality/issues/871)."""
    column = "length(replace(a, '''', '')) * length(replace(b, '''', ''))"

    written = BigQueryBackend(duckdb.connect(), "bq", None).operand(column)

    assert written == f"({column})"


@pytest.mark.parametrize(
    ("column", "part"),
    [
        # As before: a name's last part, also with `$` or a combining mark, or of an expression ending in a name
        ("a$b", "a$b"),
        ("e\u0301tat", "e\u0301tat"),
        ("amount_€", "amount_€"),
        ('meta."my.x"', "my_x"),
        ("items[1].x", "x"),
        ("*", "*"),
        # An expression's words, which was a parser error (https://github.com/ottogroup/koality/issues/916)
        ("upper(code)", "upper_code"),
        ("id::VARCHAR", "id_VARCHAR"),
        ("1 + a", "_1_a"),
        ("amount * 1.5", "amount_1_5"),
    ],
)
def test_a_metric_name_s_column_part(column: str, part: str) -> None:
    """Is a name, so that the check's query takes it as its alias."""
    assert column_name_part(column) == part


def _lost(column: str) -> str:
    msg = f"IO Error: Connection refused ({column})"
    raise duckdb.IOException(msg)


@pytest.mark.parametrize(
    ("type_of", "date_column"),
    [
        ({"d": "DATE"}.get, "d"),
        ({"d": "TIMESTAMP"}.get, "CAST(d AS DATE)"),
        ({"d": "VARCHAR"}.get, "CAST(d AS DATE)"),
        ({}.get, "CAST(d AS DATE)"),
        # As cast, which is right for any type, if its type can't be looked up
        (_lost, "CAST(d AS DATE)"),
    ],
)
def test_a_date_column_is_compared_as_it_is(type_of: Callable[[str], str | None], date_column: str) -> None:
    """Not cast, which an extension sends to its database whole, unindexed (https://github.com/ottogroup/koality/issues/920)."""
    dialect = TypedDialect(type_of)

    assert dialect.date_column("d") == date_column
    assert dialect.date_column("d", "%Y%m%d").startswith("CAST(strptime(")


@pytest.mark.parametrize(
    ("operator", "value", "condition"),
    [
        ("=", "2024-01-10", "(ts >= TIMESTAMP '2024-01-10' AND ts < TIMESTAMP '2024-01-11')"),
        ("!=", "2024-01-10", "(ts < TIMESTAMP '2024-01-10' OR ts >= TIMESTAMP '2024-01-11')"),
        ("<", "2024-01-10", "ts < TIMESTAMP '2024-01-10'"),
        ("<=", "2024-01-10", "ts < TIMESTAMP '2024-01-11'"),
        (">", "2024-01-10", "ts >= TIMESTAMP '2024-01-11'"),
        (">=", "2024-01-10", "ts >= TIMESTAMP '2024-01-10'"),
        ("<=", "2024-02-29", "ts < TIMESTAMP '2024-03-01'"),
        ("=", "0001-01-01", "(ts >= TIMESTAMP '0001-01-01' AND ts < TIMESTAMP '0001-01-02')"),
        ("BETWEEN", ("2024-01-01", "2024-01-10"), "(ts >= TIMESTAMP '2024-01-01' AND ts < TIMESTAMP '2024-01-11')"),
        ("BETWEEN", (None, "2024-01-10"), "ts < TIMESTAMP '2024-01-11'"),
        ("=", None, "ts IS NULL"),
        ("!=", None, "ts IS NOT NULL"),
        # The last date has no next day to end its range
        ("=", "9999-12-31", "CAST(ts AS DATE) = DATE '9999-12-31'"),
        ("BETWEEN", ("2024-01-01", "9999-12-31"), "CAST(ts AS DATE) BETWEEN DATE '2024-01-01' AND DATE '9999-12-31'"),
        # Not a date, which is cast as before
        ("=", "2024-01-10 10:00", "CAST(ts AS DATE) = DATE '2024-01-10 10:00'"),
    ],
)
def test_a_timestamp_s_day_is_a_range_of_it(operator: str, value: object, condition: str) -> None:
    """Which a source can use an index on the column for (https://github.com/ottogroup/koality/issues/937)."""
    dialect = TypedDialect({"ts": "TIMESTAMP"}.get)

    assert dialect.day_condition("ts", operator, value) == condition


@pytest.mark.parametrize(
    ("type_of", "date_format", "condition"),
    [
        ({"ts": "TIMESTAMP_S"}.get, None, "(ts >= TIMESTAMP '2024-01-10' AND ts < TIMESTAMP '2024-01-11')"),
        (
            {"ts": "TIMESTAMP"}.get,
            "%Y%m%d",
            "CAST(strptime(CAST(ts AS VARCHAR), '%Y%m%d') AS DATE) = DATE '2024-01-10'",
        ),
        ({"ts": "TIMESTAMP WITH TIME ZONE"}.get, None, "CAST(ts AS DATE) = DATE '2024-01-10'"),
        # A TIMESTAMP_NS's is a range too, not its cast, which DuckDB rounds
        # (https://github.com/ottogroup/koality/issues/951)
        ({"ts": "TIMESTAMP_NS"}.get, None, "(ts >= TIMESTAMP '2024-01-10' AND ts < TIMESTAMP '2024-01-11')"),
        ({"ts": "DATE"}.get, None, "ts = DATE '2024-01-10'"),
        ({}.get, None, "CAST(ts AS DATE) = DATE '2024-01-10'"),
        (_lost, None, "CAST(ts AS DATE) = DATE '2024-01-10'"),
    ],
)
def test_another_column_s_day_is_compared_as_before(
    type_of: Callable[[str], str | None],
    date_format: str | None,
    condition: str,
) -> None:
    """Only a TIMESTAMP's (or TIMESTAMP_S's, TIMESTAMP_MS's, TIMESTAMP_NS's) day without a format is a range of it.

    A TIMESTAMPTZ's day is the session time zone's (https://github.com/ottogroup/koality/issues/937).
    """
    assert TypedDialect(type_of).day_condition("ts", "=", "2024-01-10", date_format) == condition
