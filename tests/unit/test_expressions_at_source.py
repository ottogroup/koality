# Copyright (c) 2026 koality maintainers
"""A check of an expression its source computes otherwise is computed in DuckDB on fetched rows, as a filter on one is.

https://github.com/ottogroup/koality/issues/883
"""

from typing import Any

import duckdb
import pytest

from koality.backends import Backend, BigQueryBackend, RedshiftBackend, SnowflakeBackend
from koality.executor import create_checks, source_aggregate, source_fetch
from koality.models import Config

pytestmark = pytest.mark.unit

# INFORMATION_SCHEMA.COLUMN_FIELD_PATHS of ds.orders, which BigQuery's look-up of a quoted name's column reads
COLUMNS = (
    "SELECT * FROM (VALUES ('amount', 'INT64', NULL), ('items', 'ARRAY<INT64>', NULL), ('ts', 'TIMESTAMP', NULL), "
    "('sku', 'STRING', NULL)) "
    "t(field_path, data_type, collation_name)"
)


class _BigQuery(BigQueryBackend):
    def __init__(self, *, known: bool = True) -> None:
        super().__init__(duckdb.connect(), "bq", None)
        self.known = known

    def query(self, sql: str) -> duckdb.DuckDBPyRelation:  # noqa: ARG002
        if not self.known:
            msg = "Access Denied: INFORMATION_SCHEMA"
            raise duckdb.Error(msg)
        return self.duckdb_client.query(COLUMNS)


def _backend(name: str) -> Backend:
    if name.startswith("bigquery"):
        return _BigQuery(known=name != "bigquery without columns")
    if name == "redshift":
        return RedshiftBackend(duckdb.connect(), "src", None)
    return SnowflakeBackend(duckdb.connect(), "src", None)


def _check(check: dict[str, Any]) -> Any:  # noqa: ANN401
    config = Config.model_validate(
        {
            "name": "expressions",
            "database_setup": "",
            "database_accessor": "src",
            "defaults": {"table": "ds.orders", "aggregate_at_source": True},
            "check_bundles": [{"name": "b", "checks": [check]}],
        },
    )
    (created,) = create_checks(config)
    return created


@pytest.mark.parametrize(
    ("backend", "column", "at_source"),
    [
        ("bigquery", "amount", True),
        ("bigquery", "items[OFFSET(0)]", True),
        # The second element there, the first in DuckDB
        ("bigquery", "items[1]", False),
        # No operator %, and ^ is an exclusive or
        ("bigquery", "amount % 2", False),
        ("bigquery", "amount ^ 2", False),
        ("bigquery", "items[ORDINAL(1)]", True),
        ("bigquery", "items[safe_offset(0)]", True),
        ("bigquery", "items[idx]", False),
        ("bigquery", "items[ARRAY_LENGTH(items) - 1]", False),
        ("bigquery", "REGEXP_CONTAINS(CAST(amount AS STRING), '^1')", True),
        # A text there (https://github.com/ottogroup/koality/issues/876)
        ("bigquery", '"amount" + 1', False),
        ("bigquery", 'JSON_VALUE(payload, "$.a")', True),
        # A text with a quote escaped by a backslash, as BigQuery's are, doesn't hide the element
        ("bigquery", r"CONCAT('\'', items[1], '\'')", False),
        # Where the columns can't be looked up, a text in double quotes, which DuckDB would read as a column, can't be
        # told from a column
        ("bigquery without columns", 'COALESCE(shop, "unknown")', True),
        ("bigquery without columns", 'JSON_VALUE(payload, "$.a")', True),
        ("snowflake", "amount", True),
        ("snowflake", "payload['a']", True),
        # To 6 decimals there
        ("snowflake", "amount / 3", False),
        ("snowflake", "items[1]", False),
        ("snowflake", "items[n]", False),
    ],
)
def test_a_check_of_an_expression_the_source_computes_otherwise_is_computed_in_duckdb(
    backend: str,
    column: str,
    at_source: bool,  # noqa: FBT001
) -> None:
    """Its rows are fetched, and DuckDB computes its value, as without aggregate_at_source."""
    check = _check({"check_type": "NullRatioCheck", "check_column": column, "upper_threshold": 1})

    assert (source_aggregate(check, _backend(backend)) is not None) == at_source


LISTS_AND_SUBSCRIPTS = [
    ("amount IN UNNEST([1, 2])", False),
    ("ARRAY_LENGTH(['a', 'b'])", False),
    ("ARRAY_LENGTH([amount, 2])", False),
    ("payload['a']", False),
    ("items[1]", True),
    ("items[n]", True),
    ("items[1:2]", True),
    ("[amount, 2][1]", True),
    ("items[1] IN UNNEST([1, 2])", True),
    # SQL DuckDB can't parse: any bracket, but of BigQuery's OFFSET() or ORDINAL()
    ("STRUCT(items[1] AS a)", True),
    ("items[OFFSET(1)] + items[2]", True),
]


@pytest.mark.parametrize("backend", ["bigquery", "snowflake"])
@pytest.mark.parametrize(("column", "subscript"), LISTS_AND_SUBSCRIPTS)
def test_a_list_is_no_subscript(backend: str, column: str, subscript: bool) -> None:  # noqa: FBT001
    """Only an array's element by an index counts from 0 there, by DuckDB's parse, not a list or a key in quotes.

    A filter on it is applied in DuckDB only, and a check of it computed in DuckDB
    (https://github.com/ottogroup/koality/issues/930).
    """
    source = _backend(backend)
    check = _check({"check_type": "NullRatioCheck", "check_column": column, "upper_threshold": 1})

    assert source.computes(column, "ds.orders") is not subscript
    assert source.filter_at_source({"column": column, "value": True}, "ds.orders") == ("none" if subscript else "exact")
    assert (source_aggregate(check, source) is not None) is not subscript


@pytest.mark.parametrize(("column", "subscript"), LISTS_AND_SUBSCRIPTS)
def test_redshift_computes_no_bracket_but_a_key(column: str, subscript: bool) -> None:  # noqa: ARG001, FBT001
    """It has no list in brackets, DuckDB's, and an array's first element is its 0th there; it computes no check."""
    source = _backend("redshift")
    at_source = column == "payload['a']"

    assert source.computes(column, "ds.orders") is at_source
    assert source.filter_at_source({"column": column, "value": True}, "ds.orders") == ("exact" if at_source else "none")


DAY = {"day": {"column": "d", "value": "2024-01-10", "type": "date"}}
DAY_OF_LIST = {"day": {"column": "days[1]", "value": "2024-01-10", "type": "date"}}


@pytest.mark.parametrize(
    ("backend", "check", "fetched"),
    [
        ("bigquery", {"check_type": "FreshnessCheck", "check_column": "times[1]", "filters": DAY}, True),
        ("bigquery", {"check_type": "FreshnessCheck", "check_column": "times[OFFSET(0)]", "filters": DAY}, False),
        ("bigquery", {"check_type": "FreshnessCheck", "check_column": "ts", "filters": DAY}, False),
        (
            "snowflake",
            {"check_type": "FreshnessCheck", "check_column": "TO_TIMESTAMP(ms / 1000)", "filters": DAY},
            True,
        ),
        ("redshift", {"check_type": "FreshnessCheck", "check_column": "times[1]"}, True),
        # The date filter's column, which every check sends to the source as it is
        ("bigquery", {"check_type": "FreshnessCheck", "check_column": "days[1]", "filters": DAY_OF_LIST}, False),
        ("bigquery", {"check_type": "DateGapCheck", "window_days": 3, "filters": DAY_OF_LIST}, False),
    ],
)
def test_a_source_query_of_an_expression_the_source_computes_otherwise_is_computed_on_fetched_rows(
    backend: str,
    check: dict[str, Any],
    fetched: bool,  # noqa: FBT001
) -> None:
    """Its fetch has no condition on the expression, which DuckDB applies (https://github.com/ottogroup/koality/issues/912).

    E.g. `MAX(times[1])` is the second element's maximum in BigQuery.
    """
    source = _backend(backend)
    created = _check(
        {**check, "unit": "hours", "upper_threshold": 100}
        if "Freshness" in check["check_type"]
        else {**check, "upper_threshold": 0},
    )

    query, of_rows = source_fetch(created, source, columns_known=False)

    assert of_rows is fetched
    # Computed in DuckDB on the fetched rows, the expression's columns
    assert ("MAX(" in query or "GROUP BY" in query) is not fetched
    if fetched:
        assert "times[1]" not in query, query
        assert "/" not in query, query
        # Bounded by the date filter's column still
        assert ("WHERE" in query) is ("filters" in check), query


@pytest.mark.parametrize(
    ("column", "computes"),
    [
        # A division in a text DuckDB's reading would end at the escaped quote
        ("CASE WHEN sku = 'it\\'s' THEN amount / 3 WHEN sku = 'x' THEN 0 END", False),
        # A key, not an index
        ("payload['it\\'s']", True),
        ("CONCAT('it\\'s', ' / ')", True),
        ("CONCAT('it''s', ' / ')", True),
        # Doubled quotes, $$...$$ and names in double quotes, as Snowflake reads them
        ("CONCAT('''', amount / 3)", False),
        ("CONCAT($$it's$$, ' / ')", True),
        ("CONCAT($$it's$$, items[1])", False),
        ("payload[$$it's$$]", True),
        ('"items"[1]', False),
        ("fee$$usd / 2", False),
    ],
)
def test_snowflake_reads_a_backslash_escaped_quote(column: str, computes: bool) -> None:  # noqa: FBT001
    """Its texts take backslash escapes, as BigQuery's (https://github.com/ottogroup/koality/issues/932)."""
    source = _backend("snowflake")

    assert source.computes(column, "ds.orders") is computes
    assert source.filter_at_source({"column": column, "value": 1}, "ds.orders") == ("exact" if computes else "none")


@pytest.mark.parametrize(
    ("backend", "column", "computes"),
    [
        # A backslash escapes there, not in DuckDB: \d there, \\d in DuckDB
        ("bigquery", r"REGEXP_REPLACE(sku, '\\d', '')", False),
        ("bigquery", r"CONCAT(sku, '\\')", False),
        ("bigquery", r"REGEXP_REPLACE(sku, '''\\d''', '')", False),
        # 'a' in DuckDB
        ("bigquery", "CONCAT(sku, '''a''')", False),
        # A raw text, read as written; DuckDB reads `r'...'` as a cast to a type r, so can't compute it
        ("bigquery", r"REGEXP_REPLACE(sku, r'\d', '')", True),
        ("bigquery", r"REGEXP_REPLACE(sku, R'\d', '')", True),
        ("bigquery", r"REGEXP_REPLACE(sku, rb'\d', b'')", True),
        # A text in double quotes, which DuckDB reads as a name (https://github.com/ottogroup/koality/issues/876)
        ("bigquery", r'CONCAT(sku, "\\")', True),
        ("bigquery", "CONCAT(sku, '-') # \\d\n", True),
        ("bigquery", "CONCAT(sku, '-') -- \\d\n", True),
        ("bigquery", "CONCAT(sku, '-' /* \\d */)", True),
        ("bigquery", "CONCAT(sku, '-')", True),
        ("snowflake", r"REGEXP_REPLACE(sku, '\\d', '')", False),
        ("snowflake", r"CONCAT(sku, '\\')", False),
        # d there, an unknown escape's backslash ignored
        ("snowflake", r"REGEXP_REPLACE(sku, '\d', '')", False),
        ("snowflake", r"REGEXP_REPLACE(sku, E'\\d', '')", False),
        # No escapes in $$...$$ and a name in double quotes
        ("snowflake", r"REGEXP_REPLACE(sku, $$\d$$, '')", True),
        ("snowflake", r'CONCAT("my\sku", $$\$$)', True),
        ("snowflake", "CONCAT(sku, '-') -- \\d\n", True),
        ("snowflake", "CONCAT(sku, 'it''s')", True),
        # SQL DuckDB can't parse, which only Snowflake computes (https://github.com/ottogroup/koality/issues/932)
        ("snowflake", r"payload['it\'s']", True),
        # SQL DuckDB can't bind, a type or a function's schema it hasn't: only the source computes it
        ("snowflake", r"CAST(REGEXP_REPLACE(sku, '\\d', '') AS NUMBER(10, 2))", True),
        ("bigquery", r"CAST(REGEXP_EXTRACT(sku, '\\d+') AS FLOAT64)", True),
        ("bigquery", r"SAFE.REGEXP_REPLACE(sku, '\\d', '')", True),
        # BIGINT in DuckDB
        ("bigquery", r"CAST(REGEXP_REPLACE(sku, '\\d', '') AS INT64)", False),
    ],
)
def test_an_expression_with_a_text_read_otherwise_is_computed_in_duckdb(
    backend: str,
    column: str,
    computes: bool,  # noqa: FBT001
) -> None:
    """A text with a backslash, which BigQuery and Snowflake read as an escape, DuckDB as itself.

    A check of it is computed in DuckDB, as without aggregate_at_source, and a filter on it applied in DuckDB only
    (https://github.com/ottogroup/koality/issues/938).
    """
    source = _backend(backend)
    check = _check({"check_type": "NullRatioCheck", "check_column": column, "upper_threshold": 1})

    # Snowflake's columns can't be looked up here, so nor can their collations: a text filter selects maybe more there
    # (https://github.com/ottogroup/koality/issues/963)
    sent = "wider" if backend == "snowflake" else "exact"

    assert source.computes(column, "ds.orders") is computes
    assert source.filter_at_source({"column": column, "value": "AB"}, "ds.orders") == (sent if computes else "none")
    assert (source_aggregate(check, source) is not None) is computes


@pytest.mark.parametrize(
    ("backend", "operator", "literal"),
    [
        ("bigquery", "=", r"'a\\b'"),
        ("bigquery", "IN", r"('a\\b', 'it\'s')"),
        # BigQuery's LIKE escapes with a backslash too
        ("bigquery", "LIKE", r"'a\\\\b'"),
        ("snowflake", "=", r"'a\\b'"),
        ("snowflake", "IN", r"('a\\b', 'it''s')"),
        # Snowflake's LIKE has no escape character but one given (ESCAPE)
        ("snowflake", "LIKE", r"'a\\b'"),
        # A backslash as CHR(92), whatever Redshift reads one in a text as; its LIKE escapes with a backslash
        ("redshift", "=", "('a' || CHR(92) || 'b')"),
        ("redshift", "IN", "(('a' || CHR(92) || 'b'), 'it''s')"),
        ("redshift", "LIKE", "('a' || CHR(92) || CHR(92) || 'b')"),
    ],
)
def test_a_filter_value_with_a_backslash_is_escaped(backend: str, operator: str, literal: str) -> None:
    r"""`a\b` is the source's `a\b`, as the filter's value is DuckDB's (https://github.com/ottogroup/koality/issues/938)."""
    value = [r"a\b", "it's"] if operator == "IN" else r"a\b"

    assert _backend(backend).format_filter_value(value, operator) == literal


@pytest.mark.parametrize(
    ("column", "computes"),
    [
        (r"LENGTH(CONCAT(shop, '\\'))", False),
        (r"REGEXP_REPLACE(sku, '\\d', '')", False),
        (r"sku ~ '\\d'", False),
        # PostgreSQL 8.0's d, an unknown escape's backslash dropped; AWS doesn't say
        (r"REGEXP_REPLACE(sku, '\d', '')", False),
        (r"CONCAT(sku, '/* \\ */')", False),
        # E'...', which AWS doesn't document: maybe an escape there too
        (r"REGEXP_REPLACE(sku, E'\\d', '')", False),
        (r"REGEXP_REPLACE(sku, e'\\d', '')", False),
        # No escapes in $$...$$ and a name in double quotes, nor in a comment
        (r"REGEXP_REPLACE(sku, $$\d$$, '')", True),
        (r'CONCAT("my\sku", sku)', True),
        ("CONCAT(sku, '-') -- \\d\n", True),
        ("CONCAT(sku, 'it''s')", True),
        ("CONCAT(sku, E'-')", True),
        # SQL DuckDB can't parse, which only Redshift computes
        (r"CONCAT(sku, 'it\'s')", True),
    ],
)
def test_redshift_applies_a_filter_on_a_text_with_a_backslash_in_duckdb(column: str, computes: bool) -> None:  # noqa: FBT001
    r"""A backslash in a text is an escape in Redshift (`'\\d'` is `\d`), DuckDB reads it as itself.

    So a filter on an expression with one isn't sent to Redshift, with a value it would apply exactly or wider
    (https://github.com/ottogroup/koality/issues/949).
    """
    source = _backend("redshift")
    expected = ("exact", "wider") if computes else ("none", "none")

    assert source.computes(column, "ds.orders") is computes
    assert (
        source.filter_at_source({"column": column, "value": 3}, "ds.orders"),
        source.filter_at_source({"column": column, "value": "AB"}, "ds.orders"),
    ) == expected
