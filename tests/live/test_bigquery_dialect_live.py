# Copyright (c) 2026 koality maintainers
"""Opt-in live tests of what koality's BigQuery SQL relies on: collations, texts, NaN and other expressions.

Each claim was first taken from BigQuery's docs or its emulator; these confirm it against BigQuery. The tables are
uniquely named in the test dataset and dropped afterwards. Skipped unless KOALITY_BIGQUERY_LIVE=1 (see
tests/live/conftest.py).
"""

import contextlib
import math
import uuid
from collections.abc import Iterator
from dataclasses import dataclass

import duckdb
import pytest

from koality.backends import BigQueryBackend
from koality.executor import CheckExecutor
from koality.models import Config
from koality.utils import sql_literal

pytestmark = pytest.mark.bigquery_live

# A collated column (ci) and the same values without a collation (cs), a SKU, a FLOAT64 with NaN
ROWS = [
    ("ok", "ab12", 1.0),
    ("OK", "c3", math.nan),
    ("Ok", "xyz", -1.0),
    ("bad", "a1b2c3", 2.0),
    ("Bad", "zz", 0.0),
    ("b", "q", None),
    ("zeta", "9", 5.0),
    ("Zeta", "", 3.0),
    (None, None, None),
]


@dataclass
class Tables:
    """The live tables: `collated` (columns ci, cs, sku, n), `by_default` (column s, the table's default collation)."""

    collated: str
    by_default: str
    setup: str
    backend: BigQueryBackend


def _bigquery_value(value: object) -> str:
    if isinstance(value, float) and math.isnan(value):
        return "CAST('NaN' AS FLOAT64)"
    return "NULL" if value is None else repr(value) if isinstance(value, float) else sql_literal(value)


@pytest.fixture
def tables(
    bigquery_project: str,
    bigquery_table_ref: tuple[str, str],
    bigquery_secret_setup_sql: str,
) -> Iterator[Tables]:
    """Create the tables in the test dataset; drop them afterwards."""
    dataset, _ = bigquery_table_ref
    suffix = uuid.uuid4().hex[:12]
    collated = f"{dataset}.koality_live_collation_{suffix}"
    by_default = f"{dataset}.koality_live_default_collation_{suffix}"
    conn = duckdb.connect()
    conn.execute("INSTALL bigquery FROM community")
    conn.execute("LOAD bigquery")
    if bigquery_secret_setup_sql:
        conn.execute(bigquery_secret_setup_sql)
    # Not READ_ONLY: the tables are created through BigQuery
    conn.execute(f"ATTACH 'project={bigquery_project}' AS bq (TYPE bigquery)")
    backend = BigQueryBackend(conn, "bq", None)
    rows = ", ".join(f"({', '.join(_bigquery_value(v) for v in (c, c, s, n))})" for c, s, n in ROWS)
    try:
        backend.query(f"CREATE TABLE `{collated}` (ci STRING COLLATE 'und:ci', cs STRING, sku STRING, n FLOAT64)")
        backend.query(f"INSERT INTO `{collated}` (ci, cs, sku, n) VALUES {rows}")  # noqa: S608
        backend.query(f"CREATE TABLE `{by_default}` (s STRING) DEFAULT COLLATE 'und:ci'")
        values = ", ".join(f"({_bigquery_value(c)})" for c, _, _ in ROWS)
        backend.query(f"INSERT INTO `{by_default}` (s) VALUES {values}")  # noqa: S608
        setup = (
            f"INSTALL bigquery FROM community; LOAD bigquery; {bigquery_secret_setup_sql}\n"
            f"ATTACH 'project={bigquery_project}' AS bq (TYPE bigquery, READ_ONLY);"
        )
        yield Tables(collated, by_default, setup, BigQueryBackend(conn, "bq", None))
    finally:
        for table in (collated, by_default):
            with contextlib.suppress(duckdb.Error):
                backend.query(f"DROP TABLE IF EXISTS `{table}`")
        conn.close()


def _duckdb_setup() -> str:
    def literal(value: object) -> str:
        if isinstance(value, float) and math.isnan(value):
            return "'NaN'::DOUBLE"
        return "NULL" if value is None else repr(value) if isinstance(value, float) else sql_literal(value)

    rows = ", ".join(f"({', '.join(literal(v) for v in (c, c, s, n))})" for c, s, n in ROWS)
    values = ", ".join(f"({literal(c)})" for c, _, _ in ROWS)
    return (
        f"CREATE TABLE collated (ci VARCHAR, cs VARCHAR, sku VARCHAR, n DOUBLE); INSERT INTO collated VALUES {rows};"  # noqa: S608
        f"CREATE TABLE by_default (s VARCHAR); INSERT INTO by_default VALUES {values};"
    )


def _count(column: str, operator: str, value: object) -> dict:
    return {
        "check_type": "CountCheck",
        "check_column": "*",
        "filters": {"f": {"column": column, "value": value, "operator": operator}},
    }


def _checks() -> list[tuple[str, dict]]:
    """Return the checks, each with the table it reads ("collated" or "by_default")."""
    checks: list[tuple[str, dict]] = []
    for table, column in (("collated", "ci"), ("collated", "cs"), ("by_default", "s")):
        checks += [
            (table, _count(column, operator, value))
            for operator, value in (
                ("=", "ok"),
                ("!=", "ok"),
                ("IN", ["ok", "bad"]),
                ("NOT IN", ["ok", "bad"]),
                ("LIKE", "o%"),
                ("NOT LIKE", "o%"),
                ("<", "b"),
                (">=", "bad"),
            )
        ]
        checks += [
            (table, {"check_type": "DistinctRatioCheck", "check_column": column}),
            (table, {"check_type": "DuplicateCheck", "check_column": column}),
            (table, {"check_type": "CountCheck", "check_column": column, "distinct": True}),
            (
                table,
                {
                    "check_type": "ValueSetCheck",
                    "check_column": column,
                    "direction": "values_in_set",
                    "value_set": ["ok", "bad"],
                },
            ),
            (table, {"check_type": "RangeRatioCheck", "check_column": column, "min_value": "b", "max_value": "p"}),
            (table, {"check_type": "RegexMatchCheck", "check_column": column, "regex_to_match": "^[a-z]+$"}),
        ]
    # A text with a backslash, an escape in BigQuery (https://github.com/ottogroup/koality/issues/938)
    checks += [
        ("collated", {"check_type": "AverageCheck", "check_column": r"LENGTH(REGEXP_REPLACE(sku, '\\d', ''))"}),
        ("collated", {"check_type": "AverageCheck", "check_column": r"LENGTH(CONCAT(sku, '\\'))"}),
        ("collated", _count(r"LENGTH(CONCAT(sku, '\\'))", "=", 4)),
        ("collated", _count(r"LENGTH(REGEXP_REPLACE(sku, '\\d', ''))", "=", 2)),
    ]
    # NaN, which every comparison but != leaves out in BigQuery (https://github.com/ottogroup/koality/issues/754)
    checks += [("collated", _count("n", operator, value)) for operator, value in ((">", 0), (">=", 0), ("<", 3))]
    checks += [
        ("collated", {"check_type": check_type, "check_column": "n"})
        for check_type in ("MaxCheck", "MinCheck", "AverageCheck")
    ]
    return checks


def _values(setup: str, accessor: str, tables: dict[str, str], *, at_source: bool) -> list[object]:
    """Return the checks' values on `tables` (by their names in `_checks`), and their errors' messages."""
    checks = _checks()
    config = Config.model_validate(
        {
            "name": "bigquery-live-dialect",
            "database_setup": setup,
            "database_accessor": accessor,
            "defaults": {"aggregate_at_source": at_source},
            "check_bundles": [
                {
                    "name": f"b{position}",
                    "checks": [
                        {**check, "table": tables[table], "metric_name": f"m{position}", "monitor_only": True},
                    ],
                }
                for position, (table, check) in enumerate(checks)
            ],
        },
    )
    executor = CheckExecutor(config)
    try:
        executor.run()
        return [
            check.message if result["RESULT"] == "ERROR" else result["VALUE"]
            for result, check in zip(executor.result_dicts, executor.checks, strict=True)
        ]
    finally:
        executor.close()


def _same(value: object, expected: object) -> bool:
    if isinstance(value, float) and isinstance(expected, float):
        return math.isclose(value, expected, rel_tol=1e-9) or (math.isnan(value) and math.isnan(expected))
    return value == expected


@pytest.mark.parametrize("at_source", [False, True], ids=["fetched", "at_source"])
def test_checks_give_duckdb_s_values_on_bigquery_s_collated_columns_and_texts(
    tables: Tables,
    caplog: pytest.LogCaptureFixture,
    at_source: bool,  # noqa: FBT001
) -> None:
    """Every check gives the value it has on the same rows in DuckDB, which compares text exactly.

    Under `und:ci`, `= 'ok'` selects 'OK' and `!= 'ok'` drops it, and 'ok' and 'OK' are one distinct value
    (https://github.com/ottogroup/koality/issues/508, https://github.com/ottogroup/koality/issues/756); a text's
    backslash is an escape (https://github.com/ottogroup/koality/issues/938); NaN isn't the largest number
    (https://github.com/ottogroup/koality/issues/754).
    """
    expected = _values(_duckdb_setup(), "", {"collated": "collated", "by_default": "by_default"}, at_source=False)

    with caplog.at_level("WARNING"):
        values = _values(
            tables.setup,
            "bq",
            {"collated": tables.collated, "by_default": tables.by_default},
            at_source=at_source,
        )

    differing = [
        (check, value, wanted)
        for (_, check), value, wanted in zip(_checks(), values, expected, strict=True)
        if not _same(value, wanted)
    ]
    assert differing == []
    # None failed at the source, e.g. REGEXP_CONTAINS of a collated text
    assert "Could not compute aggregates at the source" not in caplog.text


def test_the_collations_are_read_from_information_schema(tables: Tables) -> None:
    """A column's own and the one the table's default collation gave it; none on the others."""
    backend = tables.backend

    assert backend._column_kinds(tables.collated) == {  # noqa: SLF001
        "ci": {"collated"},
        "cs": set(),
        "sku": set(),
        "n": {"FLOAT64"},
    }
    assert backend._column_kinds(tables.by_default) == {"s": {"collated"}}  # noqa: SLF001
    assert not backend.for_table(tables.collated).compares_text_exactly
    assert not backend.for_table(tables.by_default).counts_distinct_exactly


def _one_row(backend: BigQueryBackend, sql: str) -> tuple:
    (row,) = backend.query(sql).fetchall()
    return row


def test_bigquery_reads_texts_as_koality_writes_them(duckdb_bigquery_client: duckdb.DuckDBPyConnection) -> None:
    r"""`'\\d'` is `\d`, as is `r'\d'`; `'''a'''` is `a`; `"x"` is a text; an unknown escape is an error.

    And the filter values koality writes, also for `LIKE`, whose backslash escapes
    (https://github.com/ottogroup/koality/issues/938).
    """
    backend = BigQueryBackend(duckdb_bigquery_client, "bq", None)
    like, equal = backend.format_filter_value("a\\b", "LIKE"), backend.format_filter_value("a\\b", "=")

    assert _one_row(backend, r"SELECT '\\d', r'\d', R'\d', '''a''', 'it\'s', " + '"x", "x\\\\y"') == (
        "\\d",
        "\\d",
        "\\d",
        "a",
        "it's",
        "x",
        "x\\y",
    )
    assert _one_row(backend, f"SELECT 'a\\\\b' = {equal}, 'a\\\\b' LIKE {like}, 'axb' LIKE {like}") == (
        True,
        True,
        False,
    )
    assert _one_row(backend, r"SELECT REGEXP_REPLACE('ab12', '\\d', '')") == ("ab",)
    with pytest.raises(duckdb.Error, match="Illegal escape sequence"):
        backend.query(r"SELECT '\q'")


def test_bigquery_computes_these_expressions_otherwise_than_duckdb(
    duckdb_bigquery_client: duckdb.DuckDBPyConnection,
) -> None:
    """What koality computes in DuckDB instead, or doesn't send, for these.

    NaN: every comparison but `!=` is false, MIN and MAX are NaN (`nan_is_largest`,
    https://github.com/ottogroup/koality/issues/754); `^` is an exclusive or and `%` no operator
    (`computes_otherwise`); `[0]` is the first element (`counts_elements_from_zero`); SAFE_CAST of a timestamp's text
    to a DATE is NULL (`casts_like_duckdb`, https://github.com/ottogroup/koality/issues/455); TO_JSON_STRING tells
    -0 from 0, while COUNT(DISTINCT) doesn't (https://github.com/ottogroup/koality/issues/771).
    """
    backend = BigQueryBackend(duckdb_bigquery_client, "bq", None)
    nan = "IEEE_DIVIDE(0, 0)"

    assert _one_row(
        backend,
        f"SELECT {nan} > 0, {nan} >= 0, {nan} < 0, {nan} = {nan}, {nan} != 1, {nan} IN ({nan})",
    ) == (False, False, False, False, True, False)
    minimum, maximum = _one_row(backend, f"SELECT MIN(x), MAX(x) FROM UNNEST([1.0, {nan}, 2.0]) AS x")  # noqa: S608
    assert math.isnan(minimum)
    assert math.isnan(maximum)
    assert _one_row(backend, "SELECT 5 ^ 3, [10, 20][0], SAFE_CAST('2024-01-10 08:00' AS DATE)") == (6, 10, None)
    with pytest.raises(duckdb.Error, match="Syntax error"):
        backend.query("SELECT 5 % 3")
    minus_zero = "CAST('-0' AS FLOAT64)"
    assert _one_row(
        backend,
        f"SELECT TO_JSON_STRING({minus_zero}), TO_JSON_STRING(0.0), "  # noqa: S608
        f"(SELECT COUNT(DISTINCT x) FROM UNNEST([{minus_zero}, 0.0]) AS x)",
    ) == ("-0", "0", 1)


def test_bigquery_parses_a_date_filter_s_format_as_duckdb(duckdb_bigquery_client: duckdb.DuckDBPyConnection) -> None:
    """PARSE_DATETIME reads the strptime directives koality sends it as DuckDB's strptime does.

    https://github.com/ottogroup/koality/issues/686
    """
    backend = BigQueryBackend(duckdb_bigquery_client, "bq", None)
    cases = [
        ("%d.%m.%Y", "10.01.2024"),
        ("%b %d %Y", "jan 10 2024"),
        ("%y%m%d", "240110"),
        ("%Y-%m-%d", "2024-1-5"),
        ("%Y-%m-%d %H:%M:%S", "2024-01-10 08:00:00"),
    ]

    parsed = _one_row(
        backend,
        "SELECT " + ", ".join(f"PARSE_DATETIME({sql_literal(f)}, {sql_literal(v)})" for f, v in cases),
    )

    local = duckdb.connect()
    strptime = ", ".join(f"strptime({sql_literal(v)}, {sql_literal(f)})" for f, v in cases)
    assert list(parsed) == list(local.execute(f"SELECT {strptime}").fetchall()[0])


def test_a_statement_of_the_bytes_koality_batches_inserts_by_runs(
    duckdb_bigquery_client: duckdb.DuckDBPyConnection,
) -> None:
    """BigQuery takes a query of `MAX_STATEMENT_BYTES`, not one above 1024K characters.

    https://github.com/ottogroup/koality/issues/755
    """
    backend = BigQueryBackend(duckdb_bigquery_client, "bq", None)
    prefix, suffix = "SELECT LENGTH('", "')"
    filler = BigQueryBackend.MAX_STATEMENT_BYTES - len(prefix) - len(suffix)

    assert _one_row(backend, f"{prefix}{'a' * filler}{suffix}") == (filler,)
    with pytest.raises(duckdb.Error, match="The query is too large"):
        backend.query(f"{prefix}{'a' * 1_100_000}{suffix}")
