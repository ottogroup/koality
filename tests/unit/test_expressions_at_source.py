# Copyright (c) 2026 koality maintainers
"""A check of an expression its source computes otherwise is computed in DuckDB on fetched rows, as a filter on one is.

https://github.com/ottogroup/koality/issues/883
"""

from typing import Any

import duckdb
import pytest

from koality.backends import Backend, BigQueryBackend, RedshiftBackend, SnowflakeBackend
from koality.executor import create_checks, source_aggregate
from koality.models import Config

pytestmark = pytest.mark.unit

# INFORMATION_SCHEMA.COLUMN_FIELD_PATHS of ds.orders, which BigQuery's look-up of a quoted name's column reads
COLUMNS = (
    "SELECT * FROM (VALUES ('amount', 'INT64', NULL), ('items', 'ARRAY<INT64>', NULL), ('ts', 'TIMESTAMP', NULL)) "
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
