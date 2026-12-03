# Copyright (c) 2026 koality maintainers
"""Backend for BigQuery, attached through DuckDB's community `bigquery` extension."""

import datetime as dt
from collections.abc import Mapping
from types import MappingProxyType
from typing import ClassVar

import duckdb

from koality.backends.base import Backend, result_columns
from koality.exceptions import DatabaseError
from koality.utils import format_filter_value, literal_with, sql_literal

_WRITE_STATEMENTS = ("INSERT", "CREATE", "UPDATE", "DELETE", "MERGE", "TRUNCATE", "DROP", "ALTER")


def _bigquery_quote(text: str) -> str:
    escaped = text.replace("\\", "\\\\").replace("'", "\\'").replace("\n", "\\n").replace("\r", "\\r")
    return f"'{escaped}'"


def bigquery_literal(value: object) -> str:
    r"""Return `value` as a BigQuery SQL literal.

    Strings are single-quoted with backslash escapes (BigQuery does not accept doubled quotes), and
    infinite or NaN floats are cast from their string form, as BigQuery has no literal for them.
    For example, `O'Brien` becomes `'O\'Brien'` and `-inf` becomes `CAST('-Infinity' AS FLOAT64)`.
    """
    return literal_with(value, _bigquery_quote, "FLOAT64")


class BigQueryBackend(Backend):
    """Runs SQL in BigQuery itself, through `bigquery_query` (reads, which supports views) and `bigquery_execute`.

    `table` and `result_table` are passed to BigQuery as written (`dataset.table` or `project.dataset.table`),
    and filter values are written as BigQuery literals. `query_options` are named arguments passed to every
    `bigquery_query` call; a subclass setting it to `{"use_rest_api": True}` reads results through the REST API
    instead of the Storage Read API (e.g. for an emulator, or without permission to create read sessions).
    """

    type: ClassVar[str] = "bigquery"
    query_options: ClassVar[Mapping[str, object]] = MappingProxyType({})

    def table_ref(self, table: str) -> str:
        """Return `table` in backticks, as BigQuery resolves it."""
        return f"`{table}`"

    def format_filter_value(self, value: object, operator: str) -> str:
        """Format a filter value as a BigQuery literal."""
        if operator in ("LIKE", "NOT LIKE") and isinstance(value, str):
            # BigQuery's LIKE treats a backslash as an escape, DuckDB's (where checks run) does not:
            # escape it so BigQuery matches the same rows as the checks
            value = value.replace("\\", "\\\\")
        return format_filter_value(value, operator, literal=bigquery_literal)

    def query(self, sql: str) -> duckdb.DuckDBPyRelation:
        """Run `sql` in BigQuery: `bigquery_execute` for statements that write, `bigquery_query` otherwise."""
        # Dollar-quote the query, with a tag that cannot occur in it (e.g. inside a filter value);
        # "$tag" rather than "$tag$" also excludes a query ending in "$tag", which would close early
        tag = "bq"
        while f"${tag}" in sql:
            tag += "_"
        accessor = sql_literal(self.database_accessor)
        if sql.strip().upper().startswith(_WRITE_STATEMENTS):
            return self.duckdb_client.query(f"CALL bigquery_execute({accessor}, ${tag}${sql}${tag}$)")
        options = "".join(f", {name} := {sql_literal(value)}" for name, value in self.query_options.items())
        return self.duckdb_client.query(f"SELECT * FROM bigquery_query({accessor}, ${tag}${sql}${tag}${options})")  # noqa: S608

    def write_results(self, result_table: str, rows: list[dict], identifier_column: str, now: dt.datetime) -> str:
        """Append `rows` to `result_table` through BigQuery, with values as escaped BigQuery literals."""
        columns = result_columns(
            identifier_column,
            {"date": "DATE", "text": "STRING", "float": "FLOAT64", "timestamp": "TIMESTAMP"},
        )
        column_definitions = ", ".join(f"`{name}` {type_}" for name, type_ in columns.items())
        column_list = ", ".join(f"`{name}`" for name in columns)
        values = ", ".join(
            "("
            + ", ".join(bigquery_literal(str(now) if name == "INSERT_TIMESTAMP" else row.get(name)) for name in columns)
            + ")"
            for row in rows
        )
        try:
            self.query(f"CREATE TABLE IF NOT EXISTS {result_table} ({column_definitions})")
        except duckdb.Error as e:
            msg = f"Could not create or replace table {result_table}"
            raise DatabaseError(msg) from e
        try:
            self.query(f"INSERT INTO {result_table} ({column_list}) VALUES {values}")  # noqa: S608
        except duckdb.Error as e:
            msg = f"Could not insert rows into table {result_table}"
            raise DatabaseError(msg) from e
        return f"{self.database_accessor}.{result_table}"
