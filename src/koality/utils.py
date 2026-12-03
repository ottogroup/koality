# Copyright (c) 2026 koality maintainers
"""Utility functions for koality data quality checks."""

import contextlib
import datetime as dt
import math
import re
from ast import literal_eval
from collections.abc import Iterable
from logging import getLogger
from typing import Any

import duckdb

from koality.exceptions import DatabaseError
from koality.models import DatabaseProvider

log = getLogger(__name__)


def identify_database_provider(
    duckdb_client: duckdb.DuckDBPyConnection,
    database_accessor: str,
) -> DatabaseProvider:
    """Identify the database provider type from a DuckDB database accessor.

    Args:
        duckdb_client: DuckDB client connection.
        database_accessor: The name of the attached database.

    Returns:
        DatabaseProvider with type information (e.g., 'bigquery', 'postgres').

    Raises:
        DatabaseError: If the database accessor is not found in DuckDB databases.

    """
    # Check if the database accessor is of type bigquery
    result = duckdb_client.query(f"SELECT * FROM duckdb_databases() WHERE database_name = '{database_accessor}'")  # noqa: S608
    column_names = [desc[0] for desc in result.description]
    rows = result.fetchall()
    if not rows:
        msg = f"Database accessor '{database_accessor}' not found in duckdb databases."
        raise DatabaseError(msg)
    return DatabaseProvider(**dict(zip(column_names, rows[0], strict=False)))


_FULLY_QUALIFIED_PARTS = 3
# One part of a dotted name: a double-quoted identifier ("" escapes a quote) or non-empty plain text up to the
# next dot that doesn't start with a quote, even after whitespace (so an unbalanced quote is rejected)
_NAME_PART = re.compile(r'"((?:[^"]|"")*)"|([^".][^.]*)')


def quote_identifier(name: str) -> str:
    """Quote `name` as a SQL identifier, escaping embedded double quotes."""
    return '"' + name.replace('"', '""') + '"'


def split_table_name(table: str) -> list[str]:
    """Split a dotted table name into its parts; double-quoted parts may contain dots.

    Example:
        >>> split_table_name('sales."my.orders"')
        ['sales', 'my.orders']

    """
    parts: list[str] = []
    pos = 0
    while True:
        match = _NAME_PART.match(table, pos)
        if (
            match is None
            or (match.end() < len(table) and table[match.end()] != ".")
            or match.group(1) == ""
            or (match.group(1) is None and (not match.group(2).strip() or match.group(2).lstrip().startswith('"')))
        ):
            msg = f"Invalid table name: {table!r}"
            raise ValueError(msg)
        quoted, plain = match.group(1), match.group(2)
        parts.append(quoted.replace('""', '"') if quoted is not None else plain.strip())
        pos = match.end()
        if pos >= len(table):
            return parts
        pos += 1


def qualify_table_name(database_accessor: str, table: str) -> str:
    """Return a quoted reference to `table` inside the attached `database_accessor` catalog.

    Each dot-separated part is quoted separately; quote a part that contains a dot, e.g. '"my.orders"'.
    Accepted forms:
        - "orders" -> "accessor"."orders" (catalog's default schema)
        - "sales.orders" -> "accessor"."sales"."orders"
        - "accessor.orders" -> "accessor"."orders"
        - "catalog.schema.orders" -> used as given
    Without an accessor, the parts are only quoted.

    Example:
        >>> qualify_table_name("warehouse", "sales.orders")
        '"warehouse"."sales"."orders"'

    """
    catalog, rest = split_catalog(database_accessor, table)
    catalog = catalog or database_accessor
    return ".".join(quote_identifier(part) for part in ([catalog] if catalog else []) + rest)


def split_catalog(database_accessor: str, table: str) -> tuple[str | None, list[str]]:
    """Split `table` into its catalog (None if it names none) and the remaining name parts.

    A two-part name counts as `catalog.table` only if its first part is the accessor; otherwise it is
    `schema.table`. Three or more parts always start with the catalog.

    Example:
        >>> split_catalog("warehouse", "warehouse.orders")
        ('warehouse', ['orders'])
        >>> split_catalog("warehouse", "sales.orders")
        (None, ['sales', 'orders'])

    """
    parts = split_table_name(table)
    names_accessor = bool(database_accessor) and parts[0].lower() == database_accessor.lower()
    if len(parts) >= _FULLY_QUALIFIED_PARTS or (len(parts) == _FULLY_QUALIFIED_PARTS - 1 and names_accessor):
        return parts[0], parts[1:]
    return None, parts


def execute_query(
    query: str,
    duckdb_client: duckdb.DuckDBPyConnection,
    database_accessor: str | None,
    database_provider: DatabaseProvider | None,
) -> duckdb.DuckDBPyRelation:
    """Execute a query, using bigquery_query() if the accessor is a BigQuery database.

    This handles the limitation where BigQuery's Storage Read API cannot read views.
    When a BigQuery accessor is detected, the query is wrapped in bigquery_query()
    which uses the Jobs API instead.

    Note: bigquery_query() only works for SELECT queries. Write operations
    (INSERT, CREATE, UPDATE, DELETE) use standard DuckDB execution with the accessor prefix.
    """
    if database_provider:
        if database_provider.type == "bigquery":
            # Check if this is a write operation
            query_upper = query.strip().upper()
            is_write_operation = query_upper.startswith(("INSERT", "CREATE", "UPDATE", "DELETE", "DROP", "ALTER"))

            # Use dollar-quoting to avoid escaping issues with single quotes in the query
            if is_write_operation:
                # Use bigquery_execute for write operations
                wrapped_query = f"CALL bigquery_execute('{database_accessor}', $bq${query}$bq$)"
            else:
                # Use bigquery_query for read operations (supports views)
                wrapped_query = f"SELECT * FROM bigquery_query('{database_accessor}', $bq${query}$bq$)"  # noqa: S608

            return duckdb_client.query(wrapped_query)
        log.info("Database is of type '%s'. Using standard query execution.", database_provider.type)

    return duckdb_client.query(query)


def parse_date(date: str) -> str:
    """Parse a date string to an ISO format date.

    Supports relative terms like "today", "yesterday", or "tomorrow",
    actual dates, or relative dates with offsets like "today-2", "yesterday+1".

    Args:
        date: The date string to be parsed. Supports:
            - "today", "yesterday", "tomorrow"
            - "today+N", "today-N" (e.g., "today-2" for 2 days ago)
            - "yesterday+N", "yesterday-N" (e.g., "yesterday-2" for 3 days ago)
            - "tomorrow+N", "tomorrow-N"
            - ISO format dates like "2023-01-15"

    """
    date = str(date).lower()

    # Handle relative dates with optional offset: today, yesterday, tomorrow with +/- N
    if regex_match := re.match(r"(today|yesterday|tomorrow)([+-]\d+)?$", date):
        base = regex_match[1]
        offset_str = regex_match[2]
        offset_days = int(offset_str) if offset_str else 0

        if base == "yesterday":
            offset_days -= 1
        elif base == "tomorrow":
            offset_days += 1

        return (dt.datetime.now(tz=dt.UTC) + dt.timedelta(days=offset_days)).date().isoformat()

    # Handle ISO format dates
    return dt.datetime.fromisoformat(date).date().isoformat()


def to_set(value: object) -> set[Any]:
    """Convert the input value to a set.

    The special case of one single string is also covered. Duplicates are also
    removed and for deterministic behavior, the values are sorted.

    Convert input as follows:
    - 1 -> {1}
    - True -> {True}
    - "toys" / '"toys"' -> {"toys"}
    - ("toys") / '("toys")' -> {"toys"}
    - ("toys", "shirt") / '("toys", "shirt")' -> {"shirt", "toys"}
    - ["toys"] -> {"toys"}
    - {"toys"} -> {"toys"}

    """
    if isinstance(value, str):
        with contextlib.suppress(ValueError):
            value = literal_eval(value)
    if not isinstance(value, Iterable) or isinstance(value, (str, bytes)):
        return {value}
    if isinstance(value, set):
        return value
    return set(value)


def substitute_variables(text: str, variables: dict[str, str]) -> str:
    """Substitute ${VAR} placeholders in text with variable values.

    Args:
        text: The text containing ${VAR} placeholders to substitute.
        variables: Dict of variable name -> value mappings.

    Returns:
        The text with all ${VAR} placeholders substituted.

    Raises:
        ValueError: If a variable is referenced but not defined.

    Example:
        >>> substitute_variables("project=${PROJECT_ID}", {"PROJECT_ID": "my-project"})
        'project=my-project'

    """
    # Find all ${VAR} patterns
    pattern = re.compile(r"\$\{([a-zA-Z_][a-zA-Z0-9_]*)\}")

    def replace(match: re.Match) -> str:
        var_name = match.group(1)
        if var_name not in variables:
            msg = (
                f"Variable '${{{var_name}}}' is not defined. "
                f"Provide it via --database_setup_variable {var_name}=<value>"
            )
            raise ValueError(msg)
        return variables[var_name]

    return pattern.sub(replace, text)


def format_threshold(value: float | None) -> str:
    """Format threshold values for SQL insertion, handling infinity appropriately.

    Args:
        value: The threshold value to format (can be None, finite, or infinite).

    Returns:
        String representation suitable for SQL VALUES clause:
        - "NULL" for None
        - "'+Infinity'" for positive infinity
        - "'-Infinity'" for negative infinity
        - String representation for finite numbers

    Example:
        >>> format_threshold(None)
        'NULL'
        >>> format_threshold(float('inf'))
        "'+Infinity'"
        >>> format_threshold(float('-inf'))
        "'-Infinity'"
        >>> format_threshold(42.5)
        '42.5'

    """
    if value is None:
        return "NULL"
    if math.isinf(value):
        if value > 0:
            return "CAST('+Infinity' AS {numeric_type})"
        return "CAST('-Infinity' AS {numeric_type})"
    return str(value)


def format_filter_value(
    value: str | float | list | tuple | set,
    operator: str,
) -> str:
    """Format a filter value for SQL based on the operator.

    Args:
        value: The filter value (can be a single value or list for IN/NOT IN).
        operator: The SQL operator being used.

    Returns:
        Formatted SQL value string.

    """
    if operator in ("IN", "NOT IN"):
        if isinstance(value, (list, tuple, set)):
            formatted_values = ", ".join(str(v) if isinstance(v, (int, float)) else f"'{v}'" for v in value)
            return f"({formatted_values})"
        return f"('{value}')" if not isinstance(value, (int, float)) else f"({value})"

    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return str(value)

    return f"'{value}'"
