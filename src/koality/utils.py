# Copyright (c) 2026 koality maintainers
"""Utility functions for koality data quality checks."""

import contextlib
import datetime as dt
import difflib
import functools
import itertools
import json
import logging
import math
import os
import re
import threading
import traceback
import urllib.parse
from ast import literal_eval
from collections.abc import Callable, Collection, Generator, Iterable, Mapping
from contextvars import ContextVar
from logging import getLogger
from pathlib import Path
from typing import Any, Literal, Self

import duckdb

from koality.exceptions import DatabaseError
from koality.models import VARIABLE_PATTERN, DatabaseProvider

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
    result = duckdb_client.query(
        # As DuckDB resolves a catalog's name, in any case (https://github.com/ottogroup/koality/issues/431)
        f"SELECT * FROM duckdb_databases() WHERE lower(database_name) = lower({sql_literal(database_accessor)})",  # noqa: S608
    )
    column_names = [desc[0] for desc in result.description]
    rows = result.fetchall()
    if not rows:
        # Naming the databases it may be (https://github.com/ottogroup/koality/issues/659)
        attached = ", ".join(attached_databases(duckdb_client)) or "none"
        msg = f"Database accessor '{database_accessor}' isn't an attached database; attached databases: {attached}."
        raise DatabaseError(msg)
    return DatabaseProvider(**dict(zip(column_names, rows[0], strict=False)))


# The file of an ATTACH: ATTACH [OR REPLACE] [DATABASE] [IF NOT EXISTS] '<path>' (or "<path>")
_ATTACHED_FILE = re.compile(
    r"""\bATTACH\s+(?:OR\s+REPLACE\s+)?(?:DATABASE\s+)?(?:IF\s+NOT\s+EXISTS\s+)?(?:'((?:[^']|'')*)'|"((?:[^"]|"")*)")""",
    re.IGNORECASE,
)


@contextlib.contextmanager
def warning_of_created_databases(database_setup: str, masked_values: Iterable[str] = ()) -> Generator[None]:
    """Warn of each file, named by a relative path, that an ATTACH of `database_setup` created while it ran.

    Also if it then failed, e.g. reading a table of the new database. A relative path is relative to the working
    directory, not to the configuration's file: run from another directory, DuckDB creates a new, empty database rather
    than reading the one meant (https://github.com/ottogroup/koality/issues/656). Not of another source's (e.g. `md:`,
    `s3://`, `postgres:`, or a connection string), but of a local file's with a prefix (`sqlite:`, `ducklake:`).
    `masked_values` are masked in the warning, also as the path shown has them (see `Path`).
    """

    def without_prefix(path: str) -> str:
        return re.sub(r"^(?:(?:sqlite|ducklake|duckdb):)+", "", path, flags=re.IGNORECASE)

    paths = [
        Path(path)
        for match in _ATTACHED_FILE.finditer(database_setup)
        # Without a local file's prefix; another one (of two or more letters, unlike a Windows drive's) isn't a file
        if (
            path := without_prefix(
                match.group(1).replace("''", "'") if match.group(1) is not None else match.group(2).replace('""', '"'),
            )
        )
        and not re.match(r"^[A-Za-z][\w+.-]+:", path)
        and not Path(path).is_absolute()
    ]
    # Once each, e.g. attached again after a DETACH
    missing = [path for path in dict.fromkeys(paths) if not _exists(path)]
    masked_values = [shown for value in masked_values for shown in (value, str(Path(without_prefix(value))))]
    try:
        yield
    finally:
        for path in missing:
            if _exists(path):
                log.warning(
                    "database_setup's ATTACH created the new database file %s: a relative path is relative to the "
                    "directory koality runs in, not to the configuration's file. If the database was meant to exist, "
                    "run koality there or give the path from this directory or an absolute one; attach a database "
                    "you only read with (READ_ONLY), so a missing file is an error",
                    mask_values(f"'{path}' in {Path.cwd()}", masked_values),
                )


def _exists(path: Path) -> bool:
    """Return whether the file `path` exists, False if it can't be a file's (e.g. a long connection string)."""
    try:
        return path.exists()
    except (OSError, ValueError):
        return False


def attached_databases(duckdb_client: duckdb.DuckDBPyConnection) -> list[str]:
    """Return the names of the databases attached to `duckdb_client`, e.g. by database_setup.

    Not DuckDB's own (`system`, `temp` and the connection's in-memory database `memory`, also after a `USE` of
    another), nor koality's staging catalog; the connection's database file is.

    Examples:
        >>> client = duckdb.connect()
        >>> _ = client.execute("ATTACH ':memory:' AS shop; USE shop")
        >>> attached_databases(client)
        ['shop']

    """
    rows = duckdb_client.execute(
        "SELECT database_name FROM duckdb_databases() WHERE NOT internal AND NOT starts_with(database_name, "
        "'koality_stage_') "
        # The connection's own database is the first one attached
        "AND NOT (path IS NULL AND database_oid = "
        "(SELECT min(database_oid) FROM duckdb_databases() WHERE NOT internal)) "
        "ORDER BY database_name",
    ).fetchall()
    return [name for (name,) in rows]


_FULLY_QUALIFIED_PARTS = 3
# One part of a dotted name: a double-quoted identifier ("" escapes a quote) or a backtick-quoted one (`` escapes a
# backtick), with whitespace around it, or non-empty plain text up to the next dot that doesn't start with a quote,
# even after whitespace (so an unbalanced quote is rejected)
_NAME_PART = re.compile(r'\s*(?:"((?:[^"]|"")*)"|`((?:[^`]|``)*)`)\s*|([^".`][^.]*)')


def quote_identifier(name: str) -> str:
    """Quote `name` as a SQL identifier, escaping embedded double quotes."""
    return '"' + name.replace('"', '""') + '"'


@functools.lru_cache(maxsize=1024)
def has_unterminated_name(column: str) -> bool:
    """Return whether DuckDB's parser reads `column` with an unterminated quoted name (identifier), e.g. `"my col`.

    Not a quote in a literal of any kind (e.g. `$$"$$`), or an expression of a quoted name (`"id"::VARCHAR`).

    Examples:
        >>> has_unterminated_name('"my col'), has_unterminated_name('info.channel"'), has_unterminated_name('"my col"')
        (True, True, False)

    """
    if '"' not in column and "`" not in column:
        return False
    try:
        with duckdb.connect() as connection:
            (error,) = connection.execute(
                "SELECT json_extract_string(json_serialize_sql($sql), '$.error_message')",
                {"sql": f"SELECT {column}"},
            ).fetchone()  # ty:ignore[not-iterable]
    except duckdb.Error:
        # e.g. of a lone surrogate, which DuckDB can't take
        return False
    return bool(error) and error.startswith("unterminated quoted identifier")


def split_table_name(table: str) -> list[str]:
    """Split a dotted table name into its parts; quoted parts (double quotes or backticks) may contain dots.

    Whitespace around the dots is ignored, as in SQL (https://github.com/ottogroup/koality/issues/296).

    Examples:
        >>> split_table_name('sales."my.orders"')
        ['sales', 'my.orders']
        >>> split_table_name("`meta` . shop")
        ['meta', 'shop']

    """
    parts: list[str] = []
    pos = 0
    while True:
        match = _NAME_PART.match(table, pos)
        quoted, backticked, plain = match.groups() if match else (None, None, None)
        if (
            match is None
            or (match.end() < len(table) and table[match.end()] != ".")
            or "" in (quoted, backticked)
            or (plain is not None and (not plain.strip() or plain.lstrip().startswith(('"', "`"))))
        ):
            msg = f"Invalid table name: {table!r}"
            raise ValueError(msg)
        if quoted is not None:
            parts.append(quoted.replace('""', '"'))
        else:
            parts.append(backticked.replace("``", "`") if backticked is not None else str(plain).strip())
        pos = match.end()
        if pos >= len(table):
            return parts
        pos += 1


def flat_column(column: str) -> str:
    """Return the name of a struct field column (`a.b`) as the executor fetches it: its parts joined by underscores.

    A name with a quoted part is quoted, so that it stays a valid name (https://github.com/ottogroup/koality/issues/291);
    a name without a dot is returned as it is.

    Examples:
        >>> flat_column("meta.shop")
        'meta_shop'
        >>> flat_column('"meta".shop')
        '"meta_shop"'
        >>> flat_column("shop")
        'shop'

    """
    if "." not in column:
        return column
    try:
        parts = split_table_name(column)
    except ValueError:
        return column.replace(".", "_")
    flat = "_".join(part.replace(".", "_") for part in parts)
    # Quoted also with a backtick-quoted part; spaces around a dot are dropped
    # (https://github.com/ottogroup/koality/issues/296)
    return quote_identifier(flat) if any(quote in column for quote in '"`') else flat


_PLAIN_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_$]*")


@functools.cache
def _duckdb_reserved_words() -> frozenset[str]:
    """Return DuckDB's keywords that can't be a column's unquoted name, e.g. `order`, `group` or `left`.

    Its reserved keywords and its type/function name keywords (e.g. `left`, `right`, `join`, `like`), which a column
    reference can't use either.
    """
    with duckdb.connect() as connection:
        rows = connection.execute(
            "SELECT keyword_name FROM duckdb_keywords() WHERE keyword_category IN ('reserved', 'type_function')",
        ).fetchall()
    return frozenset(name.lower() for (name,) in rows)


def quote_reserved(
    column: str,
    reserved: Collection[str] | None = None,
    quote: Callable[[str], str] = quote_identifier,
) -> str:
    """Return `column` with each part that is a DuckDB reserved keyword quoted, e.g. `"order"` or `info."group"`.

    Other names stay as written, also a quoted one, so a configured column can be named like a keyword
    (https://github.com/ottogroup/koality/issues/207). Another database's keywords (lowercase) and quoting can be
    given instead, e.g. BigQuery's with backticks.

    Examples:
        >>> quote_reserved("order")
        '"order"'
        >>> quote_reserved("info.group")
        'info."group"'
        >>> quote_reserved("shop_code")
        'shop_code'

    """
    parts = column.split(".")
    if not all(_PLAIN_NAME.fullmatch(part) for part in parts):
        return column
    keywords = _duckdb_reserved_words() if reserved is None else reserved
    return ".".join(quote(part) if part.lower() in keywords else part for part in parts)


def column_name_part(column: str) -> str:
    """Return the last part of a column's name for a metric name, unquoted: `x` of `meta.x` or `meta."x"`.

    In a quoted name, characters other than letters, digits and underscores become underscores, and one starting with
    a digit gets a leading underscore, so that the metric name stays a name
    (https://github.com/ottogroup/koality/issues/294). So in an expression whose last part isn't a name (`items[1].x`
    keeps `x`), which is all of the name (https://github.com/ottogroup/koality/issues/916).

    Examples:
        >>> column_name_part('meta."x"')
        'x'
        >>> column_name_part('"my.amount"')
        'my_amount'
        >>> column_name_part('"1st"')
        '_1st'
        >>> column_name_part("upper(code)"), column_name_part("items[1].x")
        ('upper_code', 'x')

    """
    part = _last_name_part(column)
    # As before where it's a name in DuckDB's SQL, the start of the metric name: also with `$`, `€` or a combining mark
    if column == "*" or is_column_path(column) or _is_name_start(part):
        return part
    name = re.sub(r"\W+", "_", column).strip("_") or "expression"
    return f"_{name}" if name[:1].isdigit() else name


def _is_name_start(part: str) -> bool:
    """Return whether DuckDB reads `part`, with a metric name's rest after it, as a name (`amount_€`, not `5`)."""
    try:
        return [type_ for _, type_ in duckdb.tokenize(f"{part}_x")] == [duckdb.token_type.identifier]
    except (duckdb.Error, TypeError, ValueError):
        # Text DuckDB can't take, e.g. a lone surrogate
        return False


def _last_name_part(column: str) -> str:
    """Return the last part of `column`'s name, a quoted one's other characters as underscores (`column_name_part`)."""
    try:
        last = split_table_name(column)[-1]
    except ValueError:
        return column.rsplit(".", maxsplit=1)[-1]
    if not any(quote in column for quote in '"`'):
        return last
    name = re.sub(r"\W", "_", last)
    return f"_{name}" if name[:1].isdigit() else name


def identifier_column_name(column: str) -> str:
    """Return the result field an identifier filter's `column` names (identifier_format: column_name), upper-cased.

    As written (`meta.shop` is `META.SHOP`), but quoted parts unquoted, as in a metric name (`column_name_part`)
    (https://github.com/ottogroup/koality/issues/420).

    Examples:
        >>> identifier_column_name('"shop id"'), identifier_column_name("meta.shop")
        ('SHOP_ID', 'META.SHOP')

    """
    if not any(quote in column for quote in '"`'):
        return column.upper()
    try:
        parts = split_table_name(column)
    except ValueError:
        return column.upper()
    names = (re.sub(r"\W", "_", part) for part in parts)
    return ".".join(f"_{name}" if name[:1].isdigit() else name for name in names).upper()


#: Operators written apart from the column and value in a result's identifier (`shop IN (AT, DE)`); the others are
#: joined to them (`shop!=DE`)
_WORD_OPERATORS = frozenset({"IN", "NOT IN", "LIKE", "NOT LIKE"})


def identifier_selects(config: Mapping[str, Any]) -> bool:
    """Return whether an identifier filter selects rows, as `assemble_where_statement` writes it.

    It doesn't (it only names the results) without a column, or without a value (or with `"*"`), unless with `!=`
    (IS NOT NULL) or as the NULL value of an `each` with `value: "*"` (`is_null`, IS NULL,
    https://github.com/ottogroup/koality/issues/538).

    Examples:
        >>> identifier_selects({"column": "shop", "value": "DE"}), identifier_selects({"column": "shop"})
        (True, False)
        >>> identifier_selects({"column": "shop", "operator": "!="})
        True
        >>> identifier_selects({"column": "shop", "is_null": True})
        True

    """
    value = config.get("value")
    if not config.get("column") or (isinstance(value, str) and value == "*"):
        return False
    return value is not None or config.get("operator", "=") == "!=" or bool(config.get("is_null"))


def identifier_name(
    filter_name: str,
    config: Mapping[str, Any],
    identifier_format: str = "identifier",
    placeholder: str = "ALL",
) -> tuple[str, str]:
    """Return the result's identifier column and identifier of the identifier filter `filter_name` (its `config`).

    With `identifier_format: identifier` the identifier column is `IDENTIFIER` and the identifier `column=value`; with
    `filter_name` or `column_name` the column is the filter's name or its column, upper-cased, and the identifier the
    value. An operator other than `=` is part of the name (https://github.com/ottogroup/koality/issues/608), joined
    to the value (`!=`, `<`, `<=`, `>`, `>=`) or apart from it (`IN`, `NOT IN`, `LIKE`, `NOT LIKE`), with a list as
    `(AT, DE)`, sorted and without duplicates. `value: null` with `!=` (IS NOT NULL) is `!=NULL`, the NULL value of an
    `each` (`is_null`, IS NULL) `=NULL`; a filter that only names the results (no column, no value, or `"*"`) is named
    with `=`, without a value as `placeholder`.

    Examples:
        >>> identifier_name("shop", {"column": "shop", "value": "DE"})
        ('IDENTIFIER', 'shop=DE')
        >>> identifier_name("shop", {"column": "shop", "value": "DE", "operator": "!="})
        ('IDENTIFIER', 'shop!=DE')
        >>> identifier_name("shop", {"column": "shop", "value": ["DE", "AT"], "operator": "IN"})
        ('IDENTIFIER', 'shop IN (AT, DE)')
        >>> identifier_name("shop_id", {"column": "shop", "value": "D%", "operator": "LIKE"}, "filter_name")
        ('SHOP_ID', 'LIKE D%')
        >>> identifier_name("shop_id", {"column": "shop", "operator": "!="}, "column_name")
        ('SHOP', '!=NULL')
        >>> identifier_name("shop_id", {"column": "shop"}, "column_name")
        ('SHOP', 'ALL')
        >>> identifier_name("shop", {"column": "shop", "is_null": True})
        ('IDENTIFIER', 'shop=NULL')

    """
    value = config.get("value")
    column = config.get("column") or ""
    operator = config.get("operator") or "="
    if value is None and column and config.get("is_null"):
        # The rows whose column is NULL, a value of its own (https://github.com/ottogroup/koality/issues/538)
        operator, value = "=", "NULL"
    elif value is None and operator == "!=" and column:
        # It selects the rows whose column isn't NULL, not every row: named so, its results aren't those of a check
        # over every row (https://github.com/ottogroup/koality/issues/593)
        value = "NULL"
    elif value is None:
        # No specific value: every identifier
        operator, value = "=", placeholder
    elif not column or (isinstance(value, str) and value == "*"):
        # Every identifier as well: it selects no rows, whatever the operator
        operator = "="
    if isinstance(value, (list, tuple, set, frozenset)) or operator in ("IN", "NOT IN"):
        # Sorted and without duplicates, as written in SQL a list of one value (`format_filter_value`): the same
        # values in another order (or a set's, which changes between runs) give the same name
        values = value if isinstance(value, (list, tuple, set, frozenset)) else [value]
        # Of each type, as SQL tells them apart (True isn't 1)
        unique = {(type(item), item): item for item in values}.values()
        text = "(" + ", ".join(str(item) for item in sorted_values(unique)) + ")"
    else:
        text = str(value)
    separator = " " if operator in _WORD_OPERATORS else ""
    condition = text if operator == "=" else f"{operator}{separator}{text}"

    if identifier_format == "identifier":
        return "IDENTIFIER", f"{column}{separator}{operator}{separator}{text}" if column else condition
    if identifier_format == "filter_name":
        return filter_name.upper(), condition
    # column_name
    return (identifier_column_name(column) if column else "IDENTIFIER"), condition


def qualify_table_name(database_accessor: str, table: str) -> str:
    """Return a quoted reference to `table` inside the attached `database_accessor` catalog.

    Each dot-separated part is quoted separately; quote a part that contains a dot, e.g. '"my.orders"'.
    Accepted forms:

    - "orders" -> "accessor"."orders" (catalog's default schema)
    - "sales.orders" -> "accessor"."sales"."orders"
    - "accessor.orders" -> "accessor"."orders"
    - "catalog.schema.orders" -> used as given

    Without an accessor, the parts are only quoted.

    Examples:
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

    Examples:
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
    """Run `query` against the attached database `database_provider` (on the connection if there is none).

    Delegates to the database's backend (see `koality.backends`), e.g. BigQuery runs it through
    `bigquery_query` / `bigquery_execute`.

    Raises:
        duckdb.ParserException: If `query` has several statements, on the connection: DuckDB would run each and return
            the last one's result, e.g. of a check made in Python with a semicolon in a column, which a configuration
            rejects (https://github.com/ottogroup/koality/issues/792).

    """
    if database_provider is None:
        if ";" in query and len(duckdb_client.extract_statements(query)) > 1:
            msg = "Parser Error: a semicolon (e.g. in a column) ends the query, followed by another statement"
            raise duckdb.ParserException(msg)
        return duckdb_client.query(query)
    from koality.backends import backend_for  # noqa: PLC0415 - backends import this module

    return backend_for(duckdb_client, database_accessor or "", database_provider).query(query)


#: DuckDB's names (`typeof`) of a timestamp with a time zone: of microseconds and, since DuckDB 2, of nanoseconds, e.g.
#: of an Arrow timestamp with nanoseconds (https://github.com/ottogroup/koality/issues/828)
ZONED_TYPES = ("TIMESTAMP WITH TIME ZONE", "TIMESTAMPTZ_NS")


def is_zoned_sql(column: str) -> str:
    """Return whether `column` is a timestamp with a time zone (`ZONED_TYPES`), as DuckDB SQL.

    Examples:
        >>> is_zoned_sql("ts")
        "typeof(ts) IN ('TIMESTAMP WITH TIME ZONE', 'TIMESTAMPTZ_NS')"

    """
    return f"typeof({column}) IN ({', '.join(sql_literal(type_) for type_ in ZONED_TYPES)})"


def fetch_rows(relation: duckdb.DuckDBPyRelation) -> list[tuple]:
    """Return the rows of `relation`, a timestamp with a time zone with its offset in the session's time zone.

    Its local time and offset computed in SQL: DuckDB would hand it over through Python's zoneinfo, which has no time
    zone database on Windows without the tzdata package, not even for UTC
    (https://github.com/ottogroup/koality/issues/724).
    """
    if not isinstance(relation, duckdb.DuckDBPyRelation):
        # E.g. a third party's backend's result
        return relation.fetchall()
    types = [str(type_) for type_ in relation.types]
    count = len(types)
    zoned = [index for index, type_ in enumerate(types) if type_ in ZONED_TYPES]
    # One within a list or struct, as its text
    nested = {index for index, type_ in enumerate(types) if any(name in type_ for name in ZONED_TYPES)} - set(zoned)
    if not zoned and not nested:
        return relation.fetchall()
    # By position: a result may have two columns of one name; the offsets after the columns
    columns = [
        # Cut to microseconds, as DuckDB hands nanoseconds to Python, not rounded
        f"CAST(date_trunc('microsecond', #{index + 1}) AS TIMESTAMP)"
        if types[index] == "TIMESTAMPTZ_NS"
        else f"CAST(#{index + 1} AS TIMESTAMP)"
        if index in zoned
        else f"CAST(#{index + 1} AS VARCHAR)"
        if index in nested
        else f"#{index + 1}"
        for index in range(count)
    ]
    columns += [f"date_part('timezone', #{index + 1})" for index in zoned]
    rows = []
    for row in relation.project(", ".join(columns)).fetchall():
        values = list(row[:count])
        for index, offset in zip(zoned, row[count:], strict=True):
            if isinstance(values[index], dt.datetime) and offset is not None:
                values[index] = values[index].replace(tzinfo=dt.timezone(dt.timedelta(seconds=offset)))
        rows.append(tuple(values))
    return rows


#: The day of the run being set up, see `fixed_run_day`
_RUN_DAY: ContextVar[dt.date | None] = ContextVar("run_day", default=None)
#: The time zone of the run's days, see `fixed_time_zone`
_TIME_ZONE: ContextVar[str | None] = ContextVar("time_zone", default=None)


def run_time_zone() -> str | None:
    """Return the time zone of the run's days (the config's `time_zone`) that `fixed_time_zone` set; None for UTC."""
    return _TIME_ZONE.get()


@contextlib.contextmanager
def fixed_time_zone(time_zone: str | None) -> Generator[str | None]:
    """Within this context, the run's days (`run_day`, today) are of `time_zone` (an IANA name), or UTC if None.

    https://github.com/ottogroup/koality/issues/687

    Examples:
        >>> with fixed_time_zone("Pacific/Kiritimati"):
        ...     run_time_zone()
        'Pacific/Kiritimati'

    """
    token = _TIME_ZONE.set(time_zone)
    try:
        yield time_zone
    finally:
        _TIME_ZONE.reset(token)


#: A connection of its own for `_in_duckdb`, the process it was made in (a forked one makes another), and its lock: a
#: DuckDB connection isn't for concurrent queries
_zone_connection: tuple[int, duckdb.DuckDBPyConnection] | None = None
_zone_lock = threading.Lock()


def _in_duckdb(sql: str, parameters: list[object]) -> Any:  # noqa: ANN401
    """Return the value of `sql` with `parameters`, computed in DuckDB, whose time zones (ICU's) every platform has.

    Not with Python's zoneinfo, which has no database on Windows without the tzdata package; the values going in and
    out are naive, which needs none either (https://github.com/ottogroup/koality/issues/687).
    """
    global _zone_connection  # noqa: PLW0603
    with _zone_lock:
        if _zone_connection is None or _zone_connection[0] != os.getpid():
            _zone_connection = (os.getpid(), duckdb.connect())
        return _zone_connection[1].execute(sql, parameters).fetchall()[0][0]


def is_time_zone(name: str) -> bool:
    """Return whether `name` is an IANA time zone name DuckDB knows (e.g. Europe/Berlin, UTC), in its case.

    Examples:
        >>> is_time_zone("Europe/Berlin"), is_time_zone("Mars/Olympus")
        (True, False)

    """
    return bool(_in_duckdb("SELECT count(*) FROM pg_timezone_names() WHERE name = ?", [name]))


def today(time_zone: str | None = None) -> dt.date:
    """Return today in `time_zone` (an IANA name), or UTC if None."""
    now = dt.datetime.now(tz=dt.UTC).replace(tzinfo=None)
    if time_zone is None:
        return now.date()
    return _in_duckdb("SELECT CAST(timezone(?, timezone('UTC', ?::TIMESTAMP)) AS DATE)", [time_zone, now])


def day_start(day: dt.date, time_zone: str | None = None) -> dt.datetime:
    """Return when `day` starts in `time_zone` (an IANA name, or UTC if None), as a naive UTC datetime.

    Examples:
        >>> day_start(dt.date(2024, 7, 1), "Europe/Berlin")
        datetime.datetime(2024, 6, 30, 22, 0)

    """
    start = dt.datetime.combine(day, dt.time())
    if time_zone is None:
        return start
    return _in_duckdb("SELECT timezone('UTC', timezone(?, ?::TIMESTAMP))", [time_zone, start])


def run_day() -> dt.date:
    """Return the day the checks run for: the one `fixed_run_day` set, otherwise today (UTC, or `run_time_zone`)."""
    return _RUN_DAY.get() or today(run_time_zone())


@contextlib.contextmanager
def fixed_run_day(day: dt.date) -> Generator[dt.date]:
    """Within this context, `run_day` (and so `today` in `parse_date`) is `day`.

    A run's checks are created within it, so that a run across midnight UTC has one day: the relative dates of its
    filters, its results' DATE and its adaptive thresholds' history (https://github.com/ottogroup/koality/issues/464).

    Examples:
        >>> with fixed_run_day(dt.date(2024, 1, 10)):
        ...     parse_date("yesterday")
        '2024-01-09'

    """
    token = _RUN_DAY.set(day)
    try:
        yield day
    finally:
        _RUN_DAY.reset(token)


def parse_date(date: str) -> str:
    """Parse a date string to an ISO format date.

    Supports relative terms like "today", "yesterday", or "tomorrow" (of `run_day`),
    actual dates, or relative dates with offsets like "today-2", "yesterday+1".

    Args:
        date: The date string to be parsed. Supports:
            - "today", "yesterday", "tomorrow"
            - "today+N", "today-N" (e.g., "today-2" for 2 days ago)
            - "yesterday+N", "yesterday-N" (e.g., "yesterday-2" for 3 days ago)
            - "tomorrow+N", "tomorrow-N"
            - ISO format dates like "2023-01-15"

    """
    date = str(date).strip()

    # Handle relative dates with optional offset: today, yesterday, tomorrow with +/- N
    if regex_match := re.match(r"(today|yesterday|tomorrow)([+-]\d+)?$", date, re.IGNORECASE):
        base = regex_match[1].lower()
        offset_str = regex_match[2]
        offset_days = int(offset_str) if offset_str else 0

        if base == "yesterday":
            offset_days -= 1
        elif base == "tomorrow":
            offset_days += 1

        try:
            return (run_day() + dt.timedelta(days=offset_days)).isoformat()
        except OverflowError:
            # E.g. a date typed as the offset, today-20240105 (https://github.com/ottogroup/koality/issues/685)
            msg = f"{date!r} is out of the range of dates (years 1 to 9999)"
            raise ValueError(msg) from None

    # Handle ISO format dates, upper-cased: fromisoformat rejects a "z", e.g. of 2024-01-10t00:00:00z
    # (https://github.com/ottogroup/koality/issues/424)
    try:
        return dt.datetime.fromisoformat(date.upper()).date().isoformat()
    except ValueError:
        # The value as written, not upper-cased
        msg = f"Invalid isoformat string: {date!r}"
        raise ValueError(msg) from None


def sorted_values(values: Iterable[Any]) -> list[Any]:
    """Return `values` (e.g. a set, whose order changes between runs) in an order that doesn't: by type, then value.

    Examples:
        >>> sorted_values({"b", 2, "a", True})
        [True, 2, 'a', 'b']

    """
    return sorted(
        values,
        key=lambda v: (type(v).__name__, v if isinstance(v, (int, float)) and not math.isnan(v) else 0, str(v)),
    )


def to_set(value: object) -> set[Any]:
    """Convert the input value to a set.

    The special case of one single string is also covered. Duplicates are
    removed; `format_filter_value` sorts the values when it writes them as SQL.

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
        # Not a Python literal (e.g. O'Brien): use the string itself
        with contextlib.suppress(ValueError, SyntaxError):
            value = literal_eval(value)
    if not isinstance(value, Iterable) or isinstance(value, (str, bytes)):
        return {value}
    if isinstance(value, set):
        return value
    return set(value)


# C0 and C1 control characters (with DEL; C1 has NEL), Unicode's line and paragraph separators, and its
# bidirectional controls, which would show the rest of a line reordered
_CONTROL_CHARACTERS = re.compile("[\x00-\x1f\x7f-\x9f\u2028\u2029\u061c\u200e\u200f\u202a-\u202e\u2066-\u2069]")


def escape_control(text: str) -> str:
    r"""Return `text` with its control characters escaped as `repr()` escapes them, e.g. ESC as `\x1b`.

    For text from the data or a server, e.g. a query's error quoting a value, or a webhook's answer: logged or reported
    as it is, it could clear a terminal or add lines of its choosing to the log, e.g. a forged log line or a GitHub
    Actions workflow command (https://github.com/ottogroup/koality/issues/739,
    https://github.com/ottogroup/koality/issues/712). As a failed check's diagnostics show the data's values, but
    without doubling backslashes, e.g. of a Windows path: a value's own text `\n` reads as an escaped line break.

    Examples:
        >>> print(escape_control("Could not convert string 'x\x1b[2J\n::error::' to INT32"))
        Could not convert string 'x\x1b[2J\n::error::' to INT32

    """
    return _CONTROL_CHARACTERS.sub(lambda match: repr(match[0])[1:-1], text)


# DuckDB's quote of the query an error is about, at its end: its line and a marker under the error's position
_QUERY_CONTEXT = re.compile(r"\n\n(LINE \d+: [^\n]*)\n( *\^+ *)\Z")


def without_query_context(error: object) -> str:
    r"""Return the text of `error` (e.g. DuckDB's) without its quote of the query at its end (see `escaped_error`).

    Only that at the end: a value of the data the error quotes may have a line starting with `LINE `
    (https://github.com/ottogroup/koality/issues/773).

    Examples:
        >>> without_query_context("Conversion Error: Could not convert string 'x\nLINE 9: ok' to INT32")
        "Conversion Error: Could not convert string 'x\nLINE 9: ok' to INT32"
        >>> without_query_context('Parser Error: at or near "SELEC"\n\nLINE 1: SELEC 1\n        ^^^^^')
        'Parser Error: at or near "SELEC"'

    """
    text = str(error)
    context = _QUERY_CONTEXT.search(text)
    return text[: context.start()] if context else text


def escaped_error(error: object) -> str:
    r"""Return the text of `error` (e.g. DuckDB's) escaped as `escape_control` escapes it, but for its query's quote.

    DuckDB's quote of the query (`LINE 1: ...` and the `^` under the error's position) stays on its own lines, which
    the data can't add more than a line of `^` to.

    Examples:
        >>> print(escaped_error('Parser Error: at or near "SELEC"\n\nLINE 1: SELEC 1\n        ^^^^^'))
        Parser Error: at or near "SELEC"
        <BLANKLINE>
        LINE 1: SELEC 1
                ^^^^^

    """
    text = str(error)
    if context := _QUERY_CONTEXT.search(text):
        return "\n".join([escape_control(text[: context.start()]), "", escape_control(context[1]), context[2]])
    return escape_control(text)


def escaped_traceback(error: BaseException) -> str:
    """Return `error`'s traceback, as `traceback.format_exception` does, with its errors' messages escaped.

    With their control characters escaped (`escaped_error`), as a query's error may quote the data; the frames and
    the lines between chained errors as they are.
    """
    # Also of an exception group's errors, indented by "|"
    kept = ("File ", "Traceback (most recent call last):", "Exception Group Traceback", "+-", "\n")
    return "".join(
        chunk
        if chunk.lstrip(" |").startswith(kept)
        else escaped_error(chunk.removesuffix("\n")) + "\n" * chunk.endswith("\n")
        for chunk in traceback.format_exception(error)
    )


class EscapingFormatter(logging.Formatter):
    """A log formatter that escapes control characters (`escape_control`), e.g. for a terminal or a CI log.

    In a traceback (`exc_info`), its errors' messages, which may quote the data (`escaped_traceback`); in the message,
    all but its line breaks, which are koality's own (e.g. of a query): text from the data or a server is escaped,
    line breaks too, where koality logs it (https://github.com/ottogroup/koality/issues/739). `koality`'s CLI logs
    with it; an application's own handlers format koality's records as they do.
    """

    def formatMessage(self, record: logging.LogRecord) -> str:  # noqa: N802 - logging's name
        """Return the record's formatted message with its control characters but line breaks escaped."""
        return "\n".join(escape_control(line) for line in super().formatMessage(record).split("\n"))

    def formatException(self, ei: Any) -> str:  # noqa: ANN401, N802 - logging's name and type
        """Return the traceback of `ei` (`sys.exc_info()`'s) with its errors' messages escaped."""
        error = ei[1] if isinstance(ei, tuple) else None
        if not isinstance(error, BaseException):
            return super().formatException(ei)
        return escaped_traceback(error).rstrip("\n")


# What starts each line of a nested error's message in an exception group's traceback after the first, e.g. "    | "
# (also after an escaped line break, `escaped_traceback`), where a value of several lines is masked too
# (https://github.com/ottogroup/koality/issues/772)
_GROUP_MARGIN = r"(?: *\| )?"
# Where Python's traceback starts a line of a message (`str.splitlines`'s line boundaries), raw and as
# `escape_control` writes them
_LINE_BOUNDARIES = "\r\n", *"\n\r\x0b\x0c\x1c\x1d\x1e\x85\u2028\u2029"
_LINE_BREAK = re.compile(
    "({})".format(
        "|".join(re.escape(rendering) for line in _LINE_BOUNDARIES for rendering in (line, escape_control(line))),
    ),
)

# Shorter database_setup variable values are not masked: they rarely are secrets, and masking them would garble
# messages
MIN_MASKED_LENGTH = 4


# Where an error or a plan cuts a text: DuckDB's quote of the query, or a plan's box, which also wraps it over its lines
_CUT = re.compile(r"(?<! ) *(?:\.\.\.|…|│) *")
# A word an error names as what couldn't be read or found, e.g. a part of a value after its quote or space: a parser's
# (DuckDB's, or libpq's or MySQL's of a connection string), in quotes of its own too; MySQL and SQL Server quote a user
# or database with one quote
_NAMED_WORD = re.compile(
    r"""\b(near|after|host\ name|server\ at|user|role|database|token:|value:?|connection\ option|number:|parameter:?)
    \ "("[^"]*"|[^"]+)"|\b(user|host|database)\ '([^']+)'""",
    re.VERBOSE,
)
# A connection string, e.g. `host=... port=...`
_CONNECTION_STRING = re.compile(r"\s*\w+\s*=|(?:postgres(?:ql)?|mysql)://")
# Its options at Postgres and MySQL, one of which a misspelled one is close to
_CONNECTION_OPTIONS = [
    "host",
    "hostaddr",
    "port",
    "dbname",
    "database",
    "db",
    "user",
    "passwd",
    "password",
    "passfile",
    "service",
    "options",
    "application_name",
    "connect_timeout",
    "client_encoding",
    "keepalives",
    "target_session_attrs",
    "channel_binding",
    "gssencmode",
    "require_auth",
    "socket",
    "compression",
    "sslmode",
    "sslcert",
    "sslkey",
    "sslrootcert",
    "sslpassword",
    "ssl_mode",
    "ssl_ca",
    "ssl_capath",
    "ssl_cert",
    "ssl_cipher",
    "ssl_crl",
    "ssl_key",
]
# The type of database before what's attached, which its errors leave out
_ATTACHED_TYPE = re.compile(r"^(?:(?:postgres|postgresql|mysql|mssql|sqlite|ducklake|duckdb):(?!//))+", re.IGNORECASE)
# A location DuckDB requests by another URL, e.g. https://bucket.s3.amazonaws.com/key
_BUCKET_URL = re.compile(r"(?:s3[an]?|gcs|gs|r2)://([^/]+)/?(.*)", re.DOTALL)


def mask_values(text: str, values: Iterable[str]) -> str:
    """Replace each of `values` (database_setup variable values) in `text` with ***.

    A value with a quote is masked as given, with a doubled quote read as one and with its quotes doubled: one passed
    SQL-escaped for a string (`''`) or a quoted identifier (`""`) in database_setup comes back unescaped in DuckDB's
    errors, and the reverse (https://github.com/ottogroup/koality/issues/625).

    A part of a value is masked too where a message shows only that: each line of a value of several lines (e.g. in
    DuckDB's quote of the query, which is one line of it), what's next to a cut (`...`, or a plan's box), and in a word
    an error names (e.g. `syntax error at or near "..."`) (https://github.com/ottogroup/koality/issues/810).

    Examples:
        >>> mask_values("Could not convert string 's3cr3t' to INT32", ["s3cr3t", "id"])
        "Could not convert string '***' to INT32"
        >>> mask_values("Cannot open database /data/Pa55'word/x.db", ["Pa55''word"])
        'Cannot open database /data/***/x.db'
        >>> mask_values('syntax error at or near "word"', ["Pa55'word"])
        'syntax error at or near "***"'

    """
    values = [shown for value in values for shown in dict.fromkeys((value, _ATTACHED_TYPE.sub("", value, count=1)))]
    values = [value for value in values if len(value) >= MIN_MASKED_LENGTH]
    if not values:
        return text
    whole = _renderings(values)
    lines = [line.strip() for value in values for line in value.splitlines()]
    urls = [part for value in values if (url := _BUCKET_URL.fullmatch(value)) for part in _request_parts(*url.groups())]
    # All found in the text as it is: one masked first could hide what's around it from another's search
    spans = [*_spans_of_several_lines(text, whole), *_spans_in_named_words(text, values)]
    cuts = [cut.span() for cut in _CUT.finditer(text)]
    for value in dict.fromkeys([*whole, *_renderings(lines), *_renderings(urls)]):
        start = text.find(value)
        while start >= 0:
            spans.append((start, start + len(value)))
            start = text.find(value, start + 1)
        spans += _spans_at_cuts(text, value, cuts)
    masked, end = [], 0
    for span_start, span_end in sorted(spans):
        # Overlapping ones are masked as one
        if span_start >= end:
            masked += [text[end:span_start], "***"]
        end = max(end, span_end)
    return "".join([*masked, text[end:]])


def _renderings(values: Iterable[str]) -> list[str]:
    """Return how a message may write `values` (see `mask_values`)."""
    renderings = dict.fromkeys(
        escaped
        for value in values
        for quote in ("'", '"')
        for rendering in (
            value,
            value.replace(quote * 2, quote),
            value.replace(quote, quote * 2),
            # E.g. in a KeyError's message, and in a URL
            repr(value)[1:-1],
            # A value that isn't UTF-8 (e.g. of the command line) has surrogates
            *(urllib.parse.quote(value, safe=safe, errors="surrogatepass") for safe in ("/", "")),
        )
        # Also as an error's text escaped (`escape_control`) repeats it, e.g. a key of several lines
        for escaped in (rendering, escape_control(rendering))
    )
    return [rendering for rendering in renderings if len(rendering) >= MIN_MASKED_LENGTH]


def _request_parts(bucket: str, key: str) -> tuple[str, ...]:
    """Return the parts of the URL that DuckDB requests for a bucket's `key` (`_BUCKET_URL`), or to list a glob's."""
    prefix = re.split(r"[*?\[]", key, maxsplit=1)[0]
    listed = f"prefix={urllib.parse.quote(prefix, safe='', errors='surrogatepass')}"
    return f"//{bucket}.", f"/{bucket}/", *((f"/{key}", listed) if prefix else ())


def _spans_of_several_lines(text: str, values: Iterable[str]) -> Iterable[tuple[int, int]]:
    """Yield where `text` has one of `values` with the margin of an exception group's traceback (`_GROUP_MARGIN`)."""
    for value in values:
        # Its lines and line breaks, alternately; not a line break at its start or end, after which the margin is the
        # next line's
        pieces = _LINE_BREAK.split(value)
        while len(pieces) > 1 and not pieces[0]:
            del pieces[:2]
        while len(pieces) > 1 and not pieces[-1]:
            del pieces[-2:]
        if len(pieces) > 1:
            pattern = "".join(re.escape(piece) + _GROUP_MARGIN * (index % 2) for index, piece in enumerate(pieces))
            yield from (match.span() for match in re.finditer(pattern, text))


def _spans_at_cuts(text: str, value: str, cuts: list[tuple[int, int]]) -> Iterable[tuple[int, int]]:
    """Yield where `text` shows a part of `value` up to or from one of its `cuts`, or all between two of them."""
    for start, end in cuts:
        yield from _start_before(text, value, start)
        yield from _end_after(text, value, end)
    for (_, start), (end, _) in itertools.pairwise(cuts):
        if end - start >= MIN_MASKED_LENGTH and text[start:end] in value:
            yield start, end


def _start_before(text: str, value: str, end: int, start: int = 0) -> Iterable[tuple[int, int]]:
    """Yield where `text[start:end]` ends with the start of `value`, if it does."""
    before = text[max(start, end - len(value)) : end]
    if len(before) >= MIN_MASKED_LENGTH and before[-MIN_MASKED_LENGTH:] in value:
        for length in range(len(before), MIN_MASKED_LENGTH - 1, -1):
            if value.startswith(before[-length:]):
                yield end - length, end
                return


def _end_after(text: str, value: str, start: int, end: int | None = None) -> Iterable[tuple[int, int]]:
    """Yield where `text[start:end]` starts with the end of `value`, if it does."""
    after = text[start : start + len(value) if end is None else min(end, start + len(value))]
    if len(after) >= MIN_MASKED_LENGTH and after[:MIN_MASKED_LENGTH] in value:
        for length in range(len(after), MIN_MASKED_LENGTH - 1, -1):
            if value.endswith(after[:length]):
                yield start, start + length
                return


def _spans_in_named_words(text: str, values: list[str]) -> Iterable[tuple[int, int]]:
    """Yield where a word that an error names (`_NAMED_WORD`) is a part of one of `values`, or has its start or end.

    Not a word of the SQL itself that's also in e.g. a file's path: only a value with a quote or a space is read as
    words of the SQL. A database's name only of a connection string: a file's path often has the name it's attached
    as. Not an option of a connection string, which the error is about, e.g. a misspelled one (see `_is_option`).
    """
    connections = [value for value in values if _CONNECTION_STRING.match(value)]
    candidates = {
        "database": _renderings(connections),
        "near": _renderings(filter(re.compile(r"[\s'\"]").search, values)),
    }
    renderings = _renderings(values)
    for match in _NAMED_WORD.finditer(text):
        group = 2 if match[2] else 4
        kind, word = match[group - 1], match[group].strip("\"'")
        start = match.start(group) + match[group].find(word)
        end = start + len(word)
        if len(word) < MIN_MASKED_LENGTH or (
            kind.startswith(("connection option", "parameter"))
            and any(_is_option(word, value) for value in connections)
        ):
            continue
        for value in candidates.get(kind, renderings):
            if word in value:
                yield start, end
            else:
                yield from _start_before(text, value, end, start)
                yield from _end_after(text, value, start, end)


def _is_option(word: str, connection: str) -> bool:
    """Return whether `word` is an option's name in `connection`, maybe misspelled, not a part of its password."""
    return (
        re.search(rf"(?:^|[\s?&]){re.escape(word)}\s*=", connection) is not None
        and len(difflib.get_close_matches(word.lower(), _CONNECTION_OPTIONS, n=1, cutoff=0.75)) > 0
    )


def substitute_variables(text: str, variables: dict[str, str]) -> str:
    """Substitute ${VAR} placeholders in text with variable values.

    Args:
        text: The text containing ${VAR} placeholders to substitute.
        variables: Dict of variable name -> value mappings.

    Returns:
        The text with all ${VAR} placeholders substituted.

    Raises:
        ValueError: If a variable is referenced but not defined.

    Examples:
        >>> substitute_variables("project=${PROJECT_ID}", {"PROJECT_ID": "my-project"})
        'project=my-project'

    """

    def replace(match: re.Match) -> str:
        var_name = match.group(1)
        if var_name not in variables:
            msg = (
                f"Variable '${{{var_name}}}' is not defined. "
                f"Provide it via --database_setup_variable {var_name}=<value>"
            )
            raise ValueError(msg)
        return variables[var_name]

    return VARIABLE_PATTERN.sub(replace, text)


def literal_with(value: object, quote: Callable[[str], str], float_type: str) -> str:
    """Return `value` as an SQL literal; `quote` turns a string into a quoted string literal."""
    if value is None:
        return "NULL"
    if isinstance(value, float) and not math.isfinite(value):
        special = "NaN" if math.isnan(value) else ("+Infinity" if value > 0 else "-Infinity")
        return f"CAST('{special}' AS {float_type})"
    if isinstance(value, bool):
        return str(value).upper()
    # Plain numbers, also for subclasses such as IntEnum or numpy.float64
    if isinstance(value, int):
        return str(int(value))
    if isinstance(value, float):
        return repr(float(value))
    return quote(str(value))


def _duckdb_quote(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


def format_bytes(count: int) -> str:
    """Return a number of bytes in binary units, as BigQuery bills them, e.g. `1.5 GiB (1610612736 bytes)`."""
    units = ("bytes", "KiB", "MiB", "GiB", "TiB", "PiB")
    size, index = float(count), 0
    # Rounded as shown, so that e.g. 1048575 bytes are "1.0 MiB", not "1024.0 KiB"
    while round(size, 1) >= 1024 and index < len(units) - 1:  # noqa: PLR2004
        size /= 1024
        index += 1
    return f"{count} bytes" if index == 0 else f"{size:.1f} {units[index]} ({count} bytes)"


def sql_literal(value: object) -> str:
    """Return `value` as a DuckDB SQL literal.

    Strings are single-quoted with embedded quotes doubled; DuckDB takes backslashes literally, so
    they need no escaping. Infinite or NaN floats are cast from their string form.
    """
    return literal_with(value, _duckdb_quote, "DOUBLE")


def format_filter_value(
    value: object,
    operator: str,
    *,
    literal: Callable[[object], str] = sql_literal,
) -> str:
    """Format a filter value as an SQL literal (or a parenthesized list for IN/NOT IN).

    Args:
        value: The filter value (can be a single value or list for IN/NOT IN).
        operator: The SQL operator being used.
        literal: Formats a single value; DuckDB's `sql_literal` by default (backends pass their dialect's).

    Returns:
        Formatted SQL value string.

    """
    if operator in ("IN", "NOT IN"):
        values = value if isinstance(value, (list, tuple, set, frozenset)) else [value]
        if isinstance(values, (set, frozenset)):
            # A set's order changes between runs (hash randomization); sorted, the SQL doesn't
            values = sorted_values(values)
        return "(" + ", ".join(literal(v) for v in values) + ")"
    return literal(value)


#: A time with a time zone at the end of a text timestamp: anything after the time but its fraction of a second, an
#: offset (Z, +02, +02:00, -0500, also after a space) or a name (Europe/Berlin, UTC, EST)
TEXT_TIME_ZONE = r"[0-9]{2}:[0-9]{2}(:[0-9]{2}(\.[0-9]+)?)?\s*[^0-9:.\s]\S*$"


def text_timestamptz(text: str, cast: str = "CAST") -> str:
    """Return the text timestamp `text` (SQL, trimmed and upper-cased) with its time zone as a TIMESTAMPTZ, in DuckDB.

    A zone DuckDB can't read is an error, or NULL with `cast="TRY_CAST"`. DuckDB reads an offset only right after the
    time (`10:00:00+02:00`, not `10:00:00 +02:00`), so a space before it is dropped
    (https://github.com/ottogroup/koality/issues/481).
    """
    return rf"{cast}(regexp_replace({text}, '\s+([+-][0-9]|Z$)', '\1') AS TIMESTAMPTZ)"


#: The name `typeof` gives text: VARCHAR or an extension's alias of it, e.g. the mssql extension's MSSQL_VARCHAR(30),
#: MSSQL_NVARCHAR(10) or MSSQL_NVARCHAR(MAX); not a list or struct of text
TEXT_TYPE_NAME = r"^\w*VARCHAR(\((\d+|MAX)\))?$"


def is_text_sql(column: str) -> str:
    """Return whether `column` is text (`TEXT_TYPE_NAME`), as DuckDB SQL.

    https://github.com/ottogroup/koality/issues/477
    """
    return f"regexp_matches(typeof({column}), '{TEXT_TYPE_NAME}')"


#: The errors of SQL that doesn't bind, e.g. a misspelled column or a missing table, which `bound_type` returns None for
_UNBOUND = (duckdb.BinderException, duckdb.CatalogException, duckdb.ParserException, duckdb.SyntaxException)


class BoundTypes:
    """The types of SQL on tables, bound in DuckDB without reading rows, each found once (see `bound_type`).

    A column's by its name, of one `DESCRIBE` of its table, also of a table that doesn't bind (e.g. one not staged,
    whose columns then have none); other SQL's by binding it. As they are when first looked up: kept only while they
    can't change, e.g. a run's checks on its staged tables (`kept_types`), or a run's source tables
    (https://github.com/ottogroup/koality/issues/892).
    """

    def __init__(self, duckdb_client: duckdb.DuckDBPyConnection) -> None:
        """Keep the types found on `duckdb_client`'s tables."""
        self.duckdb_client = duckdb_client
        # Each table's columns' types by their lower-cased names, None if it doesn't bind
        self._tables: dict[str, dict[str, list[str]] | None] = {}
        self._bound: dict[tuple[str, str], str | None] = {}

    def clear(self) -> None:
        """Forget the types found."""
        self._tables.clear()
        self._bound.clear()

    def keep(self, table_ref: str, relation: duckdb.DuckDBPyRelation) -> None:
        """Keep the types of `table_ref`'s columns, those of `relation`, a query of all of them that bound anyway."""
        columns: dict[str, list[str]] = {}
        for name, type_ in zip(relation.columns, relation.types, strict=True):
            columns.setdefault(name.lower(), []).append(str(type_))
        self._tables[table_ref] = columns

    def type_of(self, column: str, table_ref: str) -> str | None:
        """Return the type of `column` (SQL) of `table_ref`, or None, as `bound_type` does."""
        if (column, table_ref) in self._bound:
            return self._bound[column, table_ref]
        # Not of a query in parentheses, whose SQL is the check's (e.g. its value's), looked up once anyway
        if not table_ref.lstrip().startswith("("):
            if table_ref not in self._tables:
                self._tables[table_ref] = _described(self.duckdb_client, table_ref)
            if (columns := self._tables[table_ref]) is None:
                # No SQL on it binds
                return None
            # A name of several columns (e.g. "A" and "a" of a Postgres table) binds as DuckDB decides
            if (name := _column_name(column)) is not None and len(found := columns.get(name.lower(), [])) == 1:
                return found[0]
        self._bound[column, table_ref] = type_ = _bind_type(self.duckdb_client, column, table_ref)
        return type_


#: The types `bound_type` found, while `kept_types` keeps them: in a list it empties after, as a thread started
#: within (e.g. tqdm's monitor, on a free-threaded Python) has a copy of the context for good, which would keep them
#: and their connection (https://github.com/ottogroup/koality/issues/943)
_KEPT_TYPES: ContextVar[list[BoundTypes] | None] = ContextVar("kept_types", default=None)


@contextlib.contextmanager
def kept_types(duckdb_client: duckdb.DuckDBPyConnection) -> Generator[None]:
    """Keep the types `bound_type` finds on `duckdb_client` within, each table described once (see `BoundTypes`).

    Only while the tables don't change, e.g. while a run's checks run on its staged tables: a check looks up the types
    of its columns before each of its queries, which the checks of a table would otherwise each bind
    (https://github.com/ottogroup/koality/issues/892).
    """
    kept = [BoundTypes(duckdb_client)]
    token = _KEPT_TYPES.set(kept)
    try:
        yield
    finally:
        _KEPT_TYPES.reset(token)
        kept.clear()


def bound_type(duckdb_client: duckdb.DuckDBPyConnection, column: str, table_ref: str) -> str | None:
    """Return the type of `column` (SQL) of `table_ref`, bound in DuckDB without reading rows; None if it doesn't bind.

    Then (e.g. a misspelled column, a missing table) the query reading it reports it. Within `kept_types`, as first
    found there.

    Raises:
        duckdb.Error: Another one, e.g. of the connection, which the query may not have: without the type, it would
            compare the column otherwise (`koality.comparison`).

    """
    if (kept := _KEPT_TYPES.get()) and kept[0].duckdb_client is duckdb_client:
        return kept[0].type_of(column, table_ref)
    return _bind_type(duckdb_client, column, table_ref)


def _bind_type(duckdb_client: duckdb.DuckDBPyConnection, column: str, table_ref: str) -> str | None:
    """Return the type of `column` (SQL) of `table_ref` as `bound_type` does, binding it."""
    try:
        # On a line of its own: a trailing comment ends at its line
        query = f"DESCRIBE SELECT (\n{column}\n) FROM {table_ref}"  # noqa: S608
        rows = execute_query(query, duckdb_client, None, None).fetchall()
    except _UNBOUND:
        return None
    return str(rows[0][1])


def _described(duckdb_client: duckdb.DuckDBPyConnection, table_ref: str) -> dict[str, list[str]] | None:
    """Return the types of `table_ref`'s columns by their lower-cased names (`DESCRIBE`), None if it doesn't bind."""
    try:
        rows = execute_query(f"DESCRIBE SELECT * FROM {table_ref}", duckdb_client, None, None).fetchall()  # noqa: S608
    except _UNBOUND:
        return None
    columns: dict[str, list[str]] = {}
    for name, type_, *_ in rows:
        columns.setdefault(str(name).lower(), []).append(str(type_))
    return columns


def _column_name(column: str) -> str | None:
    """Return the name of the column `column` (SQL) names, if it's one name: plain (not a keyword) or quoted.

    DuckDB binds a name to the column of that name in any case, if there's one.

    Examples:
        >>> _column_name("amount"), _column_name('"my col"'), _column_name("a.b"), _column_name("order")
        ('amount', 'my col', None, None)

    """
    column = column.strip()
    if _PLAIN_NAME.fullmatch(column):
        return None if column.lower() in _duckdb_reserved_words() else column
    if re.fullmatch(r'"(?:[^"]|"")+"', column):
        return column[1:-1].replace('""', '"')
    return None


#: The date filter's `format`s of a number of seconds or milliseconds since 1970 (https://github.com/ottogroup/koality/issues/686)
EPOCH_FORMATS = {"epoch_s": 1, "epoch_ms": 1000}

#: A strptime directive: % and a letter (or %% for a percent sign)
_STRPTIME_DIRECTIVE = re.compile(r"%(.)")


def date_format_problem(date_format: str) -> str | None:
    """Return what's wrong with a date filter's `format` (see `SqlDialect.date_column`), None if nothing.

    Examples:
        >>> date_format_problem("%Y%m%d") is None
        True
        >>> date_format_problem("%d.%m.%Y %z")
        "has a time zone (%z, %Z): a day's text in a time zone isn't supported"

    """
    if date_format in EPOCH_FORMATS:
        return None
    directives = _STRPTIME_DIRECTIVE.findall(date_format)
    # Each % starts a directive, and one isn't %%
    if not re.fullmatch(r"(?:[^%]|%.)*", date_format, re.DOTALL) or all(directive == "%" for directive in directives):
        return "isn't a strptime format (e.g. %Y%m%d) or one of epoch_s and epoch_ms"
    if {"z", "Z"} & set(directives):
        return "has a time zone (%z, %Z): a day's text in a time zone isn't supported"
    return None


#: The types of a timestamp without a time zone whose day is compared as a range of it (`SqlDialect.day_condition`),
#: which selects the rows its day does: not a TIMESTAMPTZ, whose day is the session time zone's
#: (https://github.com/ottogroup/koality/issues/937). A TIMESTAMP_NS is compared with a bound as it is, not rounded to
#: microseconds as DuckDB does to cast it to DATE (https://github.com/ottogroup/koality/issues/951)
_RANGED_TIMESTAMPS = frozenset({"TIMESTAMP", "TIMESTAMP_S", "TIMESTAMP_MS", "TIMESTAMP_NS"})
#: The first and the last midnight a TIMESTAMP_NS holds, from 1677-09-21 00:12:43.145224194 to
#: 2262-04-11 23:47:16.854775806 (`_ns_midnight`)
_NS_MIDNIGHTS = (dt.date(1677, 9, 22), dt.date(2262, 4, 11))
#: A day's comparison as a range of such a timestamp `column`: `first` is the first midnight of the days (one, or a
#: BETWEEN's), `after` the one after them
_DAY_RANGES = {
    "=": "({column} >= {first} AND {column} < {after})",
    "BETWEEN": "({column} >= {first} AND {column} < {after})",
    "!=": "({column} < {first} OR {column} >= {after})",
    "<": "{column} < {first}",
    "<=": "{column} < {after}",
    ">": "{column} >= {after}",
    ">=": "{column} >= {first}",
}


def _day_bounds(start: object, end: object, *, nanoseconds: bool = False) -> tuple[str | None, str] | None:
    """Return the TIMESTAMP literals of the midnights starting the day `start` (None for None) and after the day `end`.

    None if one isn't an ISO date, or `end` is the last date (9999-12-31), which Python has no next day for. Compared
    with a TIMESTAMP_NS if `nanoseconds` (`_ns_midnight`).

    Examples:
        >>> _day_bounds("2024-01-10", "2024-01-31")
        ("TIMESTAMP '2024-01-10'", "TIMESTAMP '2024-02-01'")
        >>> _day_bounds(None, "9999-12-31") is None, _day_bounds("2024-01-10 10:00", "2024-01-10") is None
        (True, True)
        >>> _day_bounds("1600-01-01", "9999-12-31", nanoseconds=True)
        ("TIMESTAMP_NS '1677-09-21 00:12:43.145224194'", "TIMESTAMP_NS 'infinity'")

    """
    try:
        first = None if start is None else dt.date.fromisoformat(str(start))
        last = dt.date.fromisoformat(str(end))
    except ValueError:
        return None
    if nanoseconds:
        after = None if last == dt.date.max else last + dt.timedelta(days=1)
        return None if first is None else _ns_midnight(first), _ns_midnight(after)
    if last == dt.date.max:
        return None
    after = last + dt.timedelta(days=1)
    return None if first is None else f"TIMESTAMP '{first.isoformat()}'", f"TIMESTAMP '{after.isoformat()}'"


def _ns_midnight(day: dt.date | None) -> str:
    """Return the literal of the midnight starting `day` (None: after 9999-12-31) to compare a TIMESTAMP_NS with.

    One beyond the TIMESTAMP_NS's range (`_NS_MIDNIGHTS`) as its first instant or infinity, which each of its values
    compares with as with the midnight: DuckDB can't convert a TIMESTAMP beyond it to compare it with one, an error
    (https://github.com/ottogroup/koality/issues/951).
    """
    if day is not None and day < _NS_MIDNIGHTS[0]:
        return "TIMESTAMP_NS '1677-09-21 00:12:43.145224194'"
    if day is None or day > _NS_MIDNIGHTS[1]:
        return "TIMESTAMP_NS 'infinity'"
    return f"TIMESTAMP '{day.isoformat()}'"


def day_of(dialect: "SqlDialect", column: str, date_format: object = None) -> str:
    """Return `dialect.date_column` of `column` with the date filter's `format` (`date_format`), if it has one.

    Without one as `date_column(column)`, which a third party's dialect may define without a format.
    """
    return dialect.date_column(column, str(date_format)) if date_format else dialect.date_column(column)


#: How a source applies a filter to the rows it sends (see `SqlDialect.filter_at_source`)
FilterAtSource = Literal["exact", "wider", "none"]


def filter_values(config: Mapping[str, Any]) -> list[object]:
    """Return a filter's values: its value, or the items of a list of them (e.g. of `IN`)."""
    value = config.get("value")
    return list(value) if isinstance(value, (list, tuple, set, frozenset)) else [value]


#: A string literal or a quoted name of a filter's column, which may be an expression
QUOTED = re.compile(r"""'(?:[^']|'')*'|"(?:[^"]|"")*"|`[^`]*`""")
# The same in SQL whose texts escape a quote with a backslash (`backslash_escapes`, BigQuery's: 'it\'s')
QUOTED_ESCAPED = re.compile(r"""'(?:[^'\\]|\\.)*'|"(?:[^"\\]|\\.)*"|`[^`]*`""")
# The same in Snowflake's SQL: \' and '' in a text, $$...$$, a name in double quotes without backslash escapes
QUOTED_SNOWFLAKE = re.compile(r"'(?:[^'\\]|\\.|'')*'|(?<![\w$])\$\$.*?\$\$|" + r'"(?:[^"]|"")*"', re.DOTALL)
#: `QUOTED`, or a comment: a line comment only if it ends in the column, as an open one hides what follows it
QUOTED_OR_COMMENT = re.compile(QUOTED.pattern + r"|--[^\r\n]*[\r\n]|/\*.*?\*/", re.DOTALL)
_BRACKETS = re.compile(r"\([^()\[\]{}]*\)|\[[^()\[\]{}]*\]|\{[^()\[\]{}]*\}")
# Of a column whose quoted parts are \0 and whose brackets, with what's in them, are \1: a name, a struct field's path,
# a call or something in brackets (`info.shop`, `lower(x)`, `items[1]`), but not an operator
_OPERAND = re.compile(r"\s*(?:(?!NOT\x01)(?:[\w$]+|\0)|\x01)\x01*(?:\s*\.\s*(?:[\w$]+|\0)\x01*)*\s*", re.IGNORECASE)
# Of the same: what isn't one value, and is only read as written, e.g. `SUM(DISTINCT amount)`, or not at all (`a, b`,
# a row in parentheses, which is never NULL)
_NO_VALUE = re.compile(
    r"\s*(?:\*|(?:DISTINCT|ALL)\b)|.*(?:[,()\[\]{}]|[\s\0\x01](?:AS|ORDER\s+BY)\b"
    r"|[\s\0\x01](?:(?:ASC|DESC)(?:\s+NULLS\s+\w+)?|NULLS\s+(?:FIRST|LAST))\s*\Z)",
    re.IGNORECASE | re.DOTALL,
)
# A quoted part is a name of its own, not next to a word (`NOT"flag"`)
_PATH = re.compile(r"\s*(?:[\w$]+|\0)(?:\s*\.\s*(?:[\w$]+|\0))*\s*")


def is_column_path(column: str) -> bool:
    """Return whether the configured `column` is a name or a struct field's path, not an expression.

    Examples:
        >>> [is_column_path(column) for column in ("shop", 'info."my shop"', "lower(shop)", "id + 1")]
        [True, True, False, False]

    """
    return _PATH.fullmatch(QUOTED.sub("\0", column)) is not None


def as_operand(column: str, *, strict: bool = False) -> str:
    """Return the SQL `column` as it's written next to an operator: an expression with one of its own in parentheses.

    `NOT a IS NULL` is `NOT (a IS NULL)`, and `a OR b = 1` is `a OR (b = 1)`, which is true whatever the other filters
    (https://github.com/ottogroup/koality/issues/871). A name or a call stays as it is, and so does what isn't one value
    (`DISTINCT a`, `a AS b`, `a, b`, `a ORDER BY b`), which only some SQL takes; but not if `strict` (e.g. a filter's
    column, compared with its value), so that it's an error there, not read as another clause.

    Examples:
        >>> [as_operand(column) for column in ("shop", "info.shop", "lower(shop)", "NOT(a)", "a || b")]
        ['shop', 'info.shop', 'lower(shop)', '(NOT(a))', '(a || b)']

    """
    return f"({column})" if _has_operator(column, strict=strict) else column


def _has_operator(column: str, *, strict: bool = False) -> bool:
    """Return whether the SQL `column` is an expression with an operator outside of any brackets (see `as_operand`)."""
    text = QUOTED_OR_COMMENT.sub(lambda match: "\0" if match[0][0] in "'\"`" else " ", column)
    # Hides what follows, also a closing parenthesis: its query fails, not read otherwise
    if "--" in text:
        return True
    while (without := _BRACKETS.sub("\x01", text)) != text:
        text = without
    return bool(text.strip()) and not _OPERAND.fullmatch(text) and (strict or not _NO_VALUE.match(text))


# A quoted name (in double quotes or backticks) or a word of a filter's column, which may be an expression
_COLUMN_NAME = re.compile(r'"((?:[^"]|"")*)"|`((?:[^`\\]|\\.)*)`|([^\W\d][\w$]*)')
_WORD = re.compile(r"[^\W\d][\w$]*")


def column_names(column: str) -> set[str]:
    """Return the lower-cased names `column` (a name, a struct field's path or an expression) may reference.

    Every quoted name and word of it, so also e.g. a function's name: more than it references, never fewer (more names
    than DuckDB's parser finds, `executor._referenced_columns`, which a backend can't import).

    Examples:
        >>> sorted(column_names('CAST("Status" AS VARCHAR)')), sorted(column_names("Größe"))
        (['as', 'cast', 'status', 'varchar'], ['größe'])
        >>> sorted(column_names("info.`my status`")), sorted(column_names("CONCAT('`', status, '`')"))
        (['info', 'my', 'my status', 'status'], ["', status, '", 'concat', 'status'])

    """
    names = {
        (quoted.replace('""', '"') or backticked.replace("\\`", "`") or word).lower()
        for quoted, backticked, word in _COLUMN_NAME.findall(column)
    }
    # Also every word inside quotes, e.g. of a backtick in a string literal ('`', status, '`')
    return names | {word.lower() for word in _WORD.findall(column)}


def compares_text(config: Mapping[str, Any]) -> bool:
    """Return whether the filter `config` compares its column with text, other than a date filter.

    Examples:
        >>> compares_text({"column": "shop", "value": "DE"}), compares_text({"column": "n", "value": [1, "2"]})
        (True, True)
        >>> compares_text({"column": "d", "value": "2024-01-10", "type": "date"}), compares_text({"column": "n"})
        (False, False)

    """
    # A date filter compares dates; an identifier filter without a value (or "*") selects every row
    if config.get("type") == "date" or (config.get("type") == "identifier" and not identifier_selects(config)):
        return False
    return any(isinstance(item, str) for item in filter_values(config))


# Words and calls of an expression that DuckDB evaluates right on a scan whose vectors have no size, but no others
_UNSIZED_WORDS = re.compile(r"\b(?:IN|IS|ISNULL|NOTNULL|NOT\s+NULL)\b|--|/\*", re.IGNORECASE)
_SQL_CALL = re.compile(r'(\w+)"?\s*\(')
_SIZED_CALLS = re.compile(
    r"ABS|AND|AS|AVG|BETWEEN|BY|CASE|CAST|CEIL|COALESCE|COUNT|DATE|DATE_TRUNC|DISTINCT|ELSE|FILTER|FLOOR|GREATEST|IF"
    r"|IFNULL|LEAST|LENGTH|LIKE|LOWER|MAX|MIN|NOT|NULLIF|ON|OR|REGEXP_MATCHES|REPLACE|ROUND|STARTS_WITH|SUBSTR"
    r"|SUBSTRING|SUM|THEN|TRIM|TRY_CAST|TYPEOF|UPPER|WHEN|WHERE",
    re.IGNORECASE,
)


def evaluates_unsized(expression: str) -> bool:
    """Return whether DuckDB evaluates the SQL `expression` right on a scan whose vectors have no size.

    ClickHouse's extension returns such ones, on which `x IS NULL` is false for a NULL and `x IN (...)` crashes
    (https://github.com/ottogroup/koality/issues/580). False for what isn't known to be right, e.g. another function.

    Examples:
        >>> evaluates_unsized("SUM(price * quantity)"), evaluates_unsized("COUNT(*) FILTER (WHERE shop = 'A')")
        (True, True)
        >>> evaluates_unsized("COUNT_IF(price > 1)"), evaluates_unsized("COUNT(*) FILTER (WHERE price IS NULL)")
        (False, False)

    """
    return not _UNSIZED_WORDS.search(expression) and all(
        _SIZED_CALLS.fullmatch(call) for call in _SQL_CALL.findall(expression)
    )


@functools.lru_cache(maxsize=1024)
def is_duckdb_sql(expression: str) -> bool:
    """Return whether DuckDB can run the SQL `expression`: it parses it as one value and has each function it calls.

    And each type it names (not e.g. BigQuery's `FLOAT64`), and a function only of its own schema (not BigQuery's
    `SAFE.`, https://github.com/ottogroup/koality/issues/938).

    Examples:
        >>> [is_duckdb_sql(sql) for sql in ("CAST(x AS INT64)", "CAST(x AS FLOAT64)", "SAFE.LOWER(x)", "LOWER(x)")]
        [True, False, False, True]

    """
    try:
        with duckdb.connect() as connection:
            parsed = connection.execute("SELECT json_serialize_sql(CAST(? AS VARCHAR))", [f"SELECT ({expression})"])
            (serialized,) = parsed.fetchone() or ("",)
            functions = {name.lower() for name in re.findall(r'"function_name":"([^"]*)"', serialized)}
            schemas = {name.lower() for name in re.findall(r'"function_name":"[^"]*","schema":"([^"]*)"', serialized)}
            types = {name.lower() for name in re.findall(r'"type_name":"([^"]*)"', serialized)}
            found = connection.execute(
                "SELECT (SELECT COUNT(DISTINCT function_name) FROM duckdb_functions() "
                "WHERE list_contains($functions, function_name)), "
                "(SELECT COUNT(DISTINCT lower(type_name)) FROM duckdb_types() "
                "WHERE list_contains($types, lower(type_name)))",
                {"functions": sorted(functions), "types": sorted(types)},
            ).fetchone()
    except duckdb.Error:
        return False
    # Not e.g. BigQuery's `x IN UNNEST([...])`: DuckDB's UNNEST isn't a value
    return (
        serialized.startswith('{"error":false')
        and found == (len(functions), len(types))
        and schemas <= {"", "main"}
        and "unnest" not in functions
    )


def reads_texts_otherwise(expression: str, lexer: str) -> bool:
    r"""Return whether the SQL `expression` has a text the source (`lexer`, `SqlDialect.sql_lexer`) reads otherwise.

    A single-quoted text with a backslash, which BigQuery, Snowflake and Redshift read as an escape (`'\\d'` is `\d`),
    DuckDB as itself; or in BigQuery a triple-quoted one (`'''a'''` is `a`, `'a'` in DuckDB); or in Redshift an `E'...'`
    one, which AWS doesn't document (https://github.com/ottogroup/koality/issues/949). Not Snowflake's `$$...$$` or a
    name in quotes, without escapes, nor a comment; nor one of SQL that DuckDB can't run (`is_duckdb_sql`), which only
    the source computes: e.g. Snowflake's `payload['it\'s']`, or BigQuery's raw text `r'\d'` (read as written, but a
    cast to a type `r` in DuckDB) (https://github.com/ottogroup/koality/issues/938).

    Examples:
        >>> reads_texts_otherwise(r"REGEXP_REPLACE(sku, '\\d', '')", "snowflake")
        True
        >>> reads_texts_otherwise(r"REGEXP_REPLACE(sku, $$\d$$, '')", "snowflake")
        False

    """
    from koality.checks import _sql_parts  # noqa: PLC0415 - checks imports this module

    for kind, text in _sql_parts(expression, lexer=lexer):
        escaped = "\\" in text or (lexer == "bigquery" and text.startswith("'''"))
        single_quoted = text.startswith("'") or (lexer == "redshift" and text[:2] in ("e'", "E'"))
        if kind == "literal" and single_quoted and escaped:
            return is_duckdb_sql(expression)
    return False


#: DuckDB's functions of LIKE, ILIKE, GLOB and SIMILAR TO (`has_comparison`)
_COMPARING_FUNCTIONS = frozenset(
    {"~~", "!~~", "~~*", "!~~*", "~~~", "!~~~", "like_escape", "not_like_escape", "ilike_escape", "not_ilike_escape"}
    | {"regexp_full_match"},
)


def has_comparison(expression: str) -> bool:
    """Return whether the SQL `expression` is a comparison (`amount > 0`, `shop IN ('a')`) by DuckDB's parse.

    Or one of them with AND, OR or NOT, but not a value compared within (`CASE WHEN amount > 0 THEN 1 END`, `data->>'a'`
    or `position('-' IN code)`); not SQL DuckDB can't parse.

    Examples:
        >>> has_comparison("amount > 0 AND NOT shop LIKE 'a%'"), has_comparison("CASE WHEN a > 0 THEN 1 END")
        (True, False)

    """
    root = _parsed_value(expression)
    return root is not None and _compares(root)


def may_be_text(type_: str | None) -> bool:
    """Return whether a value of DuckDB's `type_` may be or hold text, which a collation compares; True if unknown.

    Examples:
        >>> [may_be_text(type_) for type_ in ("VARCHAR", "STRUCT(a VARCHAR)", "JSON", "DECIMAL(18,2)", None)]
        [True, True, True, False, True]

    """
    return type_ is None or re.search(r"VARCHAR|JSON|ENUM\(|UNION\(|VARIANT", type_, re.IGNORECASE) is not None


def referenced_names(expression: str) -> frozenset[str] | None:
    """Return the lower-cased names of the columns (or a struct's fields: the last part) the SQL `expression` reads.

    By DuckDB's parse, so not its keywords, functions or literals; None if DuckDB can't parse it.

    Examples:
        >>> sorted(referenced_names("abs(amount) > 0 AND info.Code IN ('a')"))
        ['amount', 'code']

    """
    root = _parsed_value(expression)
    if root is None:
        return None
    names: set[str] = set()
    left: list[object] = [root]
    while left:
        node = left.pop()
        if isinstance(node, list):
            left += node
        elif isinstance(node, dict):
            if node.get("class") == "COLUMN_REF" and node.get("column_names"):
                names.add(str(node["column_names"][-1]).lower())
            else:
                left += node.values()
    return frozenset(names)


@functools.lru_cache(maxsize=1024)
def _parsed_value(expression: str) -> dict[str, Any] | None:
    """Return DuckDB's parse (`json_serialize_sql`) of the SQL `expression` as one value; None if it can't parse it."""
    try:
        with duckdb.connect() as connection:
            parsed = connection.execute("SELECT json_serialize_sql(CAST(? AS VARCHAR))", [f"SELECT ({expression})"])
            (serialized,) = parsed.fetchone() or ("{}",)
        root = json.loads(serialized)["statements"][0]["node"]["select_list"][0]
    except (duckdb.Error, ValueError, KeyError, IndexError, TypeError):
        return None
    return root if isinstance(root, dict) else None


def has_index_subscript(expression: str, positions: frozenset[str] = frozenset()) -> bool | None:
    """Return whether the SQL `expression` takes an array's element (or a slice) by an index, by DuckDB's parse.

    A subscript is an operator on an expression (`items[1]`, `items[i]`, `items[1:2]`), but not by a key in quotes
    (`payload['shop']`) or by a function of `positions` that says where it counts from (BigQuery's `ORDINAL(1)`); a
    list (`[1, 2]`, `x IN UNNEST(['DE', 'AT'])`) isn't one (https://github.com/ottogroup/koality/issues/930). None if
    DuckDB can't parse it (e.g. BigQuery's `items[OFFSET(0)]`).

    Examples:
        >>> [has_index_subscript(e) for e in ("items[1]", "payload['shop']", "x IN UNNEST(['DE', 'AT'])")]
        [True, False, False]

    """
    root = _parsed_value(expression)
    if root is None:
        return None
    left: list[object] = [root]
    while left:
        node = left.pop()
        if isinstance(node, list):
            left += node
        elif isinstance(node, dict):
            if node.get("type") in ("ARRAY_EXTRACT", "ARRAY_SLICE") and any(
                not _is_position(child, positions) for child in (node.get("children") or [])[1:]
            ):
                return True
            left += node.values()
    return False


def _is_position(node: object, positions: frozenset[str]) -> bool:
    """Return whether DuckDB's parsed index `node` is a key in quotes or a call of one of the functions `positions`."""
    if not isinstance(node, dict):
        return False
    if node.get("class") == "CONSTANT":
        return (node.get("literal") or {}).get("kind") == "STRING"
    return node.get("class") == "FUNCTION" and str(node.get("function_name")).lower() in positions


def _compares(node: dict[str, Any]) -> bool:
    """Return whether DuckDB's parsed expression `node` is a comparison, or one of them with AND, OR or NOT."""
    class_, type_ = node.get("class"), node.get("type")
    if class_ in ("COMPARISON", "BETWEEN") or type_ in ("COMPARE_IN", "COMPARE_NOT_IN"):
        return True
    if class_ == "CONJUNCTION" or type_ == "OPERATOR_NOT":
        return any(_compares(child) for child in node.get("children") or [] if isinstance(child, dict))
    return class_ == "FUNCTION" and str(node.get("function_name", "")).lower() in _COMPARING_FUNCTIONS


class SqlDialect:
    """How filter conditions are written in SQL; DuckDB's by default.

    Checks run in DuckDB and use these defaults. The query that fetches the data from the source uses the
    source's backend instead (`koality.backends.Backend` subclasses this), so a backend can override how
    filter values, date columns and date literals are written for its database.
    """

    #: Whether a backslash escapes a quote in a string literal (e.g. BigQuery's 'it\\'s'), as a user's SQL is read
    backslash_escapes: bool = False

    @property
    def sql_lexer(self) -> str:
        """Return how a user's SQL in this dialect is split into code, texts and comments: "duckdb" or "bigquery".

        "bigquery" (triple-quoted texts, `#` comments) with `backslash_escapes`; Snowflake's is "snowflake"
        (https://github.com/ottogroup/koality/issues/932), Redshift's "redshift", split as "duckdb"
        (https://github.com/ottogroup/koality/issues/949).
        """
        return "bigquery" if self.backslash_escapes else "duckdb"

    #: Whether `through_day` reads text with a time zone as its instant (DuckDB's), so a FreshnessCheck reads its
    #: latest value so too; a backend sending SQL to its source compares by date
    reads_text_offsets: bool = True

    #: Whether NaN orders above every number, as in DuckDB (so MIN skips it and `NaN >= x` is true). A source where
    #: it doesn't (e.g. BigQuery, whose MIN returns NaN if any value is NaN) computes no check at the source
    #: whose value depends on it (https://github.com/ottogroup/koality/issues/385)
    nan_is_largest: bool = True
    #: Matches an expression (without its quoted parts) this SQL computes otherwise than DuckDB, or not at all, e.g. an
    #: integer's division: see `computes`
    computes_otherwise: re.Pattern[str] | None = None
    #: Whether an array's first element is its 0th, not its 1st as in DuckDB: an expression with a subscript by an index
    #: is computed otherwise (`computes`, `has_index_subscript`), but by a function of `element_positions`
    counts_elements_from_zero: bool = False
    #: Functions (lowercase) of an index that say where it counts from, e.g. BigQuery's ORDINAL(1)
    element_positions: frozenset[str] = frozenset()
    #: Whether `try_cast` converts text as DuckDB's TRY_CAST does. A source where it doesn't (e.g. BigQuery, whose
    #: SAFE_CAST of '2024-01-10 08:00' to a DATE is NULL) computes no check with a `cast` at the source
    #: (https://github.com/ottogroup/koality/issues/455)
    casts_like_duckdb: bool = True

    #: Whether text is compared with a literal (a filter's value, a value set's) exactly, as in DuckDB. A source
    #: comparing by a collation (e.g. SQL Server's, by default case-insensitive and ignoring trailing spaces)
    #: computes no check at the source that does (https://github.com/ottogroup/koality/issues/476)
    compares_text_exactly: bool = True

    #: Whether distinct text values are told apart exactly, as in DuckDB. A source counting them by a collation (e.g.
    #: SQL Server's or MySQL's, where 'ok' and 'OK' are one value) computes no check counting distinct values at the
    #: source (https://github.com/ottogroup/koality/issues/476)
    counts_distinct_exactly: bool = True

    #: Whether DuckDB evaluates every expression right on the rows it scans from the source. Where it doesn't
    #: (ClickHouse, whose extension's `x IS NULL` can be false for a NULL and whose `x IN (...)` can crash), a check
    #: is computed on the scan only by SQL that is right there (`evaluates`), else on rows staged first
    #: (https://github.com/ottogroup/koality/issues/580)
    evaluates_scans: bool = True

    #: Whether DuckDB computes a check's query on the rows it scans from the source as on staged rows. Where it doesn't,
    #: a check reads its table's rows staged first, as with a database_accessor: MySQL's extension sends a whole query
    #: to MySQL, which computes it by its collation and coercions (https://github.com/ottogroup/koality/issues/891),
    #: SQL Server's doesn't apply a filter of a CTE read twice (https://github.com/ottogroup/koality/issues/901)
    computes_scans: bool = True

    #: A float 1 and 0, by which a source aggregate computes a share or an average as a float: `1e0` and `0e0`, but in
    #: Snowflake a number with an exponent is a fixed-point NUMBER, whose division and average have 6 decimals
    #: (https://github.com/ottogroup/koality/issues/752)
    float_one: str = "1e0"
    float_zero: str = "0e0"

    def format_filter_value(self, value: object, operator: str) -> str:
        """Format a filter value (or the parenthesized list for IN / NOT IN) as an SQL literal."""
        return format_filter_value(value, operator)

    def computes(self, expression: str, table: str | None = None) -> bool:  # noqa: ARG002
        """Return whether this SQL computes `expression` (a column of a check or a filter on `table`) as DuckDB does.

        Not one `computes_otherwise` matches, nor one with an array's element by an index where the first is the 0th
        (`counts_elements_from_zero`, `has_index_subscript`; in SQL DuckDB can't parse, any bracket): a filter on it is
        applied in DuckDB only (`filter_at_source`, https://github.com/ottogroup/koality/issues/860), and a check of it
        computed in DuckDB on fetched rows (`DataQualityCheck.source_name`, https://github.com/ottogroup/koality/issues/883).
        Nor, where texts take backslash escapes (`backslash_escapes`), one with a text read otherwise there
        (`reads_texts_otherwise`, https://github.com/ottogroup/koality/issues/938).
        """
        quoted = {"bigquery": QUOTED_ESCAPED, "snowflake": QUOTED_SNOWFLAKE}.get(self.sql_lexer, QUOTED)
        code = quoted.sub("", expression)
        if self.computes_otherwise is not None and self.computes_otherwise.search(code):
            return False
        if self.backslash_escapes and reads_texts_otherwise(expression, self.sql_lexer):
            return False
        if not self.counts_elements_from_zero:
            return True
        if quoted is not QUOTED:  # its texts as DuckDB parses them: only whether one is a key matters
            names = ("`", '"') if self.sql_lexer == "snowflake" else ("`",)
            expression = quoted.sub(lambda text: text[0] if text[0].startswith(names) else "''", expression)
        subscript = has_index_subscript(expression, self.element_positions)
        if subscript is None:  # not DuckDB's SQL: any bracket may be one, but `[]` or one of `element_positions`
            positions = "".join(rf"|\s*{re.escape(name)}\s*\(" for name in sorted(self.element_positions))
            subscript = re.search(rf"\[(?!\s*\]{positions})", code, re.IGNORECASE) is not None
        return not subscript

    def evaluates(self, expression: str) -> bool:
        """Return whether the source's rows give `expression` (a column or an aggregate) the right value as scanned."""
        return self.evaluates_scans or evaluates_unsized(expression)

    def collates(self, expression: str) -> bool:
        """Return whether the source may compute `expression` (its SQL, e.g. an aggregate) on the table by a collation.

        Of the table this dialect is for (`for_table`): comparing, ordering or counting text otherwise than DuckDB,
        which does so exactly, e.g. `'OK'` as `'ok'`. Where text isn't compared or counted exactly
        (`compares_text_exactly`, `counts_distinct_exactly`), an expression reading a column that may be text: of a
        text type, or whose type isn't known (`type_of`), any column of an expression DuckDB can't parse; not e.g.
        `COUNT(*)`. A backend knowing the table's collated columns tells by those (e.g. BigQuery's,
        https://github.com/ottogroup/koality/issues/966).

        Examples:
            >>> dialect = SqlDialect()
            >>> dialect.counts_distinct_exactly = False
            >>> dialect.collates("COUNT(DISTINCT status)"), dialect.collates("COUNT(*)")
            (True, False)

        """
        if self.compares_text_exactly and self.counts_distinct_exactly:
            return False
        names = referenced_names(expression)
        return names is None or any(may_be_text(self.type_of(name)) for name in names)

    def is_in(self, value: str, values: list[Any]) -> str:
        """Return whether `value` is one of `values`, without `IN` where that can crash (see `evaluates_scans`)."""
        if self.evaluates_scans:
            return f"{value} IN {self.format_filter_value(values, 'IN')}"
        return f"({' OR '.join(f'{value} = {self.format_filter_value(v, "=")}' for v in values)})"

    def for_table(self, table: str | None) -> Self:  # noqa: ARG002
        """Return this dialect as it writes SQL on `table`, e.g. a check's value or its date filter.

        This one; a backend reading tables of databases of other types (e.g. DuckDB's attached ones) returns one with
        that database's `compares_text_exactly` (https://github.com/ottogroup/koality/issues/715), one whose SQL
        depends on the types of `table`'s columns (e.g. Snowflake's) one that knows the table
        (https://github.com/ottogroup/koality/issues/574).
        """
        return self

    def filter_at_source(self, config: Mapping[str, Any], table: str | None = None) -> FilterAtSource:
        """Return how the source applies the filter `config` (of a check on `table`) to the rows it sends.

        "exact": it selects DuckDB's rows, so a check's value may be computed there. "wider": DuckDB's rows and maybe
        more; it's sent, the rows are filtered again in DuckDB, and no value is computed there. "none": it isn't sent,
        DuckDB alone applies it. At a source comparing text by a collation (`compares_text_exactly` False) a text filter
        is "wider" with `=`, `IN` or `LIKE`, else "none": e.g. `!= 'ok'` would drop 'OK' there
        (https://github.com/ottogroup/koality/issues/526). Where NaN isn't the largest value (`nan_is_largest`), a
        filter with a NaN value is "none": NaN equals itself in DuckDB, not e.g. in BigQuery
        (https://github.com/ottogroup/koality/issues/754), and so is a column with a comparison of its own
        (`amount > 0`) at such a source or one comparing text by a collation
        (https://github.com/ottogroup/koality/issues/871); so is one on an expression that the source's rows may give
        another value as scanned (`evaluates`, but a date filter's), or that its SQL computes otherwise
        (`computes`, https://github.com/ottogroup/koality/issues/860). Every other filter is "exact".
        """
        if config.get("type") != "date" and not self.computes(str(config.get("column", "")), table):
            return "none"
        if config.get("type") != "date" and not self.evaluates(str(config.get("column", ""))):
            return "none"
        if config.get("type") != "date" and self.compares_within(str(config.get("column", "")), table):
            return "none"
        if not self.nan_is_largest and any(isinstance(v, float) and math.isnan(v) for v in filter_values(config)):
            return "none"
        if self.compares_text_exactly or not compares_text(config):
            return "exact"
        return "wider" if config.get("operator", "=") in ("=", "IN", "LIKE") else "none"

    def compares_otherwise(self, table: str, columns: Iterable[str]) -> bool:  # noqa: ARG002
        """Return whether the source compares one of `columns` of `table` as another type than DuckDB reads it.

        Then a check reading it doesn't run its query on the table as scanned, which a source may compute as a whole
        (see `computes_scans`), but on its rows staged first. False by default.
        """
        return False

    def compares_within(self, column: str, table: str | None = None) -> bool:  # noqa: ARG002
        """Return whether a filter's `column` has a comparison of its own (`amount > 0`) the source may make otherwise.

        Where NaN isn't the largest value or text is compared by a collation, as the filter's own operator would be
        (https://github.com/ottogroup/koality/issues/871).
        """
        differs = not self.nan_is_largest or not self.compares_text_exactly
        # Not the source's own SQL, which DuckDB can't apply to the fetched rows (e.g. Redshift's GETDATE())
        return differs and has_comparison(column) and is_duckdb_sql(column)

    def column(self, column: str) -> str:
        """Return a configured column as this SQL names it: a DuckDB keyword quoted (see `quote_reserved`).

        A backend for a database that quotes names otherwise (e.g. with backticks) or reads `"name"` as text overrides
        this.
        """
        return quote_reserved(column)

    def operand(self, column: str, *, strict: bool = False) -> str:
        """Return a configured column (`column`) as it's written next to an operator (`as_operand`)."""
        # By the column as configured: a source may quote its texts otherwise
        name = self.column(column)
        return f"({name})" if _has_operator(column, strict=strict) else name

    def type_of(self, column: str) -> str | None:  # noqa: ARG002
        """Return the DuckDB type of `column` (SQL) of the table this dialect is for (`for_table`); None if not known.

        Only a dialect whose SQL DuckDB runs tells, by which `koality.comparison` compares it with a value.
        """
        return None

    def date_column(self, column: str, date_format: str | None = None) -> str:
        """Return `column` converted to a date, as compared by date filters.

        `date_format` is the date filter's `format` (https://github.com/ottogroup/koality/issues/686): a strptime format
        of the column's text or integer, or `epoch_s` / `epoch_ms` for a number of seconds or milliseconds since 1970
        (its day as a TIMESTAMPTZ's, in the session's time zone).

        A column whose type is DATE (`type_of`) as it is: a query an extension sends to its database whole (e.g.
        MySQL's) would compare `CAST(day AS DATE)` there, which can't use an index on `day`
        (https://github.com/ottogroup/koality/issues/920).
        """
        if date_format is None:
            type_ = self._known_type(column)
            if type_ == "TIMESTAMP_NS":
                # By its text: DuckDB rounds it to microseconds to cast it, 23:59:59.9999995 to the next day
                # (https://github.com/ottogroup/koality/issues/951)
                return f"CAST(strftime({column}, '%Y-%m-%d') AS DATE)"
            return column if type_ == "DATE" else f"CAST({column} AS DATE)"
        if divisor := EPOCH_FORMATS.get(date_format):
            seconds = f"CAST({column} AS DOUBLE)" + (f" / {divisor}" if divisor > 1 else "")
            return f"CAST(to_timestamp({seconds}) AS DATE)"
        return f"CAST(strptime(CAST({column} AS VARCHAR), {self.format_filter_value(date_format, '=')}) AS DATE)"

    def day_condition(self, column: str, operator: str, value: object, date_format: object = None) -> str:
        """Return the condition that `column`'s day (`date_column`) is `operator` the date `value` (an ISO date).

        `operator` is one of `=`, `!=`, `<`, `<=`, `>`, `>=`, or `BETWEEN` with a pair of dates (the first None for
        all days up to the second); a `value` of None is `IS NULL` (`IS NOT NULL` with `!=`).

        A TIMESTAMP column's (`type_of`, `_RANGED_TIMESTAMPS`) without a `date_format` as a range of the column, e.g.
        `(ts >= TIMESTAMP '2024-01-10' AND ts < TIMESTAMP '2024-01-11')` for `= '2024-01-10'`: the same rows as its
        day (`date_column`), but a source can use an index on the column for it, e.g. MySQL, to which its extension
        sends a query whole without a database_accessor (https://github.com/ottogroup/koality/issues/937). A
        TIMESTAMP_NS's too, whose cast DuckDB rounds (https://github.com/ottogroup/koality/issues/951).
        """
        type_ = None if date_format or operator not in _DAY_RANGES else self._known_type(column)
        ranged = type_ in _RANGED_TIMESTAMPS
        if value is None:
            day = column if ranged else day_of(self, column, date_format)
            return f"{day} IS {'NOT ' if operator == '!=' else ''}NULL"
        start, end = value if operator == "BETWEEN" else (value, value)  # ty: ignore[not-iterable]
        if not ranged or (bounds := _day_bounds(start, end, nanoseconds=type_ == "TIMESTAMP_NS")) is None:
            day = day_of(self, column, date_format)
            if operator != "BETWEEN":
                return f"{day} {operator} {self.date_literal(value)}"
            if start is None:
                return f"{day} <= {self.date_literal(end)}"
            return f"{day} BETWEEN {self.date_literal(start)} AND {self.date_literal(end)}"
        # The first midnight of the days, and the one after them
        first, after = bounds
        if operator == "BETWEEN" and first is None:
            operator = "<="
        return _DAY_RANGES[operator].format(column=column, first=first, after=after)

    def _known_type(self, column: str) -> str | None:
        """Return `column`'s type (`type_of`); None if it can't be looked up, as a cast is right for any type."""
        try:
            return self.type_of(column)
        except duckdb.InterruptException:
            raise
        except duckdb.Error:
            # The query reading it reports e.g. a lost connection
            return None

    def date_literal(self, value: object) -> str:
        """Return the date `value` (an ISO date string) as a date literal."""
        return f"DATE {self.format_filter_value(value, '=')}"

    def through_day(self, column: str, day: str, time_zone: str | None = None) -> str:
        """Return whether the timestamp or date `column` is on or before `day` (an ISO date).

        In DuckDB, text (e.g. from SQLite) with a time zone (`TEXT_TIME_ZONE`) is compared as the instant it is, as a
        FreshnessCheck reads its latest value (https://github.com/ottogroup/koality/issues/423,
        https://github.com/ottogroup/koality/issues/481); other values, and text with a zone DuckDB can't read (an
        error only if it's the latest value), by their date. Instants up to the end of `day` in `time_zone` (UTC if
        None, https://github.com/ottogroup/koality/issues/687).
        """
        end_of_day = day_start(dt.date.fromisoformat(day) + dt.timedelta(days=1), time_zone)
        end = f"TIMESTAMPTZ '{end_of_day.isoformat(sep=' ')}+00'"
        # At most the last second a TIMESTAMPTZ_NS holds, which DuckDB converts the end to as it compares one with it
        end_ns = (
            f"TIMESTAMPTZ '{min(end_of_day, dt.datetime.fromisoformat('2262-04-11 23:47:16')).isoformat(sep=' ')}+00'"
        )
        by_date = f"{self.date_column(column)} <= {self.date_literal(day)}"
        # As text, which binds for any type, though only text takes that branch; upper-cased for a z
        text = f"upper(trim(CAST({column} AS VARCHAR)))"
        # A TIMESTAMPTZ as its instant too, whatever the session's time zone (https://github.com/ottogroup/koality/issues/422)
        return (
            f"CASE WHEN typeof({column}) = 'TIMESTAMP WITH TIME ZONE' THEN TRY_CAST({column} AS TIMESTAMPTZ) < {end} "
            # Not as a TIMESTAMPTZ, which 23:59:59.999999999 is rounded up to the next day in
            f"WHEN typeof({column}) = 'TIMESTAMPTZ_NS' THEN TRY_CAST({column} AS TIMESTAMPTZ_NS) < {end_ns} "
            f"WHEN {is_text_sql(column)} AND regexp_matches({text}, '{TEXT_TIME_ZONE}') "
            f"THEN COALESCE({text_timestamptz(text, 'TRY_CAST')} < {end}, {by_date}) ELSE {by_date} END"
        )

    def regex_match(self, value: str, pattern: str) -> str | None:
        """Return whether `value` matches the regular expression `pattern` (a literal) anywhere, NULL for NULL.

        None where the source may match a `value` that isn't text, an error in DuckDB, which then matches the fetched
        rows (https://github.com/ottogroup/koality/issues/615).
        """
        return f"regexp_matches({value}, {pattern})"

    def is_text(self, column: str) -> str | None:
        """Return whether `column` is text, also an ENUM's, by its type (DuckDB's `typeof`); None if SQL can't tell.

        A ValueSetCheck compares a set with numbers as text with such a column
        (https://github.com/ottogroup/koality/issues/546); where this is None, it isn't computed at the source
        (https://github.com/ottogroup/koality/issues/585).
        """
        return f"{is_text_sql(column)} OR starts_with(typeof({column}), 'ENUM(')"

    def row_value(self, columns: list[str]) -> str | None:
        """Return `columns` as one value, equal for equal values (NULLs too), e.g. to count distinct combinations.

        None where SQL can't write such a value: a composite key's duplicates are then counted on fetched rows
        (https://github.com/ottogroup/koality/issues/753).
        """
        return f"({', '.join(columns)})"

    def try_cast(self, value: str, type_: str) -> str:
        """Return `value` converted to the DuckDB type `type_` (e.g. `DATE`), NULL where it can't be converted."""
        return f"TRY_CAST({value} AS {type_})"

    def magnitude(self, value: str) -> str | None:
        """Return the absolute value of the floating-point number `value` as a DOUBLE; NULL if it isn't one.

        What a ReconciliationCheck's DOUBLE SUM or AVG is compared relative to
        (https://github.com/ottogroup/koality/issues/676): NULL of an exact number, whose SUM and AVG DuckDB computes
        exactly, and of e.g. an INTERVAL, which DuckDB sums too. None if the dialect can't tell (no scale then).
        """
        return f"ABS(TRY_CAST(IF(typeof({value}) IN ('DOUBLE', 'FLOAT'), {value}, NULL) AS DOUBLE))"


DUCKDB_DIALECT = SqlDialect()


class TypedDialect(SqlDialect):
    """DuckDB's SQL on a table or rows whose columns' types are known (see `koality.comparison`)."""

    def __init__(self, type_of: Callable[[str], str | None]) -> None:
        """Take the function that returns a column's (SQL) type, None if it isn't known."""
        self._type_of = type_of

    def type_of(self, column: str) -> str | None:
        """Return the type of `column`."""
        return self._type_of(column)


# Words that start a clause: lines starting with them sit at their block's level, other lines are indented below
_SQL_CLAUSE = re.compile(
    r"(?:SELECT|FROM|WHERE|AND|OR|GROUP\s+BY|ORDER\s+BY|HAVING|QUALIFY|LIMIT|OFFSET|WITH|UNION|INTERSECT|EXCEPT"
    r"|(?:LEFT|RIGHT|INNER|FULL|CROSS)?\s*(?:OUTER\s+)?JOIN|ON)\b",
    re.IGNORECASE,
)
_SQL_CASE_BRANCH = re.compile(r"(?:WHEN|ELSE)\b", re.IGNORECASE)
_SQL_AND = re.compile(r"AND\b", re.IGNORECASE)
# A BETWEEN whose AND is on a later line, which continues the condition rather than starting one
_SQL_OPEN_BETWEEN = re.compile(r"\bBETWEEN\b(?!.*\bAND\b)", re.IGNORECASE)
_SQL_QUOTES = {"'": "'", '"': '"', "`": "`"}


def _scan_sql_line(
    line: str,
    quote: str | None,
    stack: list[list[int]],
    indent: int,
    *,
    backslash_escapes: bool,
) -> str | None:
    """Advance the quote state and bracket `stack` ([opener's line indent, clause seen]) over `line`.

    Returns the quote still open at the end of `line`.
    """
    i = 0
    while i < len(line):
        char = line[i]
        if quote:
            if backslash_escapes and char == "\\":
                i += 1  # The next character is escaped
            elif char == quote:
                # A doubled quote is an escaped one, inside the literal
                if i + 1 < len(line) and line[i + 1] == quote:
                    i += 1
                else:
                    quote = None
        elif char == "-" and line.startswith("--", i):
            break  # A comment runs to the end of the line
        elif char in _SQL_QUOTES:
            quote = _SQL_QUOTES[char]
        elif char == "(":
            stack.append([indent, 0])
        elif char == ")" and stack:
            stack.pop()
        i += 1
    return quote


def _indent_sql(sql: str, *, backslash_escapes: bool, margin: str) -> tuple[str, bool]:
    """Return `sql` re-indented (see `format_sql`), and whether a quote is still open at its end."""
    lines: list[str] = []
    quote: str | None = None
    stack: list[list[int]] = []
    open_between = False
    for raw in sql.split("\n"):
        if quote:
            # The line continues a literal: keep its leading whitespace, which is part of the value
            text, stripped_start = raw, False
        else:
            text, stripped_start = raw.lstrip(), True
            if not text.strip():
                continue
        indent = 0
        if stripped_start:
            if text.startswith(")") and stack:
                indent = stack[-1][0]
            else:
                # In a bracket, only the lines below a clause keyword are indented further than it
                base, below_clause = (stack[-1][0] + 4, stack[-1][1]) if stack else (0, 1)
                if _SQL_CLAUSE.match(text) and not (open_between and _SQL_AND.match(text)):
                    indent = base
                    if stack:
                        stack[-1][1] = 1
                else:
                    indent = base + 4 * below_clause + (4 if _SQL_CASE_BRANCH.match(text) else 0)
            open_between = bool(_SQL_OPEN_BETWEEN.search(text))
        quote = _scan_sql_line(text, quote, stack, indent, backslash_escapes=backslash_escapes)
        # Trailing whitespace inside a literal that continues on the next line is part of the value too
        text = text if quote else text.rstrip()
        lines.append(margin + " " * indent + text if stripped_start else text)
    return "\n".join(lines), quote is not None


def format_sql(sql: str, margin: str = "") -> str:
    r"""Return `sql` re-indented for reading (e.g. in `koality explain` and verbose logs); it is not run.

    koality assembles each check's SQL from fragments that are indented differently. Here every line is indented by
    its clause and bracket depth: a clause keyword (`SELECT`, `FROM`, `WHERE`, `AND`, `JOIN`, ...) at its block's
    level, other lines 4 spaces deeper (the `AND` of a `BETWEEN` too), the lines inside a bracket that ends a line 4
    further than its opening line, and a closing bracket's line at its opening line's indent. Blank lines are
    dropped. Whitespace inside a string literal or quoted identifier, also one spanning lines, is kept as it is, so
    the values shown are those the query compares. Quotes are escaped by doubling them, or, if that leaves a literal
    open (e.g. BigQuery's `'O\'Brien'`), by a backslash. `margin` prefixes every line except those continuing a
    literal (e.g. to indent the SQL in a block of text, which `textwrap.indent` would do inside the literal too).

    Examples:
        >>> print(format_sql("        SELECT\n            COUNT(*) AS n\n        FROM t\nWHERE\n    x = 'a  b'"))
        SELECT
            COUNT(*) AS n
        FROM t
        WHERE
            x = 'a  b'

    """
    formatted, quote_open = _indent_sql(sql, backslash_escapes=False, margin=margin)
    if quote_open:
        formatted, _ = _indent_sql(sql, backslash_escapes=True, margin=margin)
    return formatted
