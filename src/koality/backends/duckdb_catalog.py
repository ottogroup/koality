# Copyright (c) 2026 koality maintainers
"""The default backend: any database DuckDB attaches as a catalog (DuckDB files, Postgres, MySQL, SQLite, ...)."""

import contextlib
import copy
import datetime as dt
import itertools
import json
import logging
import math
import random
import re
import time
import uuid
from collections.abc import Callable, Iterable, Mapping, Sequence
from decimal import Decimal
from typing import Any, ClassVar, NamedTuple

import duckdb

from koality.backends.base import (
    HISTORY_COLUMNS,
    LATEST_KEY_COLUMNS,
    MAX_FILTERED_TABLES,
    Backend,
    ResultKey,
    keys_columns,
    latest_rows_sql,
    result_columns,
    result_key_conditions,
)
from koality.comparison import is_number_type
from koality.exceptions import DatabaseError
from koality.models import DatabaseProvider
from koality.utils import (
    ZONED_TYPES,
    BoundTypes,
    FilterAtSource,
    SqlDialect,
    column_names,
    filter_values,
    has_comparison,
    identifier_selects,
    qualify_table_name,
    quote_identifier,
    split_catalog,
    sql_literal,
)

log = logging.getLogger(__name__)

_CATALOG_TABLE_PARTS = 2
# Types of attached databases whose floating-point columns can't store infinity or NaN, or whose extension can't write
# it to every column (Oracle's, https://github.com/ottogroup/koality/issues/571)
_WITHOUT_INFINITY = frozenset({"mysql", "mssql", "oracle", "oracle_scanner"})
# Types of attached databases that compare text by a collation, by default case-insensitively: their extension sends
# a comparison with a literal as it is (mssql) or with a binary collation (mysql, also MariaDB), and COUNT(DISTINCT) as
# it is (https://github.com/ottogroup/koality/issues/476)
_COLLATED_LITERALS = frozenset({"mssql"})
_COLLATED_DISTINCT = frozenset({"mssql", "mysql"})
# Types of attached databases whose extension returns a scan's vectors without their size, on which DuckDB evaluates
# some expressions wrongly (`SqlDialect.evaluates_scans`, https://github.com/ottogroup/koality/issues/580; reported as
# https://github.com/altertable-ai/duckdb-clickhouse/issues/7)
_UNSIZED_SCANS = frozenset({"clickhouse"})
# Types of attached databases whose extension caches their catalog without expiry (`mssql_catalog_cache_ttl` 0), so a
# table another session created isn't found until it's refreshed (https://github.com/ottogroup/koality/issues/900)
_CACHED_CATALOGS = frozenset({"mssql"})
# Types of attached databases whose extension computes a query on its tables otherwise than DuckDB
# (`SqlDialect.computes_scans`): MySQL's sends it whole to MySQL (also MariaDB's,
# https://github.com/ottogroup/koality/issues/891), SQL Server's loses a filter of a CTE read twice
# (https://github.com/ottogroup/koality/issues/901)
_UNFAITHFUL_SCANS = frozenset({"mysql", "mssql"})
# Types of attached databases whose extension writes a text value into the filter it pushes into its scan without
# escaping a backslash, which the source may read as an escape: MySQL and MariaDB always, Postgres with
# standard_conforming_strings off (https://github.com/ottogroup/koality/issues/701,
# https://github.com/ottogroup/koality/issues/716)
_BACKSLASH_ESCAPES = frozenset({"mysql", "postgres"})
# Types of attached databases whose extension compares a FLOAT column with a filter's value it pushes into its scan in
# double precision, where e.g. the stored 0.1 isn't 0.1 (https://github.com/ottogroup/koality/issues/702,
# https://github.com/duckdb/duckdb-mysql/issues/394, https://github.com/duckdb/duckdb-postgres/issues/688; fixed
# upstream by https://github.com/duckdb/duckdb-mysql/pull/396 and https://github.com/duckdb/duckdb-postgres/pull/693)
_FLOAT_IN_DOUBLE = frozenset({"mysql", "postgres"})
# Postgres's text types (by `pg_type.typname`) that compare otherwise than DuckDB, which reads them as VARCHAR: citext
# case-insensitively, character(n) (bpchar) without trailing blanks (https://github.com/ottogroup/koality/issues/706,
# https://github.com/duckdb/duckdb-postgres/issues/689; fixed upstream by
# https://github.com/duckdb/duckdb-postgres/pull/694)
_POSTGRES_LOOSE_TEXT = ("citext", "bpchar")
# Postgres's types that compare as DuckDB's VARCHAR does; a column DuckDB reads as VARCHAR of any other type (e.g. json,
# inet, money) is compared there as its own type, or not at all (https://github.com/ottogroup/koality/issues/885)
_POSTGRES_PLAIN_TEXT = ("text", "varchar", "name", "char")
# Postgres's type DuckDB reads as DOUBLE that compares as one: not a numeric without precision, an exact number there,
# which a filter's value, rounded to a double, may not equal (https://github.com/ottogroup/koality/issues/920)
_POSTGRES_DOUBLE = "float8"
# Types of attached databases whose columns' own types (`_source_column_kinds`) tell a filter the source would apply
# otherwise: the extension reads e.g. MySQL's JSON or TIME as VARCHAR, its TINYINT(1) as BOOLEAN, its BIT as BLOB
# (https://github.com/ottogroup/koality/issues/898, https://github.com/ottogroup/koality/issues/911), SQL Server's
# text, ntext or xml as VARCHAR (https://github.com/ottogroup/koality/issues/902)
_TYPED_SOURCES = frozenset({"mysql", "postgres", "mssql"})
# Of each, the DuckDB types of its columns whose own types are looked up
_LOOKED_UP_TYPES = {
    "mysql": ("VARCHAR", "BOOLEAN", "BLOB", "DOUBLE"),
    "postgres": ("VARCHAR", "DOUBLE"),
    "mssql": ("VARCHAR",),
}
# A MySQL text column of a binary collation (e.g. utf8mb4_bin, MariaDB's JSON), which a query sent to MySQL whole reads
# as a BLOB, comparing it with a number as MySQL does (https://github.com/ottogroup/koality/issues/917)
_MYSQL_BINARY_TEXT = "binary text"
# MySQL's (`information_schema.columns.data_type`, or `column_type` for TINYINT(1)) and SQL Server's
# (`INFORMATION_SCHEMA.COLUMNS.DATA_TYPE`) types read as such, compared there otherwise than DuckDB compares the value
# A DECIMAL of more than 38 digits, read as DOUBLE, is exact there (https://github.com/ottogroup/koality/issues/905)
_MYSQL_OWN_TYPES = ("json", "time", "tinyint(1)", "bit", _MYSQL_BINARY_TEXT, "decimal")
_MSSQL_OWN_TYPES = ("text", "ntext", "xml", "sql_variant")


# Table functions of the extensions whose scans take filters, by prefix, with their database's type
_SCAN_FUNCTIONS = {"postgres_": "postgres", "mysql_": "mysql", "mssql_": "mssql", "clickhouse_": "clickhouse"}


def _view_tables(sql: str) -> list[tuple[str, str, str, str | None]] | None:
    """Return the tables the query of a view's `sql` (`CREATE VIEW ... AS <query>`) reads; None if it can't be parsed.

    Each as its catalog, schema and name (empty if not given), or a table function as its name (lower-cased).

    Examples:
        >>> _view_tables('CREATE VIEW "v AS w" (x) AS SELECT * FROM src.paths JOIN postgres_scan(1, 2, 3) ON true;')
        [('', 'src', 'paths', None), ('', '', '', 'postgres_scan')]

    """
    encoded = sql.encode()
    # At byte offsets, each token up to the next
    tokens = [*duckdb.tokenize(sql), (len(encoded), None)]
    # The query after the first keyword AS, as the view's name and columns are names
    start = next(
        (
            end
            for (position, kind), (end, _) in itertools.pairwise(tokens)
            if kind == duckdb.token_type.keyword and encoded[position:end].strip().upper() == b"AS"
        ),
        None,
    )
    if start is None:
        return None
    return _query_tables(encoded[start:].decode().strip().removesuffix(";"))


def _query_tables(query: str) -> list[tuple[str, str, str, str | None]] | None:
    """Return the tables `query` reads (see `_view_tables`); None if DuckDB can't parse it."""
    with duckdb.connect() as connection:
        (serialized,) = connection.execute("SELECT json_serialize_sql(?)", [query]).fetchone()  # ty:ignore[not-iterable]
    parsed = json.loads(serialized)
    if parsed.get("error"):
        return None
    tables: list[tuple[str, str, str, str | None]] = []
    pending: list[object] = [parsed]
    while pending:
        node = pending.pop(0)
        if isinstance(node, list):
            pending[:0] = node
            continue
        if not isinstance(node, dict):
            continue
        if node.get("type") == "BASE_TABLE":
            tables.append((node.get("catalog_name") or "", node.get("schema_name") or "", node["table_name"], None))
        elif node.get("type") == "TABLE_FUNCTION":
            function = node.get("function") or {}
            tables.append(("", "", "", str(function.get("function_name", "")).lower()))
        pending[:0] = list(node.values())
    return tables


def _table_candidates(catalog: str, schema: str, view: tuple[str, str, str]) -> list[tuple[str, str | None]]:
    """Return the catalogs (with the schema, if known) a table a view names with `catalog` and `schema` may be in.

    `view` is the view's catalog and schema, and the session's current database.
    """
    if catalog:
        return [(catalog, schema or None)]
    view_catalog, view_schema, current = view
    if schema:
        # `catalog.table`, or `schema.table` of the view's catalog
        return [(schema, None), (view_catalog, schema)]
    return [(view_catalog, view_schema), (current, None)]


def _negative_infinity(value: object) -> bool:
    """Return whether `value` is negative infinity, also as text DuckDB reads as one (e.g. '-inf', '-Infinity')."""
    if isinstance(value, str):
        try:
            value = float(value)
        except ValueError:
            return False
    return isinstance(value, float) and value == -math.inf


# A number as text, which MySQL converts as DuckDB does if it's finite, not -0 and of at most 15 significant digits
_PLAIN_NUMBER = re.compile(r"\s*[+-]?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?\s*", re.ASCII)
_DOUBLE_DIGITS = 15
# From it on, a double doesn't hold every integer: MySQL compares a BIGINT with a text as doubles, DuckDB exactly
_DOUBLE_INTEGERS = 2**53


def _converted_alike(value: object) -> bool:
    """Return whether MySQL compares the text `value` with a number column as DuckDB does, as the number it is.

    Not e.g. 'inf' or 'nan', 0 there; '-0.0' (or '-1e-400', -0.0 as a double), which the extension sends as
    `'-0.0'::DOUBLE`, a syntax error there; nor a number of more digits than a double holds, or from 2**53 on, which
    MySQL compares as a double
    (https://github.com/ottogroup/koality/issues/905).

    Examples:
        >>> [_converted_alike(value) for value in ("17", " 1.5", "1e3", 17, "inf", "nan", "-0.0", "1e400", "0x10")]
        [True, True, True, True, False, False, False, False, False]
        >>> [_converted_alike(value) for value in ("12345678901234567890", "1e1000000", "\u0661\u0667", "-1e-400")]
        [False, False, False, False]
        >>> [_converted_alike(value) for value in ("1e16", "9007199254740992", "999999999999999", "0.000001")]
        [False, False, True, True]

    """
    if not isinstance(value, str) or not _PLAIN_NUMBER.fullmatch(value):
        return not isinstance(value, str)
    number = Decimal(value.strip())
    double = float(number)
    if not math.isfinite(double) or abs(double) >= _DOUBLE_INTEGERS or math.copysign(1, double) < 0 == double:
        return False
    return len(number.normalize().as_tuple().digits) <= _DOUBLE_DIGITS


# Types of attached databases whose writes to two tables DuckDB commits in one transaction of theirs
# (https://github.com/ottogroup/koality/issues/679); the tables are created before it, as MySQL commits a CREATE at once
_TRANSACTIONAL = frozenset({"duckdb", "ducklake", "mysql", "oracle_scanner", "postgres", "sqlite"})
# Types of attached databases whose extension drops a table it creates IF NOT EXISTS before creating it
# (https://github.com/duckdb/duckdb-mysql/issues/393; fixed upstream by https://github.com/duckdb/duckdb-mysql/pull/395)
_DROPS_ON_CREATE = frozenset({"mysql"})
# SQLite's errors when another connection holds the lock a statement needs (SQLITE_BUSY, SQLITE_LOCKED)
_LOCKED = ("database is locked", "database table is locked")
# MySQL's and MariaDB's error of a statement whose transaction they rolled back, as it and another waited for each other
_DEADLOCK = "Deadlock found when trying to get lock"
_NEITHER = "so neither the run's results nor its keys were persisted"
#: Seconds to wait, about half a minute in all, before each try again of a write that found its database locked,
#: or that a deadlock rolled back
LOCK_RETRY_DELAYS: tuple[float, ...] = (0.1, 0.2, 0.5, 1.0, 2.0, 4.0, 8.0, 15.0)


class _Insert(NamedTuple):
    """An INSERT of a run's `what` ("results" or "keys") into `target`, its table created by `create` if needed."""

    what: str
    target: str
    create: str
    rows: Sequence[dict]
    # The table's columns and their types, INSERT_TIMESTAMP's `timestamp` (SQL of a parameter) of `insert_timestamp`
    columns: dict[str, str]
    insert_timestamp: dt.datetime
    timestamp: str
    # The path and type of the attached database `target` is in (see `DuckDBBackend._database_of`), and its name
    database: tuple[str | None, str | None]
    catalog: str | None


def _lock_problem(error: duckdb.Error) -> str | None:
    """Return what kept `error`'s statement from a lock that another connection held, None if it's another error."""
    if _DEADLOCK in str(error):
        return "A deadlock with another write, maybe another run's, rolled this one back"
    if any(message in str(error) for message in _LOCKED):
        return "The database is locked, maybe by another run writing it"
    return None


def _retrying_locks[T](attempt: Callable[[], T]) -> T:
    """Return `attempt()`, called again after `LOCK_RETRY_DELAYS` while it fails for a lock (`_lock_problem`).

    `attempt` is a transaction, or its statements up to the COMMIT, rolled back if it fails, as MySQL itself does one
    of those in a deadlock (https://github.com/ottogroup/koality/issues/823). So that runs that overlap don't lose
    their results to one another's writes, which are short; SQLite's busy timeout doesn't wait for a lock that a
    connection's transaction would upgrade to (https://github.com/ottogroup/koality/issues/680).
    """
    for delay in (*LOCK_RETRY_DELAYS, None):
        try:
            return attempt()
        except duckdb.Error as e:
            if delay is None or (problem := _lock_problem(e)) is None:
                raise
            # Jittered, so that runs waiting together don't try together again
            wait = delay * random.uniform(0.75, 1.25)  # noqa: S311 - not for security
            log.warning("%s: trying again in %.1f s", problem, wait)
            time.sleep(wait)
    msg = "unreachable"
    raise AssertionError(msg)


def _together_failure(step: _Insert | str, inserts: list[_Insert]) -> str:
    """Return the error of `inserts` in one transaction that failed at `step`: an insert, "begin" or "commit"."""
    if isinstance(step, _Insert):
        return f"Could not persist {step.what} to {step.target}, {_NEITHER}"
    tables = " and ".join(f"the {insert.what} to {insert.target}" for insert in inserts)
    if step == "commit":
        # E.g. a connection lost after the database committed
        return (
            f"Could not commit the transaction of {tables}; they may have been persisted: look for INSERT_TIMESTAMP "
            f"{inserts[0].insert_timestamp}"
        )
    return f"Could not {step} the transaction of {tables}, {_NEITHER}"


def _finite(value: object) -> object:
    """Return `value`, or None for an infinite or NaN number."""
    return None if isinstance(value, float) and not math.isfinite(value) else value


#: The schema a table name without one is in, per type of attached database (`duckdb_databases().type`)
_DEFAULT_SCHEMAS = {
    "duckdb": "main",
    "sqlite": "main",
    "ducklake": "main",
    "postgres": "public",
    "mssql": "dbo",
    # The user's own, or the schema named in ATTACH
    "oracle": "main",
    "oracle_scanner": "main",
}
#: A table's name or schema written without quotes in `DuckDBBackend.tables`
_PLAIN_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


class DuckDBBackend(Backend):
    """Reads and writes through DuckDB's catalog of the attached database, or the session's own tables.

    Used for every attached database without a dedicated backend. `table` and `result_table` resolve
    inside the `database_accessor` catalog (see `koality.utils.qualify_table_name`).
    """

    type: ClassVar[str] = "duckdb"

    reads_text_offsets = True
    applies_time_zone = True
    #: A subclass sending its SQL to another engine (e.g. through a `*_query` function) sets it to False
    parses_like_duckdb: ClassVar[bool] = True

    def __init__(
        self,
        duckdb_client: duckdb.DuckDBPyConnection,
        database_accessor: str,
        database_provider: DatabaseProvider | None,
        *,
        owns_connection: bool = False,
    ) -> None:
        """Bind the backend (see `Backend`); how the source compares text follows the attached database's type."""
        super().__init__(duckdb_client, database_accessor, database_provider, owns_connection=owns_connection)
        catalog_type = str(database_provider.type).lower() if database_provider is not None else ""
        self.compares_text_exactly = catalog_type not in _COLLATED_LITERALS
        self.counts_distinct_exactly = catalog_type not in _COLLATED_DISTINCT
        self.evaluates_scans = catalog_type not in _UNSIZED_SCANS
        self.computes_scans = catalog_type not in _UNFAITHFUL_SCANS
        self._catalog_types: dict[str | None, frozenset[str]] = {}
        self._column_kinds: dict[str, dict[str, set[str]] | None] = {}
        # The table it writes SQL on (`for_table`), and the types of its columns compared with a value (`type_of`)
        self._table: str | None = None
        # Looked up once a run (`forget_types`), shared by its copies (`for_table`): each table's reference
        # (`table_ref`), and the types of its columns (https://github.com/ottogroup/koality/issues/892)
        self._table_refs: dict[str, str] = {}
        self._column_types = BoundTypes(duckdb_client)

    def through_day(self, column: str, day: str, time_zone: str | None = None) -> str:
        """Return whether `column` is on or before `day`, also text with a time zone (see `SqlDialect.through_day`)."""
        return SqlDialect.through_day(self, column, day, time_zone)

    def is_text(self, column: str) -> str | None:
        """Return whether `column` is text by DuckDB's `typeof`, which DuckDB evaluates on the catalog's rows.

        None for a catalog comparing text by a collation (`compares_text_exactly`), whose comparisons the extension
        sends to the source (https://github.com/ottogroup/koality/issues/585): a set with numbers is computed on
        fetched rows there.
        """
        return SqlDialect.is_text(self, column) if self.compares_text_exactly else None

    def magnitude(self, value: str) -> str | None:
        """Return `SqlDialect.magnitude` by DuckDB's `typeof`, None where DuckDB may not evaluate it (see `is_text`)."""
        return SqlDialect.magnitude(self, value) if self.compares_text_exactly else None

    def for_table(self, table: str | None) -> "DuckDBBackend":
        """Return this backend as it computes a check's value on `table`, by the type of the database it's in.

        `compares_text_exactly`, `counts_distinct_exactly`, `evaluates_scans`, `computes_scans`, `is_text` and
        `magnitude` are the accessor's and those of the type of the database `table` is in, or of a DuckDB view's tables
        (`_catalog_types_of`), e.g. SQL Server's collation for a table qualified into an attached SQL Server while the
        accessor is a DuckDB file
        (https://github.com/ottogroup/koality/issues/715). `type_of` tells the types of `table`'s columns.
        """
        types = self._catalog_types_of(table)
        exactly = self.compares_text_exactly and not types & _COLLATED_LITERALS
        distinct = self.counts_distinct_exactly and not types & _COLLATED_DISTINCT
        evaluates = self.evaluates_scans and not types & _UNSIZED_SCANS
        computes = self.computes_scans and not types & _UNFAITHFUL_SCANS
        dialect = copy.copy(self)
        dialect._table = table  # noqa: SLF001
        dialect.compares_text_exactly, dialect.counts_distinct_exactly, dialect.evaluates_scans = (
            exactly,
            distinct,
            evaluates,
        )
        dialect.computes_scans = computes
        return dialect

    def forget_types(self) -> None:
        """Forget the types `type_of` and the references `table_ref` looked up, which may change between runs."""
        self._table_refs.clear()
        self._column_types.clear()

    def type_of(self, column: str) -> str | None:
        """Return the type of `column` (SQL) of the table (`for_table`), looked up once a run; None without one.

        None too for a subclass sending its SQL to another engine, whose own types these aren't (`parses_like_duckdb`).
        A table's columns' types are those of one `DESCRIBE` of it (`BoundTypes`), so that a check per column doesn't
        look up its table and bind its column at the source (https://github.com/ottogroup/koality/issues/892).
        """
        if self._table is None or not self.parses_like_duckdb:
            return None
        return self._column_types.type_of(column, self.table_ref(self._table))

    def filter_at_source(self, config: Mapping[str, Any], table: str | None = None) -> FilterAtSource:
        """Return how the source applies the filter `config` (see `SqlDialect.filter_at_source`).

        By the type of the database `table` is in (`for_table`), e.g. SQL Server's collation
        (https://github.com/ottogroup/koality/issues/715), or of the tables a DuckDB view reads, into whose scans DuckDB
        pushes a filter on the view (`_catalog_types_of`, https://github.com/ottogroup/koality/issues/713).

        Also "none" for a value the catalog's extension writes wrongly into the filter it pushes into its scan of the
        table, which koality's staged queries take: a text value with a backslash for MySQL and MariaDB, which read it
        as an escape, so another value, an invalid statement or one the value changes
        (https://github.com/ottogroup/koality/issues/701), and for Postgres, which may too (`_BACKSLASH_ESCAPES`);
        negative infinity for Postgres, sent as `'inf'` (https://github.com/ottogroup/koality/issues/704,
        https://github.com/duckdb/duckdb-postgres/issues/687, fixed upstream by
        https://github.com/duckdb/duckdb-postgres/pull/692); a boolean value for MySQL and MariaDB, compared there as
        a number (https://github.com/ottogroup/koality/issues/918).

        And by the type of a column the filter references (`_column_kinds_of`): "none" on a `FLOAT` column of MySQL,
        MariaDB or Postgres (`real`), compared there in double precision (https://github.com/ottogroup/koality/issues/702),
        and on a Postgres ENUM, whose `=`, `!=` or one-value `IN` the extension can't push and fails on
        (https://github.com/ottogroup/koality/issues/705, https://github.com/duckdb/duckdb-postgres/issues/628). On a
        Postgres `citext` or `character(n)` column, compared there case-insensitively or without trailing blanks, as SQL
        Server's collation (`compares_text_exactly`): `=`, `IN` and (but on `character(n)`) `LIKE` "wider", the others
        "none" (https://github.com/ottogroup/koality/issues/706). "none" on a column the extension reads as another type
        than the source compares, e.g. Postgres's json or inet, MySQL's JSON, TIME or TINYINT(1), SQL Server's text
        (https://github.com/ottogroup/koality/issues/885, https://github.com/ottogroup/koality/issues/898,
        https://github.com/ottogroup/koality/issues/902), Postgres's numeric without precision or MySQL's DECIMAL of
        more than 38 digits, exact there, read as DOUBLE (https://github.com/ottogroup/koality/issues/920), and with a
        value that isn't text on a MySQL text column of a binary collation, which a query sent whole compares as MySQL
        does (https://github.com/ottogroup/koality/issues/917), or with a text value on a MySQL number column that MySQL
        converts otherwise (`_converted_alike`, https://github.com/ottogroup/koality/issues/905).

        A column that's a comparison of its own (`ci != 'ok'`, `value: true`) is "none" for MySQL, MariaDB and
        Postgres: DuckDB pushes the comparison, whose literals and columns these checks don't see as the filter's
        value and operator (https://github.com/ottogroup/koality/issues/871).
        """
        at_source = SqlDialect.filter_at_source(self.for_table(table), config, table)
        values = filter_values(config)
        # IS NULL and IS NOT NULL are exact; an identifier filter only naming the results writes no condition
        names_only = config.get("type") == "identifier" and not identifier_selects(config)
        if at_source == "none" or config.get("type") == "date" or names_only or all(v is None for v in values):
            return at_source
        types = self._catalog_types_of(table)
        column = config.get("column")
        compared = (
            types & (_BACKSLASH_ESCAPES | _FLOAT_IN_DOUBLE) and isinstance(column, str) and has_comparison(column)
        )
        escaped = types & _BACKSLASH_ESCAPES and any(isinstance(value, str) and "\\" in value for value in values)
        if compared or escaped:
            return "none"
        # MySQL converts a text compared with a number by its own rules (see `_converted_alike`)
        text_number = (
            "mysql" in types
            and isinstance(column, str)
            and not all(_converted_alike(value) for value in values)
            and is_number_type(self.for_table(table).type_of(column))
        )
        # MySQL compares a column with TRUE as a number (`'true' = TRUE` is false), DuckDB casts the column to a
        # BOOLEAN; its BOOLEANs are TINYINT(1)s and BIT(1)s, compared there as numbers too
        if (
            ("postgres" in types and any(_negative_infinity(value) for value in values))
            or ("mysql" in types and any(isinstance(value, bool) for value in values))
            or text_number
        ):
            return "none"
        if table is None or not types & _TYPED_SOURCES or not isinstance(column, str):
            return at_source
        kinds = self._column_kinds_of(table, types)
        # Not sent if the types aren't known
        referenced = {"unknown"} if kinds is None else set().union(*(kinds.get(n, set()) for n in column_names(column)))
        if referenced and referenced <= {"citext", "bpchar"}:
            # Postgres matches a pattern on character(n) with its trailing blanks, which DuckDB doesn't read
            wider = ("=", "IN") if "bpchar" in referenced else ("=", "IN", "LIKE")
            return "wider" if config.get("operator", "=") in wider else "none"
        # Compared with text exactly there, as in DuckDB
        texts = referenced == {_MYSQL_BINARY_TEXT} and all(isinstance(v, str) or v is None for v in values)
        return "none" if referenced and not texts else at_source

    def retype_copy(self, table: str, copy: str) -> None:
        """Give `copy`, the rows of `table` staged in DuckDB, the types of `table`'s scan (see `Backend.retype_copy`).

        MySQL's and MariaDB's extension sends the staging query whole and takes the result's types from MySQL's, where
        a text column of a binary collation (e.g. `utf8mb4_bin`, MariaDB's JSON) is a BLOB of the text's UTF-8 bytes,
        which a scan reads as VARCHAR: decoded (https://github.com/ottogroup/koality/issues/917).
        """
        if "mysql" not in self._catalog_types_of(table):
            return
        scanned = {
            str(name).lower(): type_
            for name, type_, *_ in self.duckdb_client.execute(f"DESCRIBE {self.table_ref(table)}").fetchall()
        }
        for name, type_, *_ in self.duckdb_client.execute(f"DESCRIBE {copy}").fetchall():
            if type_ == "BLOB" and scanned.get(str(name).lower()) == "VARCHAR":
                column = quote_identifier(name)
                self.duckdb_client.execute(
                    f"ALTER TABLE {copy} ALTER {column} SET DATA TYPE VARCHAR USING decode({column})",
                )

    def compares_otherwise(self, table: str, columns: Iterable[str]) -> bool:
        """Return whether the source compares one of `columns` of `table` as another type than DuckDB reads it.

        A column of a type the source's catalog tells (`_column_kinds_of`), e.g. Postgres's inet or citext, which
        Postgres compares in a query DuckDB sends it whole (https://github.com/ottogroup/koality/issues/885); `*` stands
        for all. Not a FLOAT's or ENUM's, compared otherwise only with a filter's value; nor if the table's types
        can't be read, which its checks report.
        """
        types = self._catalog_types_of(table)
        names = {name for column in columns for name in ({"*"} if column == "*" else column_names(column))}
        if not types & _TYPED_SOURCES or not names or (kinds := self._column_kinds_of(table, types)) is None:
            return False
        read = kinds.values() if "*" in names else [kinds.get(name, set()) for name in names]
        return any(kind - {"float", "enum"} for kind in read)

    def _column_kinds_of(self, table: str, catalog_types: frozenset[str]) -> dict[str, set[str]] | None:
        """Return the lower-cased columns of `table` whose filters its catalog's extension may push wrongly, by kinds.

        "float" for a `FLOAT` of MySQL or Postgres (by `column_types`), "enum" for an ENUM of Postgres, and for a column
        DuckDB reads as VARCHAR or DOUBLE (or a MySQL one as BOOLEAN) its own type in the source's catalog
        (`_source_column_kinds`) if that compares otherwise: "citext" or "bpchar" for a Postgres `citext` or
        `character(n)` column (also of a domain over one), e.g. "json" or "inet" for others; a set, for columns whose
        names differ only in case. If that lookup fails, or `table` is a DuckDB view over such a table (`catalog_types`,
        see `_catalog_types_of`), "unknown" for each such column. None if the table's types can't be read (e.g. `table`
        can't be read, which its fetch reports).
        """
        if table not in self._column_kinds:
            kinds: dict[str, set[str]] | None = {}
            try:
                types = self.column_types(table)
                for column, type_ in types.items():
                    if type_ == "FLOAT" and catalog_types & _FLOAT_IN_DOUBLE:
                        kinds.setdefault(column.lower(), set()).add("float")
                    elif "postgres" in catalog_types and type_.startswith("ENUM("):
                        kinds.setdefault(column.lower(), set()).add("enum")
                for catalog_type in sorted(catalog_types & _TYPED_SOURCES):
                    columns = [c for c, t in types.items() if t in _LOOKED_UP_TYPES[catalog_type]]
                    if not columns:
                        continue
                    own_kinds = (
                        self._source_column_kinds(table, catalog_type, columns)
                        if catalog_types == {catalog_type}
                        # Of a view, whose columns' own types aren't looked up
                        else [(column.lower(), "unknown") for column in columns]
                    )
                    for column, kind in own_kinds:
                        kinds.setdefault(column, set()).add(kind)
            except duckdb.InterruptException:
                raise
            except (duckdb.Error, DatabaseError, ValueError) as e:
                log.debug("Could not look up the column types of %s: %s", table, self.masked(e))
                kinds = None
            self._column_kinds[table] = kinds
        return self._column_kinds[table]

    def _source_column_kinds(self, table: str, catalog_type: str, columns: list[str]) -> list[tuple[str, str]]:
        """Return those of `columns` (lower-cased) whose type in the source's catalog compares otherwise, and the type.

        Each with "unknown" if the catalog can't be read, whose filters are then applied in DuckDB only.
        """
        lookup = {
            "postgres": self._postgres_text_types,
            "mysql": self._mysql_own_types,
            "mssql": self._mssql_own_types,
        }[catalog_type]
        try:
            found = lookup(table)
        except duckdb.InterruptException:
            raise
        except duckdb.Error as e:
            log.warning(
                "Could not look up the column types of %s in its database; filters on its columns of type %s are "
                "applied in DuckDB only: %s",
                table,
                " or ".join(_LOOKED_UP_TYPES[catalog_type]),
                self.masked(e),
            )
            return [(column.lower(), "unknown") for column in columns]
        names = {column.lower() for column in columns}
        return [(column, kind) for column, kind in found if column in names]

    def _source_table_name(self, table: str) -> tuple[str, list[str]] | None:
        """Return the catalog `table` is in and its name's parts there (schema and table, or table), None if none."""
        catalog = self._attached_database(table)[0]
        _, parts = split_catalog(self.database_accessor, table)
        # Without an accessor, `catalog.table`
        if catalog and len(parts) == _CATALOG_TABLE_PARTS and parts[0].lower() == catalog.lower():
            parts = parts[1:]
        return None if catalog is None else (catalog, parts)

    def _postgres_text_types(self, table: str) -> list[tuple[str, str]]:
        """Return the lower-cased columns of the Postgres `table` whose type isn't plain text or float8, with its name.

        Its base type's (`pg_type.typname`), also of a column of a domain over one: e.g. `citext` or `bpchar`
        (`_POSTGRES_LOOSE_TEXT`), `json`, `inet` or `numeric`; not `text`, `varchar`, `name` or `char`
        (`_POSTGRES_PLAIN_TEXT`), nor `float8` (`_POSTGRES_DOUBLE`).

        Of every schema's table of that name if `table` names no schema, which then are more columns, never fewer.
        """
        if (name := self._source_table_name(table)) is None:
            return []
        catalog, parts = name

        def text(name: str) -> str:
            # An escape string, read alike whatever standard_conforming_strings is
            return "E'" + name.replace("\\", "\\\\").replace("'", "''") + "'"

        schema = f" AND lower(n.nspname) = lower({text(parts[-2])})" if len(parts) > 1 else ""
        # A domain's base type, also of a domain over a domain
        query = (
            "WITH RECURSIVE types(attname, oid) AS (SELECT a.attname, a.atttypid FROM pg_catalog.pg_attribute a "  # noqa: S608
            "JOIN pg_catalog.pg_class c ON c.oid = a.attrelid "
            "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
            f"WHERE lower(c.relname) = lower({text(parts[-1])}){schema} AND a.attnum > 0 AND NOT a.attisdropped "
            "UNION ALL SELECT types.attname, t.typbasetype FROM types "
            "JOIN pg_catalog.pg_type t ON t.oid = types.oid WHERE t.typtype = 'd') "
            "SELECT DISTINCT types.attname, t.typname::text FROM types JOIN pg_catalog.pg_type t ON t.oid = types.oid "
            "WHERE t.typtype <> 'd' "
            f"AND t.typname NOT IN ({', '.join(text(name) for name in (*_POSTGRES_PLAIN_TEXT, _POSTGRES_DOUBLE))})"
        )
        rows = self.duckdb_client.execute(
            f"SELECT * FROM postgres_query({sql_literal(catalog)}, {sql_literal(query)})",  # noqa: S608
        ).fetchall()
        return [(str(name).lower(), str(type_name)) for name, type_name in rows]

    def _mysql_own_types(self, table: str) -> list[tuple[str, str]]:
        """Return the lower-cased JSON, TIME, TINYINT(1), BIT, DECIMAL and binary text columns of the MySQL `table`.

        Each with its type. Of the attached database's table if `table` names no schema (MySQL's database).
        """
        if (name := self._source_table_name(table)) is None:
            return []
        catalog, parts = name

        def text(name: str) -> str:
            # MySQL reads a backslash as an escape
            return "'" + name.replace("\\", "\\\\").replace("'", "''") + "'"

        schema = f"lower({text(parts[-2])})" if len(parts) > 1 else "lower(DATABASE())"
        query = (
            "SELECT column_name, CASE WHEN lower(data_type) = 'tinyint' THEN lower(column_type) "  # noqa: S608
            f"WHEN right(lower(collation_name), 4) = '_bin' THEN '{_MYSQL_BINARY_TEXT}' "
            "ELSE lower(data_type) END FROM information_schema.columns "
            f"WHERE lower(table_schema) = {schema} AND lower(table_name) = lower({text(parts[-1])})"
        )
        rows = self.duckdb_client.execute(
            f"SELECT * FROM mysql_query({sql_literal(catalog)}, {sql_literal(query)})",  # noqa: S608
        ).fetchall()
        return [(str(name).lower(), str(type_)) for name, type_ in rows if str(type_) in _MYSQL_OWN_TYPES]

    def _mssql_own_types(self, table: str) -> list[tuple[str, str]]:
        """Return the lower-cased text, ntext, xml and sql_variant columns of the SQL Server `table`, by type.

        Of every schema's table of that name if `table` names no schema, which then are more columns, never fewer.
        """
        if (name := self._source_table_name(table)) is None:
            return []
        catalog, parts = name

        def text(name: str) -> str:
            return "N'" + name.replace("'", "''") + "'"

        schema = f" AND lower(TABLE_SCHEMA) = lower({text(parts[-2])})" if len(parts) > 1 else ""
        query = (
            "SELECT COLUMN_NAME, lower(DATA_TYPE) FROM INFORMATION_SCHEMA.COLUMNS "  # noqa: S608
            f"WHERE lower(TABLE_NAME) = lower({text(parts[-1])}){schema}"
        )
        rows = self.duckdb_client.execute(
            f"SELECT * FROM mssql_scan({sql_literal(catalog)}, {sql_literal(query)})",  # noqa: S608
        ).fetchall()
        return [(str(name).lower(), str(type_)) for name, type_ in rows if str(type_) in _MSSQL_OWN_TYPES]

    def _catalog_types_of(self, table: str | None) -> frozenset[str]:
        """Return the lower-cased types of the attached databases a query of `table` reads (the accessor's without one).

        The type of the database `table` is in; of a DuckDB view, also those of the tables it reads, also through other
        views (`_view_types`): DuckDB pushes a filter on the view into their scans
        (https://github.com/ottogroup/koality/issues/713).
        """
        if table not in self._catalog_types:
            type_ = self.database_provider.type if self.database_provider is not None else None
            types: set[str] = set()
            if table is not None:
                try:
                    found = self._database_of(table)[1]
                    type_ = found or type_
                    if found == "duckdb" and (name := self._attached_database(table)[0]) is not None:
                        _, parts = split_catalog(self.database_accessor, table)
                        # Without an accessor, `catalog.table`
                        if len(parts) == _CATALOG_TABLE_PARTS and parts[0].lower() == name.lower():
                            parts = parts[1:]
                        types = self._view_types(name, parts[-2] if len(parts) > 1 else None, parts[-1], set())
                except duckdb.InterruptException:
                    raise
                except (duckdb.Error, ValueError):
                    # E.g. a malformed name, the check's own query's error
                    pass
            self._catalog_types[table] = frozenset({str(type_ or "").lower(), *types})
        return self._catalog_types[table]

    def _view_types(self, catalog: str, schema: str | None, name: str, seen: set[tuple[str, ...]]) -> set[str]:
        """Return the lower-cased types of the databases the tables of the DuckDB view `name` read are in, if it's one.

        Of the view in `catalog` (and `schema`, if given; a TEMP view too without), and of the views and table macros
        it reads, which `seen` collects (`_types_read_by`).
        """
        key = ("view", catalog.lower(), (schema or "").lower(), name.lower())
        if key in seen:
            return set()
        seen.add(key)
        catalogs = [catalog] if schema is not None else [catalog, "temp"]
        views = self.duckdb_client.execute(
            "SELECT database_name, schema_name, sql FROM duckdb_views() WHERE NOT internal"  # noqa: S608 - parameters
            f" AND lower(database_name) IN ({', '.join('lower(?)' for _ in catalogs)}) AND lower(view_name) = lower(?)"
            + (" AND lower(schema_name) = lower(?)" if schema is not None else ""),
            [*catalogs, name, *([schema] if schema is not None else [])],
        ).fetchall()
        types: set[str] = set()
        for view_catalog, view_schema, sql in views:
            types |= self._types_read_by(_view_tables(str(sql)), str(view_catalog), str(view_schema), seen)
        return types

    def _types_read_by(
        self,
        tables: list[tuple[str, str, str, str | None]] | None,
        catalog: str,
        schema: str,
        seen: set[tuple[str, ...]],
    ) -> set[str]:
        """Return the lower-cased types of the databases `tables` (of a view or a macro in `catalog.schema`) are in.

        A table named without a catalog counts as in each database it may be in; one in a DuckDB database may be a
        view (`_view_types`). A table function by its extension's prefix (e.g. `postgres_scan`), or as the table macro
        of that name; tables DuckDB can't parse (None) as every attached database's.
        """
        databases = self._attached_types()
        if tables is None:
            return set(databases.values())
        current = str(self.duckdb_client.execute("SELECT current_database()").fetchall()[0][0])
        types: set[str] = set()
        for table_catalog, table_schema, table_name, function in tables:
            if function is not None:
                types.update(type_ for prefix, type_ in _SCAN_FUNCTIONS.items() if function.startswith(prefix))
                types |= self._macro_types(function, seen)
                continue
            candidates = _table_candidates(table_catalog, table_schema, (catalog, schema, current))
            for candidate, candidate_schema in candidates:
                type_ = databases.get(candidate.lower())
                if type_ is not None:
                    types.add(type_)
                if type_ == "duckdb":
                    types |= self._view_types(candidate, candidate_schema, table_name, seen)
        return types

    def _macro_types(self, name: str, seen: set[tuple[str, ...]]) -> set[str]:
        """Return the lower-cased types of the databases the table macro `name` reads tables of, if it's one."""
        key = ("macro", name.lower())
        if key in seen:
            return set()
        seen.add(key)
        macros = self.duckdb_client.execute(
            "SELECT database_name, schema_name, macro_definition FROM duckdb_functions() "
            "WHERE function_type = 'table_macro' AND NOT internal AND lower(function_name) = lower(?)",
            [name],
        ).fetchall()
        types: set[str] = set()
        for macro_catalog, macro_schema, definition in macros:
            types |= self._types_read_by(_query_tables(str(definition)), str(macro_catalog), str(macro_schema), seen)
        return types

    def _attached_types(self) -> dict[str, str]:
        """Return the lower-cased type of each attached database, by its lower-cased name."""
        return {
            str(database).lower(): str(type_).lower()
            for database, type_ in self.duckdb_client.execute(
                "SELECT database_name, type FROM duckdb_databases()",
            ).fetchall()
        }

    def table_ref(self, table: str) -> str:
        """Return `table` qualified with the accessor catalog, or a TEMP table of that name if only that exists.

        Looked up once a run (`forget_types`), not by each query on it (https://github.com/ottogroup/koality/issues/896).
        """
        if table not in self._table_refs:
            self._table_refs[table] = self._looked_up_ref(table)
        return self._table_refs[table]

    def _looked_up_ref(self, table: str) -> str:
        """Return `table`'s reference, as `table_ref` does, looked up.

        The types of its columns kept from that query (`_table_exists`), but of a MySQL table: its extension sends the
        query whole and reads a text column of a binary collation as a BLOB, which `DESCRIBE`, the checks' reading,
        has as VARCHAR (https://github.com/ottogroup/koality/issues/920).
        """
        table_ref = qualify_table_name(self.database_accessor, table)
        keep_types = "mysql" not in self._catalog_types_of(table)
        if not self._table_exists(table_ref, keep_types=keep_types):
            fallback = self._temp_table_ref(table)
            if fallback and self._table_exists(fallback, keep_types=True):
                log.warning("Table %s not found as %s, using TEMP table %s", table, table_ref, fallback)
                return fallback
        return table_ref

    def query(self, sql: str) -> duckdb.DuckDBPyRelation:
        """Run `sql` on the DuckDB connection."""
        return self.duckdb_client.query(sql)

    def default_schema(self) -> str | None:
        """Return the schema a table name without one is in: without a `database_accessor` DuckDB's current one (`USE`).

        Else the attached database type's (`main`, Postgres' `public`, SQL Server's `dbo`), None for another type's.
        """
        if not self.database_accessor:
            return str(self.duckdb_client.execute("SELECT current_schema()").fetchall()[0][0])
        rows = self.duckdb_client.execute(
            "SELECT type FROM duckdb_databases() WHERE lower(database_name) = lower(?)",
            [self.database_accessor],
        ).fetchall()
        return _DEFAULT_SCHEMAS.get(str(rows[0][0]).lower()) if rows else None

    def tables(self, patterns: Sequence[str] = ()) -> list[str]:
        """Return the base tables of the attached database in DuckDB's catalog (`duckdb_tables()`), `schema.table`.

        Without a `database_accessor` those of DuckDB's current database. A part that isn't a plain name is quoted,
        and a table whose schema has an attached database's name is named with its database (`shop.shop.orders`),
        which `shop.orders` would name the default schema's table of, or is ambiguous
        (https://github.com/ottogroup/koality/issues/632). Views aren't listed.
        """
        # A subclass that reads another way (e.g. through an API) overrides `query`: DuckDB's catalog may not list it
        if type(self).query is not DuckDBBackend.query:
            return super().tables(patterns)
        # A schema named as an attached database is ambiguous without its own database's name
        databases = {
            str(name).lower()
            for (name,) in self.duckdb_client.execute("SELECT database_name FROM duckdb_databases()").fetchall()
        }
        rows = self.duckdb_client.execute(
            "SELECT database_name, schema_name, table_name FROM duckdb_tables() "
            "WHERE lower(database_name) = lower(COALESCE(NULLIF(?, ''), current_database())) "
            "AND NOT internal AND NOT temporary ORDER BY schema_name, table_name",
            [self.database_accessor],
        ).fetchall()
        return [
            ".".join(
                part if _PLAIN_NAME.fullmatch(part) else quote_identifier(part)
                for part in ((database, schema, table) if schema.lower() in databases else (schema, table))
            )
            for database, schema, table in rows
        ]

    def plan(self, sql: str) -> str | None:
        """Return DuckDB's plan of `sql` (as `EXPLAIN` shows it), which binds the query without running it."""
        # A subclass that reads another way (e.g. through an API) overrides `query`: DuckDB's plan wouldn't describe it
        if type(self).query is not DuckDBBackend.query:
            return None
        # An EXPLAIN statement, since `query` would run a statement that isn't a SELECT
        return "\n".join(plan for _, plan in self.duckdb_client.sql(f"EXPLAIN {sql}").fetchall())

    def bind(self, sql: str) -> duckdb.DuckDBPyRelation | None:
        """Return `sql`'s result without rows, bound by DuckDB: a `LIMIT 0` of it, which DuckDB plans as empty.

        In a subquery, so that a statement after a semicolon in `sql` isn't run. See `Backend.bind`.
        """
        if type(self).query is not DuckDBBackend.query:
            return super().bind(sql)
        return self.duckdb_client.sql(f"SELECT * FROM ({sql}\n) LIMIT 0")  # noqa: S608

    def read_results(
        self,
        result_table: str,
        identifier_column: str,
        metric_names: list[str],
        dates: tuple[dt.date, dt.date],
        *,
        result_keys: Iterable[ResultKey] | None = None,
    ) -> list[dict]:
        """Read `result_table` (as `write_results` writes it) with bound parameters; see `Backend.read_results`."""
        target = qualify_table_name(self.database_accessor, result_table)
        # Cast, since a catalog without these types stores them as text, e.g. SQLite; a row whose text isn't one is
        # skipped (https://github.com/ottogroup/koality/issues/545). A no-op on a DATE or TIMESTAMP column
        casts = {"DATE": "DATE", "INSERT_TIMESTAMP": "TIMESTAMP"}
        try:
            with_time_zone = self._has_time_zone(target)
        except duckdb.Error:
            # E.g. a table that doesn't exist yet, which the query below tells
            with_time_zone = False
        selected = ", ".join(
            f"{quote_identifier(identifier_column)} AS IDENTIFIER"
            if name == "IDENTIFIER"
            # Its instant in UTC, as written, in any session time zone (https://github.com/ottogroup/koality/issues/684)
            else f"timezone('UTC', {quote_identifier(name)}) AS {quote_identifier(name)}"
            if name == "INSERT_TIMESTAMP" and with_time_zone
            else f"TRY_CAST({quote_identifier(name)} AS {casts[name]}) AS {quote_identifier(name)}"
            if name in casts
            else quote_identifier(name)
            for name in HISTORY_COLUMNS
        )
        key_values: list[str] = []

        def parameter(value: str) -> str:
            key_values.append(value)
            return "?"

        # DuckDB pushes the conditions into the scan of a MySQL or Postgres table, whose extension writes a backslash
        # in them unescaped (`_BACKSLASH_ESCAPES`): one with a value with a backslash isn't sent, `koality.adaptive`
        # selects the checks' rows by key anyway (https://github.com/ottogroup/koality/issues/737)
        escapes = bool(self._catalog_types_of(result_table) & _BACKSLASH_ESCAPES)

        def sendable(value: str) -> bool:
            return not escapes or "\\" not in value

        metrics = ""
        if all(sendable(name) for name in metric_names):
            metrics = f' AND "METRIC_NAME" IN ({", ".join(parameter(name) for name in metric_names)})'
        keys = result_key_conditions(
            result_keys,
            {"TABLE": '"TABLE"', "COLUMN": '"COLUMN"', "IDENTIFIER": quote_identifier(identifier_column)},
            parameter,
            sendable=sendable,
        )
        sql = (
            f"SELECT {selected} FROM {target} "  # noqa: S608
            f'WHERE TRY_CAST("DATE" AS DATE) >= ? AND TRY_CAST("DATE" AS DATE) < ?{metrics}{keys} '
            """AND "RESULT" <> 'ERROR' AND "VALUE" IS NOT NULL"""
        )
        try:
            rows = self.duckdb_client.execute(sql, [*dates, *key_values]).fetchall()
        except duckdb.CatalogException as e:
            if not self._table_exists(target):
                # No run has written results yet
                return []
            msg = f"Could not read the history of adaptive thresholds from {target}"
            raise DatabaseError(msg) from e
        except duckdb.Error as e:
            msg = f"Could not read the history of adaptive thresholds from {target}"
            raise DatabaseError(msg) from e
        return [dict(zip(HISTORY_COLUMNS, row, strict=True)) for row in rows]

    def read_latest(
        self,
        table: str,
        identifier_column: str,
        metric_names: list[str],
        tables: list[str],
        columns: Sequence[str] = ("DATE", "RESULT"),
    ) -> list[dict]:
        """Read the latest row per key of `table` with bound parameters; see `Backend.read_latest`."""
        target = qualify_table_name(self.database_accessor, table)
        try:
            with_time_zone = self._has_time_zone(target)
        except duckdb.Error:
            with_time_zone = False
        # As read_results reads them: a catalog without these types (e.g. SQLite) stores them as text
        casts = {"DATE": "DATE", "INSERT_TIMESTAMP": "TIMESTAMP"}
        inserted = (
            "timezone('UTC', \"INSERT_TIMESTAMP\")" if with_time_zone else 'TRY_CAST("INSERT_TIMESTAMP" AS TIMESTAMP)'
        )
        selected = {
            quote_identifier(name): quote_identifier(identifier_column)
            if name == "IDENTIFIER"
            else inserted
            if name == "INSERT_TIMESTAMP"
            else f"TRY_CAST({quote_identifier(name)} AS {casts[name]})"
            if name in casts
            else quote_identifier(name)
            for name in (*LATEST_KEY_COLUMNS, *columns, "INSERT_TIMESTAMP")
        }
        parameters = list(metric_names)
        conditions = f'"METRIC_NAME" IN ({", ".join("?" for _ in metric_names)})'
        if len(set(tables)) <= MAX_FILTERED_TABLES:
            conditions += f' AND "TABLE" IN ({", ".join("?" for _ in set(tables))})'
            parameters += sorted(set(tables))
        partition = ['"METRIC_NAME"', '"TABLE"', '"COLUMN"', quote_identifier(identifier_column)]
        sql = latest_rows_sql(selected, target, conditions, inserted, partition)
        names = [*LATEST_KEY_COLUMNS, *columns, "INSERT_TIMESTAMP"]
        try:
            rows = self.duckdb_client.execute(sql, parameters).fetchall() if metric_names and tables else []
        except duckdb.Error as e:
            if isinstance(e, duckdb.CatalogException) and not self._table_exists(target):
                # No run has written to it yet
                return []
            msg = f"Could not read the latest results from {target}"
            raise DatabaseError(msg) from e
        return [dict(zip(names, row, strict=True)) for row in rows]

    #: DuckDB's names of the generic column types (see `result_columns`)
    TYPE_NAMES: ClassVar[dict[str, str]] = {
        "date": "DATE",
        "text": "VARCHAR",
        "float": "DOUBLE",
        "timestamp": "TIMESTAMP",
    }

    #: Rows bound in one statement; more are bound batch by batch into a TEMP table, appended to the table from there
    #: in one INSERT (https://github.com/ottogroup/koality/issues/694)
    INSERT_BATCH_SIZE: ClassVar[int] = 10_000

    def write_results(self, result_table: str, rows: list[dict], identifier_column: str, now: dt.datetime) -> str:
        """Append `rows` to `result_table` in one INSERT, of a bound list per column or a TEMP table (see `_append`)."""
        return self._append(result_table, rows, result_columns(identifier_column, self.TYPE_NAMES), now, "results")

    def write_keys(self, keys_table: str, rows: Sequence[dict], identifier_column: str, now: dt.datetime) -> str:
        """Append failing rows' keys to `keys_table` in one INSERT, of a bound list per column or a TEMP table."""
        return self._append(keys_table, rows, keys_columns(identifier_column, self.TYPE_NAMES), now, "keys")

    def write_run(
        self,
        results: tuple[str, list[dict]] | None,
        keys: tuple[str, Sequence[dict]] | None,
        identifier_column: str,
        now: dt.datetime,
    ) -> tuple[str | None, str | None]:
        """Append a run's results and keys in one transaction, if both tables are in one database that takes part in it.

        So that a run whose keys can't be written leaves no results behind, which a run again would append a second
        time (https://github.com/ottogroup/koality/issues/679). The tables are created before, each committed on its
        own, so that a CREATE that another run's raced doesn't fail the transaction
        (https://github.com/ottogroup/koality/issues/678). Otherwise one after another (see `Backend.write_run`).
        """
        # A subclass that writes them its own way writes them so
        own_writes = any(
            getattr(type(self), name) is not getattr(DuckDBBackend, name)
            for name in ("write_results", "write_keys", "_append")
        )
        if results is None or keys is None or own_writes:
            return super().write_run(results, keys, identifier_column, now)
        (result_table, result_rows), (keys_table, key_rows) = results, keys
        try:
            name, _, type_, _ = self._attached_database(result_table)
            together = name is not None and type_ in _TRANSACTIONAL and self._attached_database(keys_table)[0] == name
        except duckdb.Error:
            # One after another, whose errors say which table failed
            together = False
        if not together:
            return super().write_run(results, keys, identifier_column, now)
        inserts = [
            self._insert(keys_table, key_rows, keys_columns(identifier_column, self.TYPE_NAMES), now, "keys"),
            self._insert(result_table, result_rows, result_columns(identifier_column, self.TYPE_NAMES), now, "results"),
        ]
        for insert in inserts:
            try:
                self._create_if_missing(insert)
            except duckdb.Error as e:
                msg = f"Could not persist {insert.what} to {insert.target}, {_NEITHER}"
                raise DatabaseError(msg) from e
        self._insert_together(inserts)
        return inserts[1].target, inserts[0].target

    def _insert_together(self, inserts: list["_Insert"]) -> None:
        """Run `inserts` in one transaction, again while a lock or a deadlock fails them (`_retrying_locks`).

        Not COMMIT again, whose failure may have left the database's side of it, nor in the caller's transaction, which
        only the caller can roll back.
        """
        # What's being done: "begin", an insert, or "commit"
        current: list[_Insert | str] = ["begin"]

        def insert_all() -> None:
            current[0] = "begin"
            self.duckdb_client.execute("BEGIN TRANSACTION")
            try:
                for current[0] in inserts:
                    self._execute(current[0])
            except BaseException:
                with contextlib.suppress(duckdb.Error):
                    self.duckdb_client.execute("ROLLBACK")
                raise

        try:
            if self._in_transaction():
                self._insert_in_callers_transaction(inserts)
                return
            _retrying_locks(insert_all)
            current[0] = "commit"
            try:
                self.duckdb_client.execute("COMMIT")
            except BaseException:
                # Not after a COMMIT that failed and ended the transaction
                with contextlib.suppress(duckdb.Error):
                    self.duckdb_client.execute("ROLLBACK")
                raise
        except duckdb.Error as e:
            raise DatabaseError(_together_failure(current[0], inserts)) from e
        for insert in inserts:
            self._warn_in_memory(insert)

    def _insert_in_callers_transaction(self, inserts: list["_Insert"]) -> None:
        """Run `inserts` in the caller's transaction, which holds them; once, as only the caller can roll it back."""
        for insert in inserts:
            try:
                self._execute(insert)
            except duckdb.Error as e:
                msg = f"Could not persist {insert.what} to {insert.target}"
                raise DatabaseError(msg) from e
            self._warn_in_memory(insert)

    def _in_transaction(self) -> bool:
        """Return whether the connection is in a transaction, the caller's: else each statement is one of its own.

        Not found out by a BEGIN that fails, which would abort the caller's transaction.
        """
        query = "SELECT current_transaction_id()"
        return self.duckdb_client.execute(query).fetchall() == self.duckdb_client.execute(query).fetchall()

    def _append(self, table: str, rows: Sequence[dict], columns: dict[str, str], now: dt.datetime, what: str) -> str:
        """Append `rows` (their values of `columns`, `now` as INSERT_TIMESTAMP) to `table`, creating it if needed."""
        insert = self._insert(table, rows, columns, now, what)
        try:
            self._create_if_missing(insert)
            # One INSERT, so a failing row persists nothing and attached databases get a single statement; not tried
            # again in the caller's transaction, which its failure aborted
            if self._in_transaction():
                self._execute(insert)
            else:
                _retrying_locks(lambda: self._execute(insert))
        except duckdb.Error as e:
            msg = f"Could not persist {what} to {insert.target}"
            raise DatabaseError(msg) from e
        self._warn_in_memory(insert)
        return insert.target

    def _insert(
        self,
        table: str,
        rows: Sequence[dict],
        columns: dict[str, str],
        now: dt.datetime,
        what: str,
    ) -> "_Insert":
        """Return the INSERT of `rows` (their values of `columns`, `now` as INSERT_TIMESTAMP) into `table`."""
        target = self._target(table, what)
        column_definitions = ", ".join(f"{quote_identifier(name)} {type_}" for name, type_ in columns.items())
        try:
            catalog, path, type_, _ = self._attached_database(table)
            database = (path, type_)
            # A table made otherwise may have a TIMESTAMP WITH TIME ZONE, which DuckDB would read a naive value into in
            # the session's time zone (https://github.com/ottogroup/koality/issues/684)
            with_time_zone = False
            if self._table_exists(target):
                # A table without it fails at the INSERT, which says why
                with contextlib.suppress(duckdb.BinderException):
                    with_time_zone = self._has_time_zone(target)
        except duckdb.Error as e:
            msg = f"Could not persist {what} to {target}"
            raise DatabaseError(msg) from e
        # MySQL's extension sends any CREATE TABLE IF NOT EXISTS as a DROP TABLE IF EXISTS, then the CREATE, so an
        # existing table, e.g. one another run just created, loses its rows
        # (https://github.com/duckdb/duckdb-mysql/issues/393, https://github.com/ottogroup/koality/issues/678; fixed
        # upstream by https://github.com/duckdb/duckdb-mysql/pull/395)
        if_not_exists = "" if database[1] in _DROPS_ON_CREATE else "IF NOT EXISTS "
        return _Insert(
            what,
            target,
            f"CREATE TABLE {if_not_exists}{target} ({column_definitions})",
            rows,
            columns,
            # Naive UTC, or into a TIMESTAMP WITH TIME ZONE its instant. Bound naive and converted in SQL: an aware
            # value would need Python's zoneinfo, which Windows has no database of
            (now.astimezone(dt.UTC) if now.tzinfo else now).replace(tzinfo=None),
            "timezone('UTC', ?::TIMESTAMP)" if with_time_zone else "?::TIMESTAMP",
            database,
            catalog,
        )

    def _target(self, table: str, what: str) -> str:  # noqa: ARG002
        """Return the reference `table`, which `what` ("results" or "keys") is written to, is written at."""
        return qualify_table_name(self.database_accessor, table)

    def _create_if_missing(self, insert: "_Insert") -> None:
        """Create the table of `insert`, unless it exists, or another run created it meanwhile.

        Only if it doesn't exist: Postgres checks CREATE on the schema even for CREATE TABLE IF NOT EXISTS, which a user
        who may only INSERT into the table lacks (https://github.com/ottogroup/koality/issues/187). Postgres also fails
        a CREATE TABLE IF NOT EXISTS while another session creates the same table (a unique violation in its catalog),
        e.g. the first runs of configurations sharing `result_table` (https://github.com/ottogroup/koality/issues/678).
        """
        if self._table_exists(insert.target):
            return
        if self._in_transaction():
            # The caller's, which a failure aborts
            self.duckdb_client.execute(insert.create)
            return
        try:
            _retrying_locks(lambda: self.duckdb_client.execute(insert.create))
        except duckdb.Error as create_error:
            if insert.database[1] in _CACHED_CATALOGS:
                # Its extension's catalog of the database, read once, doesn't know a table another run created since
                # (https://github.com/ottogroup/koality/issues/900); if it can't be refreshed, the CREATE's error stands
                try:
                    self.duckdb_client.execute("SELECT mssql_refresh_cache(?)", [insert.catalog]).fetchall()
                except duckdb.InterruptException:
                    raise
                except duckdb.Error:
                    raise create_error from None
            if not self._table_exists(insert.target):
                raise
            log.info("%s was created by another session meanwhile", insert.target)

    def _execute(self, insert: "_Insert") -> None:
        """Run the INSERT of `insert`: of a bound list per column, or of a TEMP table its rows are bound into.

        In one statement, so a failing row persists nothing and attached databases get a single statement.
        """
        target, columns = insert.target, insert.columns
        column_list = ", ".join(quote_identifier(name) for name in columns)
        # A database without infinity (e.g. MySQL's DOUBLE, SQL Server's FLOAT) stores an open threshold as NULL
        # (https://github.com/ottogroup/koality/issues/447, https://github.com/ottogroup/koality/issues/450)
        finite_only = insert.database[1] in _WITHOUT_INFINITY
        row_columns = {name: type_ for name, type_ in columns.items() if name != "INSERT_TIMESTAMP"}

        def bound(batch: Iterable[dict]) -> list:
            # Read once: a row of `_KeysRows` is made when read
            batch = list(batch)
            return [[_finite(row.get(name)) if finite_only else row.get(name) for row in batch] for name in row_columns]

        # A list parameter per column, unnested into the rows: a statement of one parameter per value takes DuckDB
        # about 20 KB of memory per row to prepare, gigabytes for a keys_table's many rows
        # (https://github.com/ottogroup/koality/issues/553)
        unnested = ", ".join(f"UNNEST(?::{type_}[]) AS {quote_identifier(name)}" for name, type_ in row_columns.items())
        selected = ", ".join(
            insert.timestamp if name == "INSERT_TIMESTAMP" else quote_identifier(name) for name in columns
        )
        if len(insert.rows) <= self.INSERT_BATCH_SIZE:
            self.duckdb_client.execute(
                f"INSERT INTO {target} ({column_list}) SELECT {selected} FROM (SELECT {unnested})",  # noqa: S608
                # In the order of the statement's parameters: the timestamp's comes first
                [insert.insert_timestamp, *bound(insert.rows)],
            ).fetchall()
            return
        # Bound all at once, a keys_table's rows took about 1.5 KB of memory each, besides the rows themselves; a TEMP
        # table holds them in DuckDB's format (https://github.com/ottogroup/koality/issues/694), also in the transaction
        # of a run's results and keys. Not a name of the caller's connection's TEMP tables
        name = f"koality_append_rows_{uuid.uuid4().hex}"
        staging = f'"temp".main.{name}'
        staged_columns = ", ".join(f"{quote_identifier(column)} {type_}" for column, type_ in row_columns.items())
        self.duckdb_client.execute(f"CREATE TEMP TABLE {name} ({staged_columns})")
        try:
            for batch in itertools.batched(insert.rows, self.INSERT_BATCH_SIZE):
                self.duckdb_client.execute(f"INSERT INTO {staging} SELECT {unnested}", bound(batch)).fetchall()
            self.duckdb_client.execute(
                f"INSERT INTO {target} ({column_list}) SELECT {selected} FROM {staging}",  # noqa: S608
                [insert.insert_timestamp],
            ).fetchall()
        finally:
            # E.g. in a transaction that the failed INSERT aborted, which drops it anyway
            with contextlib.suppress(duckdb.Error):
                self.duckdb_client.execute(f"DROP TABLE IF EXISTS {staging}")

    def _warn_in_memory(self, insert: "_Insert") -> None:
        """Warn that `insert`'s rows are lost when koality exits, if they're in an in-memory database koality opened."""
        # A path-less DuckDB database is in memory
        if self.owns_connection and insert.database == (None, "duckdb"):
            log.warning(
                "The %s were persisted to %s in an in-memory database and are lost when koality exits. "
                "Attach a database file in database_setup and point the table at it.",
                insert.what,
                insert.target,
            )

    def _has_time_zone(self, target: str) -> bool:
        """Return whether the INSERT_TIMESTAMP column of the table `target` has a time zone (`ZONED_TYPES`)."""
        relation = self.duckdb_client.query(f"SELECT {quote_identifier('INSERT_TIMESTAMP')} FROM {target} LIMIT 0")  # noqa: S608
        return str(relation.types[0]) in ZONED_TYPES

    def write_problem(self, table: str) -> str | None:
        """Return why `table` can't be written: its database is attached read-only, or its schema doesn't exist.

        Found before the checks run (https://github.com/ottogroup/koality/issues/552), not when the results are written.
        """
        name, _, _, readonly = self._attached_database(table)
        if readonly:
            return (
                f"its database '{name}' is attached read-only; point the table at another database attached in "
                "database_setup, with result_accessor or as catalog.schema.table (e.g. results.main.dqm_results)"
            )
        try:
            self.duckdb_client.query(f"SELECT * FROM {qualify_table_name(self.database_accessor, table)} LIMIT 0")  # noqa: S608
        except duckdb.CatalogException as e:
            # E.g. 'Table with name "nope.x" does not exist because schema "nope" does not exist.', also for a catalog
            # that isn't attached; a missing table is created
            message = str(e).removeprefix("Catalog Error: ").splitlines()[0]
            if "does not exist because schema" in message:
                return message
        except duckdb.InterruptException:
            # Stops the run, as any interrupted query (https://github.com/ottogroup/koality/issues/393)
            raise
        except duckdb.Error:
            # Not this check's to report: e.g. a view that doesn't bind
            pass
        return None

    def _database_of(self, table: str) -> tuple[str | None, str | None]:
        """Return the path and type of the database `table` (resolved like a check's table) is in, if it's attached."""
        _, path, type_, _ = self._attached_database(table)
        return path, type_

    def write_target_columns(self, table: str) -> list[str]:
        """Return the columns of `table` where `write_results` writes it, not of a TEMP table `table_ref` reads."""
        target = qualify_table_name(self.database_accessor, table)
        return self.duckdb_client.query(f"SELECT * FROM {target} LIMIT 0").columns  # noqa: S608

    def _attached_database(self, table: str) -> tuple[str | None, str | None, str | None, bool | None]:
        """Return the name, path, type and read-only flag of the attached database `table` is in, None if none."""
        databases = {
            name.lower(): (name, path, type_, readonly)
            for name, path, type_, readonly in self.duckdb_client.execute(
                "SELECT database_name, path, type, readonly FROM duckdb_databases()",
            ).fetchall()
        }
        catalog, rest = split_catalog(self.database_accessor, table)
        catalog = catalog or self.database_accessor
        # Without an accessor, DuckDB binds `name.table` to an attached catalog `name` as well
        if not catalog and len(rest) == _CATALOG_TABLE_PARTS and rest[0].lower() in databases:
            catalog = rest[0]
        if not catalog:
            catalog = self.duckdb_client.query("SELECT current_database()").fetchall()[0][0]
        return databases.get(catalog.lower(), (None, None, None, None))

    def _temp_table_ref(self, table: str) -> str | None:
        """Return the TEMP table reference for an unqualified `table`, if TEMP tables may be read for it.

        TEMP tables live in DuckDB's `temp` catalog. They are only considered when the accessor is the
        session's current database and the name has no schema, so no other catalog's table can be read.
        """
        accessor = self.database_accessor
        # A single remaining part means no schema; split_catalog only returns the accessor as its catalog then
        _, rest = split_catalog(accessor, table)
        if len(rest) != 1:
            return None
        current = self.duckdb_client.query("SELECT current_database()").fetchall()[0][0]
        if current.lower() != accessor.lower():
            return None
        return f'"temp".main.{quote_identifier(rest[0])}'

    def _table_exists(self, table_ref: str, *, keep_types: bool = False) -> bool:
        """Return whether `table_ref` binds; only the name is bound, so column or filter errors don't matter.

        With `keep_types`, `type_of` keeps the types of its columns, which the query found: not another look-up
        (https://github.com/ottogroup/koality/issues/892).
        """
        try:
            relation = self.duckdb_client.query(f"SELECT * FROM {table_ref} LIMIT 0")  # noqa: S608
        except duckdb.CatalogException:
            return False
        if keep_types:
            self._column_types.keep(table_ref, relation)
        return True
