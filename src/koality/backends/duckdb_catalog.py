# Copyright (c) 2026 koality maintainers
"""The default backend: any database DuckDB attaches as a catalog (DuckDB files, Postgres, MySQL, SQLite, ...)."""

import datetime as dt
import logging
import math
import re
from collections.abc import Mapping
from typing import Any, ClassVar

import duckdb

from koality.backends.base import HISTORY_COLUMNS, Backend, keys_columns, result_columns
from koality.exceptions import DatabaseError
from koality.models import DatabaseProvider
from koality.utils import (
    FilterAtSource,
    SqlDialect,
    filter_values,
    identifier_selects,
    qualify_table_name,
    quote_identifier,
    split_catalog,
    sql_literal,
)

log = logging.getLogger(__name__)

_CATALOG_TABLE_PARTS = 2
# Types of attached databases whose floating-point columns can't store infinity or NaN
_WITHOUT_INFINITY = frozenset({"mysql", "mssql"})
# Types of attached databases that compare text by a collation, by default case-insensitively: their extension sends
# a comparison with a literal as it is (mssql) or with a binary collation (mysql, also MariaDB), and COUNT(DISTINCT) as
# it is (https://github.com/ottogroup/koality/issues/476)
_COLLATED_LITERALS = frozenset({"mssql"})
_COLLATED_DISTINCT = frozenset({"mssql", "mysql"})
# Types of attached databases where a set with numbers isn't computed at the source by DuckDB's `typeof`
# (https://github.com/ottogroup/koality/issues/585): ClickHouse's extension crashes on an aggregate over `IN`
# (https://github.com/ottogroup/koality/issues/580), Oracle's sends the aggregate to Oracle, whose comparisons differ
_NO_TYPEOF_AGGREGATES = frozenset({"clickhouse", "oracle"})
# Types of attached databases whose extension writes a text value into the filter it pushes into its scan without
# escaping a backslash, which the source may read as an escape: MySQL and MariaDB always, Postgres with
# standard_conforming_strings off (https://github.com/ottogroup/koality/issues/701,
# https://github.com/ottogroup/koality/issues/716)
_BACKSLASH_ESCAPES = frozenset({"mysql", "postgres"})
# Types of attached databases whose extension compares a FLOAT column with a filter's value it pushes into its scan in
# double precision, where e.g. the stored 0.1 isn't 0.1 (https://github.com/ottogroup/koality/issues/702)
_FLOAT_IN_DOUBLE = frozenset({"mysql", "postgres"})
# Postgres's text types (by `pg_type.typname`) that compare otherwise than DuckDB, which reads them as VARCHAR: citext
# case-insensitively, character(n) (bpchar) without trailing blanks (https://github.com/ottogroup/koality/issues/706)
_POSTGRES_LOOSE_TEXT = ("citext", "bpchar")
# A quoted name or a word of a filter's column, which may be an expression: more names than DuckDB's parser finds
# (`executor._referenced_columns`, which a backend can't import), never fewer
_COLUMN_NAME = re.compile(r'"((?:[^"]|"")*)"|([^\W\d][\w$]*)')


def _column_names(column: str) -> set[str]:
    """Return the lower-cased names `column` (a name, a struct field's path or an expression) may reference.

    Every quoted name and word of it, so also e.g. a function's name: more than it references, never fewer.

    Examples:
        >>> sorted(_column_names('CAST("Status" AS VARCHAR)')), sorted(_column_names("Größe"))
        (['as', 'cast', 'status', 'varchar'], ['größe'])

    """
    return {(quoted.replace('""', '"') or word).lower() for quoted, word in _COLUMN_NAME.findall(column)}


def _negative_infinity(value: object) -> bool:
    """Return whether `value` is negative infinity, also as text DuckDB reads as one (e.g. '-inf', '-Infinity')."""
    if isinstance(value, str):
        try:
            value = float(value)
        except ValueError:
            return False
    return isinstance(value, float) and value == -math.inf


def _finite(value: object) -> object:
    """Return `value`, or None for an infinite or NaN number."""
    return None if isinstance(value, float) and not math.isfinite(value) else value


class DuckDBBackend(Backend):
    """Reads and writes through DuckDB's catalog of the attached database, or the session's own tables.

    Used for every attached database without a dedicated backend. `table` and `result_table` resolve
    inside the `database_accessor` catalog (see `koality.utils.qualify_table_name`).
    """

    type: ClassVar[str] = "duckdb"

    reads_text_offsets = True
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
        self._tells_text = self.compares_text_exactly and catalog_type not in _NO_TYPEOF_AGGREGATES
        self._catalog_types: dict[str | None, str] = {}
        self._column_kinds: dict[str, dict[str, set[str]] | None] = {}

    def through_day(self, column: str, day: str) -> str:
        """Return whether `column` is on or before `day`, also text with a time zone (see `SqlDialect.through_day`)."""
        return SqlDialect.through_day(self, column, day)

    def is_text(self, column: str) -> str | None:
        """Return whether `column` is text by DuckDB's `typeof`, which DuckDB evaluates on the catalog's rows.

        None for a catalog comparing text by a collation (`compares_text_exactly`), whose comparisons the extension
        sends to the source (https://github.com/ottogroup/koality/issues/585), and for ClickHouse and Oracle
        (`_NO_TYPEOF_AGGREGATES`): a set with numbers is computed on fetched rows there.
        """
        return SqlDialect.is_text(self, column) if self._tells_text else None

    def filter_at_source(self, config: Mapping[str, Any], table: str | None = None) -> FilterAtSource:
        """Return how the source applies the filter `config` (see `SqlDialect.filter_at_source`).

        Also "none" for a value the catalog's extension writes wrongly into the filter it pushes into its scan of the
        table, which koality's staged queries take: a text value with a backslash for MySQL and MariaDB, which read it
        as an escape, so another value, an invalid statement or one the value changes
        (https://github.com/ottogroup/koality/issues/701), and for Postgres, which may too (`_BACKSLASH_ESCAPES`);
        negative infinity for Postgres, sent as `'inf'` (https://github.com/ottogroup/koality/issues/704).

        And by the type of a column the filter references (`_column_kinds_of`): "none" on a `FLOAT` column of MySQL,
        MariaDB or Postgres (`real`), compared there in double precision (https://github.com/ottogroup/koality/issues/702),
        and on a Postgres ENUM, whose `=`, `!=` or one-value `IN` the extension can't push and fails on
        (https://github.com/ottogroup/koality/issues/705). On a Postgres `citext` or `character(n)` column, compared
        there case-insensitively or without trailing blanks, as SQL Server's collation (`compares_text_exactly`):
        `=`, `IN` and (but on `character(n)`) `LIKE` "wider", the others "none"
        (https://github.com/ottogroup/koality/issues/706).
        """
        at_source = super().filter_at_source(config, table)
        values = filter_values(config)
        # IS NULL and IS NOT NULL are exact; an identifier filter only naming the results writes no condition
        names_only = config.get("type") == "identifier" and not identifier_selects(config)
        if at_source == "none" or config.get("type") == "date" or names_only or all(v is None for v in values):
            return at_source
        catalog_type = self._catalog_type(table)
        if catalog_type in _BACKSLASH_ESCAPES and any(isinstance(value, str) and "\\" in value for value in values):
            return "none"
        if catalog_type == "postgres" and any(_negative_infinity(value) for value in values):
            return "none"
        column = config.get("column")
        if table is None or catalog_type not in _FLOAT_IN_DOUBLE or not isinstance(column, str):
            return at_source
        kinds = self._column_kinds_of(table, catalog_type)
        # Not sent if the types aren't known
        referenced = (
            {"unknown"} if kinds is None else set().union(*(kinds.get(n, set()) for n in _column_names(column)))
        )
        if referenced and referenced <= {"citext", "bpchar"}:
            # Postgres matches a pattern on character(n) with its trailing blanks, which DuckDB doesn't read
            wider = ("=", "IN") if "bpchar" in referenced else ("=", "IN", "LIKE")
            return "wider" if config.get("operator", "=") in wider else "none"
        return "none" if referenced else at_source

    def _column_kinds_of(self, table: str, catalog_type: str) -> dict[str, set[str]] | None:
        """Return the lower-cased columns of `table` whose filters its catalog's extension may push wrongly, by kinds.

        "float" for a `FLOAT` (by `column_types`), "enum" for an ENUM of Postgres, and "citext" or "bpchar" for a
        Postgres `citext` or `character(n)` column (also of a domain over one), which DuckDB reads as VARCHAR, so
        they're looked up in Postgres's catalog (`postgres_query`); a set, for columns whose names differ only in case.
        If that lookup fails, "unknown" for each text column. None if the table's types can't be read (e.g. `table`
        can't be read, which its fetch reports).
        """
        if table not in self._column_kinds:
            kinds: dict[str, set[str]] | None = {}
            try:
                types = self.column_types(table)
                for column, type_ in types.items():
                    if type_ == "FLOAT":
                        kinds.setdefault(column.lower(), set()).add("float")
                    elif catalog_type == "postgres" and type_.startswith("ENUM("):
                        kinds.setdefault(column.lower(), set()).add("enum")
                if catalog_type == "postgres":
                    kinds_of_text = self._postgres_text_kinds(table, [c for c, t in types.items() if t == "VARCHAR"])
                    for column, kind in kinds_of_text:
                        kinds.setdefault(column, set()).add(kind)
            except duckdb.InterruptException:
                raise
            except (duckdb.Error, DatabaseError, ValueError) as e:
                log.debug("Could not look up the column types of %s: %s", table, self.masked(e))
                kinds = None
            self._column_kinds[table] = kinds
        return self._column_kinds[table]

    def _postgres_text_kinds(self, table: str, text_columns: list[str]) -> list[tuple[str, str]]:
        """Return the lower-cased `citext` and `character(n)` columns of `table` with "citext" or "bpchar".

        Each of `text_columns` (DuckDB's VARCHAR ones) with "unknown" if Postgres's catalog can't be read, whose filters
        are then applied in DuckDB only.
        """
        try:
            return self._postgres_text_types(table)
        except duckdb.InterruptException:
            raise
        except duckdb.Error as e:
            log.warning(
                "Could not look up the text types of %s in Postgres; its text filters are applied in DuckDB only: %s",
                table,
                self.masked(e),
            )
            return [(column.lower(), "unknown") for column in text_columns]

    def _postgres_text_types(self, table: str) -> list[tuple[str, str]]:
        """Return the lower-cased `citext` and `character(n)` columns of the Postgres `table` with their type's name.

        That is `citext` or `bpchar` (`_POSTGRES_LOOSE_TEXT`), also of a column of a domain over one.

        Of every schema's table of that name if `table` names no schema, which then are more columns, never fewer.
        """
        catalog = self._attached_database(table)[0]
        _, parts = split_catalog(self.database_accessor, table)
        # Without an accessor, `catalog.table`
        if catalog and len(parts) == _CATALOG_TABLE_PARTS and parts[0].lower() == catalog.lower():
            parts = parts[1:]
        if catalog is None:
            return []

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
            f"WHERE t.typname IN ({', '.join(text(name) for name in _POSTGRES_LOOSE_TEXT)})"
        )
        rows = self.duckdb_client.execute(
            f"SELECT * FROM postgres_query({sql_literal(catalog)}, {sql_literal(query)})",  # noqa: S608
        ).fetchall()
        return [(str(name).lower(), str(type_name)) for name, type_name in rows]

    def _catalog_type(self, table: str | None) -> str:
        """Return the type of the attached database `table` is in (the accessor's without a table), lower-cased."""
        if table not in self._catalog_types:
            type_ = self.database_provider.type if self.database_provider is not None else None
            if table is not None:
                try:
                    type_ = self._database_of(table)[1] or type_
                except duckdb.InterruptException:
                    raise
                except (duckdb.Error, ValueError):
                    # E.g. a malformed name, the check's own query's error
                    pass
            self._catalog_types[table] = str(type_ or "").lower()
        return self._catalog_types[table]

    def table_ref(self, table: str) -> str:
        """Return `table` qualified with the accessor catalog, or a TEMP table of that name if only that exists."""
        table_ref = qualify_table_name(self.database_accessor, table)
        if not self._table_exists(table_ref):
            fallback = self._temp_table_ref(table)
            if fallback and self._table_exists(fallback):
                log.warning("Table %s not found as %s, using TEMP table %s", table, table_ref, fallback)
                return fallback
        return table_ref

    def query(self, sql: str) -> duckdb.DuckDBPyRelation:
        """Run `sql` on the DuckDB connection."""
        return self.duckdb_client.query(sql)

    def plan(self, sql: str) -> str | None:
        """Return DuckDB's plan of `sql` (as `EXPLAIN` shows it), which binds the query without running it."""
        # A subclass that reads another way (e.g. through an API) overrides `query`: DuckDB's plan wouldn't describe it
        if type(self).query is not DuckDBBackend.query:
            return None
        # An EXPLAIN statement, since `query` would run a statement that isn't a SELECT
        return "\n".join(plan for _, plan in self.duckdb_client.sql(f"EXPLAIN {sql}").fetchall())

    def read_results(
        self,
        result_table: str,
        identifier_column: str,
        metric_names: list[str],
        dates: tuple[dt.date, dt.date],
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
        metric_placeholders = ", ".join("?" for _ in metric_names)
        sql = (
            f"SELECT {selected} FROM {target} "  # noqa: S608
            'WHERE TRY_CAST("DATE" AS DATE) >= ? AND TRY_CAST("DATE" AS DATE) < ? '
            f'AND "METRIC_NAME" IN ({metric_placeholders}) '
            """AND "RESULT" <> 'ERROR' AND "VALUE" IS NOT NULL"""
        )
        try:
            rows = self.duckdb_client.execute(sql, [*dates, *metric_names]).fetchall()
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

    #: DuckDB's names of the generic column types (see `result_columns`)
    TYPE_NAMES: ClassVar[dict[str, str]] = {
        "date": "DATE",
        "text": "VARCHAR",
        "float": "DOUBLE",
        "timestamp": "TIMESTAMP",
    }

    def write_results(self, result_table: str, rows: list[dict], identifier_column: str, now: dt.datetime) -> str:
        """Append `rows` to `result_table` in one INSERT with a bound list per column."""
        return self._append(result_table, rows, result_columns(identifier_column, self.TYPE_NAMES), now, "results")

    def write_keys(self, keys_table: str, rows: list[dict], identifier_column: str, now: dt.datetime) -> str:
        """Append failing rows' keys to `keys_table` in one INSERT with a bound list per column."""
        return self._append(keys_table, rows, keys_columns(identifier_column, self.TYPE_NAMES), now, "keys")

    def _append(self, table: str, rows: list[dict], columns: dict[str, str], now: dt.datetime, what: str) -> str:
        """Append `rows` (their values of `columns`, `now` as INSERT_TIMESTAMP) to `table`, creating it if needed."""
        target = qualify_table_name(self.database_accessor, table)
        column_definitions = ", ".join(f"{quote_identifier(name)} {type_}" for name, type_ in columns.items())
        column_list = ", ".join(quote_identifier(name) for name in columns)
        try:
            # One INSERT, so a failing row persists nothing and attached databases get a single statement
            # A database without infinity (MySQL's DOUBLE, SQL Server's FLOAT) stores an open threshold as NULL
            # (https://github.com/ottogroup/koality/issues/447, https://github.com/ottogroup/koality/issues/450)
            database = self._database_of(table)
            _, catalog_type = database
            finite_only = catalog_type in _WITHOUT_INFINITY
            # Only if it doesn't exist: Postgres checks CREATE on the schema even for CREATE TABLE IF NOT EXISTS, which
            # a user who may only INSERT into the table lacks (https://github.com/ottogroup/koality/issues/187)
            if self._table_exists(target):
                with_time_zone = self._has_time_zone(target)
            else:
                self.duckdb_client.sql(f"CREATE TABLE IF NOT EXISTS {target} ({column_definitions})")
                with_time_zone = False
            # Naive UTC, or into a TIMESTAMP WITH TIME ZONE its instant, which DuckDB would read a naive value into in
            # the session's time zone (https://github.com/ottogroup/koality/issues/684). Bound naive and converted in
            # SQL: an aware value would need Python's zoneinfo, which Windows has no database of
            insert_timestamp = (now.astimezone(dt.UTC) if now.tzinfo else now).replace(tzinfo=None)
            # A list parameter per column, unnested into the rows: a statement of one parameter per value takes DuckDB
            # about 20 KB of memory per row to prepare, gigabytes for a keys_table's many rows
            # (https://github.com/ottogroup/koality/issues/553)
            selected = ", ".join(
                ("timezone('UTC', ?::TIMESTAMP)" if with_time_zone else "?::TIMESTAMP")
                if name == "INSERT_TIMESTAMP"
                else f"UNNEST(?::{type_}[])"
                for name, type_ in columns.items()
            )
            values = [
                insert_timestamp
                if name == "INSERT_TIMESTAMP"
                else [_finite(row.get(name)) if finite_only else row.get(name) for row in rows]
                for name in columns
            ]
            self.duckdb_client.execute(
                f"INSERT INTO {target} ({column_list}) SELECT {selected}",
                values,
            ).fetchall()
        except duckdb.Error as e:
            msg = f"Could not persist {what} to {target}"
            raise DatabaseError(msg) from e

        # A path-less DuckDB database is in memory
        if self.owns_connection and database == (None, "duckdb"):
            log.warning(
                "The %s were persisted to %s in an in-memory database and are lost when koality exits. "
                "Attach a database file in database_setup and point the table at it.",
                what,
                target,
            )
        return target

    def _has_time_zone(self, target: str) -> bool:
        """Return whether the INSERT_TIMESTAMP column of the table `target` is a TIMESTAMP WITH TIME ZONE."""
        relation = self.duckdb_client.query(f"SELECT {quote_identifier('INSERT_TIMESTAMP')} FROM {target} LIMIT 0")  # noqa: S608
        return str(relation.types[0]) == "TIMESTAMP WITH TIME ZONE"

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

    def _table_exists(self, table_ref: str) -> bool:
        """Return whether `table_ref` binds; only the name is bound, so column or filter errors don't matter."""
        try:
            self.duckdb_client.query(f"SELECT * FROM {table_ref} LIMIT 0")  # noqa: S608
        except duckdb.CatalogException:
            return False
        return True
