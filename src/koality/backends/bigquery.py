# Copyright (c) 2026 koality maintainers
"""Backend for BigQuery, attached through DuckDB's community `bigquery` extension."""

import contextlib
import copy
import datetime as dt
import fnmatch
import logging
import re
import time
from collections.abc import Iterable, Mapping, Sequence
from types import MappingProxyType
from typing import Any, ClassVar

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
from koality.exceptions import DatabaseError, KoalityError
from koality.models import DatabaseProvider
from koality.utils import (
    EPOCH_FORMATS,
    QUOTED_ESCAPED,
    FilterAtSource,
    column_names,
    compares_text,
    fetch_rows,
    filter_values,
    format_bytes,
    format_filter_value,
    literal_with,
    quote_reserved,
    referenced_names,
    split_table_name,
    sql_literal,
    without_query_context,
)

log = logging.getLogger(__name__)

# The strptime directives of a date filter's `format` BigQuery's PARSE_DATETIME reads as DuckDB's strptime does
# (https://github.com/ottogroup/koality/issues/686)
_SHARED_DIRECTIVES = ("Y", "y", "m", "d", "H", "M", "S", "b", "%")

# A column's collation_name in INFORMATION_SCHEMA that compares text as DuckDB does: none (NULL, maybe as text) or
# binary (https://cloud.google.com/bigquery/docs/reference/standard-sql/collation-concepts)
_BINARY_COLLATIONS = frozenset({"", "binary", "null"})

_WRITE_STATEMENTS = ("INSERT", "CREATE", "UPDATE", "DELETE", "MERGE", "TRUNCATE", "DROP", "ALTER")
# GoogleSQL's reserved keywords, which a column can be named like only in backticks
# (https://cloud.google.com/bigquery/docs/reference/standard-sql/lexical#reserved_keywords)
_RESERVED_KEYWORDS = frozenset(
    [
        "all",
        "and",
        "any",
        "array",
        "as",
        "asc",
        "assert_rows_modified",
        "at",
        "between",
        "by",
        "case",
        "cast",
        "collate",
        "contains",
        "create",
        "cross",
        "cube",
        "current",
        "default",
        "define",
        "desc",
        "distinct",
        "else",
        "end",
        "enum",
        "escape",
        "except",
        "exclude",
        "exists",
        "extract",
        "false",
        "fetch",
        "following",
        "for",
        "from",
        "full",
        "group",
        "grouping",
        "groups",
        "hash",
        "having",
        "if",
        "ignore",
        "in",
        "inner",
        "intersect",
        "interval",
        "into",
        "is",
        "join",
        "lateral",
        "left",
        "like",
        "limit",
        "lookup",
        "merge",
        "natural",
        "new",
        "no",
        "not",
        "null",
        "nulls",
        "of",
        "on",
        "or",
        "order",
        "outer",
        "over",
        "partition",
        "preceding",
        "proto",
        "qualify",
        "range",
        "recursive",
        "respect",
        "right",
        "rollup",
        "rows",
        "select",
        "set",
        "some",
        "struct",
        "tablesample",
        "then",
        "to",
        "treat",
        "true",
        "unbounded",
        "union",
        "unnest",
        "using",
        "when",
        "where",
        "window",
        "with",
        "within",
    ],
)


# BigQuery's type of a DuckDB type (by `duckdb.sqltype(...).id`), for a `cast` (see `BigQueryBackend.try_cast`)
_BIGQUERY_TYPES = {
    **dict.fromkeys(("tinyint", "smallint", "integer", "bigint"), "INT64"),
    **dict.fromkeys(("float", "double"), "FLOAT64"),
    "decimal": "BIGNUMERIC",
    "boolean": "BOOL",
    "varchar": "STRING",
    "date": "DATE",
    "time": "TIME",
    # TIMESTAMP, not DATETIME, which rejects text with a time zone (e.g. ...Z) that DuckDB reads: text without one is
    # read as UTC, as DuckDB's TIMESTAMP is read
    **dict.fromkeys(
        ("timestamp", "timestamp_s", "timestamp_ms", "timestamp_ns", "timestamp with time zone", "timestamptz_ns"),
        "TIMESTAMP",
    ),
}


def _bigquery_quote(text: str) -> str:
    escaped = text.replace("\\", "\\\\").replace("'", "\\'").replace("\n", "\\n").replace("\r", "\\r")
    return f"'{escaped}'"


def _backtick(name: str) -> str:
    """Return `name` as a BigQuery quoted identifier, with a backtick or backslash in it escaped."""
    return "`" + name.replace("\\", "\\\\").replace("`", "\\`") + "`"


# An error of a BigQuery job that may succeed when run again; not a name like `ds.ratelimit_log` in another error
_TRANSIENT = re.compile(
    r"retrying may solve the problem|(?<![\w.])rate ?limits?(?!\w)|ratelimitexceeded",
    re.IGNORECASE,
)


# A table's name that needs no quotes in a check's `table`, which `table_ref` puts in backticks as a whole; not e.g.
# one with a space
_PLAIN_TABLE = re.compile(r"[\w-]+")


def _is_quoted(table: str) -> bool:
    """Return whether `table` has a quoted part (double quotes or backticks), so it's resolved part by part."""
    return any(quote in table for quote in '"`')


def _has_split_parts(name: str) -> bool:
    """Return whether `name` has a quoted part or spaces around a dot, so it's put in backticks part by part."""
    return _is_quoted(name) or re.search(r"\s\.|\.\s", name) is not None


def _is_table_not_found(error: duckdb.Error) -> bool:
    """Return whether `error` says that the queried table doesn't exist.

    BigQuery's "Not found: Table ..." or the emulator's "Table not found: ...", told also by the exception's type: an
    error that may repeat a value of the data (e.g. a ConversionException) isn't one
    (https://github.com/ottogroup/koality/issues/226).
    """
    if not (isinstance(error, duckdb.BinderException | duckdb.IOException) or type(error) is duckdb.Error):
        return False
    return re.search(r"not found: table|table not found", str(error).lower()) is not None


def bigquery_literal(value: object) -> str:
    r"""Return `value` as a BigQuery SQL literal.

    Strings are single-quoted with backslash escapes (BigQuery does not accept doubled quotes), and
    infinite or NaN floats are cast from their string form, as BigQuery has no literal for them.
    For example, `O'Brien` becomes `'O\'Brien'` and `-inf` becomes `CAST('-Infinity' AS FLOAT64)`.
    """
    return literal_with(value, _bigquery_quote, "FLOAT64")


def _column_name(name: str) -> str:
    """Return the name of a result or keys table column in BigQuery, whose column names can't have a dot.

    An identifier field of a struct's field (`META.SHOP`, see `identifier_column_name`) is `META_SHOP`. Only in
    BigQuery: elsewhere existing tables have the column as it is (https://github.com/ottogroup/koality/issues/472).
    """
    return name.replace(".", "_")


def _dollar_quoted(sql: str) -> str:
    """Return `sql` dollar-quoted, with a tag that cannot occur in it (e.g. inside a filter value).

    "$tag" rather than "$tag$" also excludes a query ending in "$tag", which would close early.
    """
    tag = "bq"
    while f"${tag}" in sql:
        tag += "_"
    return f"${tag}${sql}${tag}$"


class BigQueryBackend(Backend):
    """Runs SQL in BigQuery itself, through `bigquery_query` (reads, which supports views) and `bigquery_execute`.

    `table`, `result_table` and `keys_table` (`dataset.table` or `project.dataset.table`) are put in backticks
    (`table_ref`), and filter values are written as BigQuery literals. `query_options` are named arguments passed to
    every `bigquery_query` call; a subclass setting it to `{"use_rest_api": True}` reads results through the REST API
    instead of the Storage Read API (e.g. for an emulator, or without permission to create read sessions).
    """

    type: ClassVar[str] = "bigquery"
    query_options: ClassVar[Mapping[str, object]] = MappingProxyType({})
    pseudo_columns: ClassVar[frozenset[str]] = frozenset({"_PARTITIONTIME", "_PARTITIONDATE", "_TABLE_SUFFIX"})
    # On-demand pricing bills at least 10 MiB of each table a query references; koality's queries reference one
    min_billed_bytes: ClassVar[int] = 10 * 2**20
    # How often a statement is run again after a transient error, waiting RETRY_DELAY seconds, then twice as long
    RETRIES: ClassVar[int] = 2
    RETRY_DELAY: ClassVar[float] = 1.0
    # The DuckDB TEMP table a read's result is held in (see `query`)
    RESULT_TABLE: ClassVar[str] = "koality_bigquery_result"

    backslash_escapes = True

    def __init__(
        self,
        duckdb_client: duckdb.DuckDBPyConnection,
        database_accessor: str,
        database_provider: DatabaseProvider | None,
        *,
        owns_connection: bool = False,
    ) -> None:
        """Bind the backend as `Backend` does, with no column types looked up yet (see `_column_kinds`)."""
        super().__init__(duckdb_client, database_accessor, database_provider, owns_connection=owns_connection)
        self._kinds: dict[str, dict[str, set[str]] | None] = {}

    # The table `for_table` returned this backend for, by whose collations it compares text
    _collation_table: str | None = None

    def for_table(self, table: str | None) -> "BigQueryBackend":
        """Return this backend as it computes a value on `table`, by its collations (`compares_text_exactly`)."""
        if table is None or table == self._collation_table:
            return self
        dialect = copy.copy(self)
        dialect._collation_table = table  # noqa: SLF001
        return dialect

    @property
    def compares_text_exactly(self) -> bool:  # ty: ignore[incompatible-property-override]
        """Whether text is compared with a literal exactly, as in DuckDB: not on a table with a collated column.

        A column's collation (e.g. `und:ci`, also from the table's or dataset's default collation) compares, groups and
        counts text by it, `'OK' = 'ok'` (https://github.com/ottogroup/koality/issues/508), as SQL Server's does: a
        check with a text filter or value, or counting distinct values (`counts_distinct_exactly`), on a table
        (`for_table`) with such a column, or whose columns can't be looked up (`_column_kinds`), isn't computed at the
        source. Looked up only when asked.
        """
        if self._collation_table is None:
            return True
        kinds = self._column_kinds(self._collation_table)
        return kinds is not None and not any("collated" in kinds_of for kinds_of in kinds.values())

    @property
    def counts_distinct_exactly(self) -> bool:  # ty: ignore[incompatible-property-override]
        """Whether distinct text values are told apart exactly, as in DuckDB: as `compares_text_exactly`."""
        return self.compares_text_exactly

    def collates(self, expression: str) -> bool:
        """Return whether `expression` may read a collated column of the table (`for_table`), computed by its collation.

        If the columns can't be looked up (`_column_kinds`), an expression reading any column (`SqlDialect.collates`),
        not e.g. `COUNT(*)`. Its text without a collation, e.g. of a cast or a literal, BigQuery compares exactly. Not
        one whose names DuckDB reads as others than the table's columns (`referenced_names`), e.g. `"ok"`, a text in
        BigQuery, or `DAY` of `DATE_DIFF(d, e, DAY)`: only BigQuery computes it as written
        (https://github.com/ottogroup/koality/issues/966).
        """
        if self.compares_text_exactly:
            return False
        kinds = self._column_kinds(self._collation_table) if self._collation_table is not None else None
        if kinds is None:
            return super().collates(expression)
        read = referenced_names(expression)
        if read is None or not read <= kinds.keys():
            return False
        return any("collated" in kinds[name] for name in read)

    def table_ref(self, table: str) -> str:
        """Return `table` in backticks, as BigQuery resolves it.

        One written with quoted parts (`` `ds`.events `` or `"ds".events`) or spaces around its dots is put in
        backticks part by part (https://github.com/ottogroup/koality/issues/319).
        """
        if _has_split_parts(table):
            with contextlib.suppress(ValueError):
                return self._qualified(split_table_name(table))
        return f"`{table}`"

    @staticmethod
    def _qualified(parts: list[str]) -> str:
        return ".".join(_backtick(part) for part in parts)

    def column(self, column: str) -> str:
        """Return a configured column with each BigQuery reserved keyword part in backticks, e.g. info.`group`.

        Other names stay as written (https://github.com/ottogroup/koality/issues/305), except one quoted as in DuckDB
        (`"order"`, `info."group"`), which BigQuery reads as a string (https://github.com/ottogroup/koality/issues/313),
        or with a backtick-quoted part or spaces around a dot (https://github.com/ottogroup/koality/issues/296): each of
        its parts is put in backticks.
        """
        if _has_split_parts(column):
            try:
                parts = split_table_name(column)
            except ValueError:
                return column
            return ".".join(_backtick(part) for part in parts)
        return quote_reserved(column, _RESERVED_KEYWORDS, _backtick)

    def format_filter_value(self, value: object, operator: str) -> str:
        """Format a filter value as a BigQuery literal."""
        if operator in ("LIKE", "NOT LIKE") and isinstance(value, str):
            # BigQuery's LIKE treats a backslash as an escape, DuckDB's (where checks run) does not:
            # escape it so BigQuery matches the same rows as the checks
            value = value.replace("\\", "\\\\")
        return format_filter_value(value, operator, literal=bigquery_literal)

    def columns(self, table: str) -> list[str]:
        """Return the column names of `table` from its dataset's INFORMATION_SCHEMA, without reading its rows.

        A `SELECT * ... LIMIT 0` would be billed by BigQuery as a scan of the whole table. For a wildcard
        table (e.g. `events_*`), BigQuery uses the schema of the most recently created table it matches, so
        that table's columns are returned, with the `_TABLE_SUFFIX` pseudo-column.
        """
        return list(self.column_types(table))

    def column_types(self, table: str) -> dict[str, str]:
        """Return the columns of `table` with BigQuery's names of their types (e.g. `STRING`), as `columns` finds them.

        The types are INFORMATION_SCHEMA.COLUMNS' `data_type`, e.g. `INT64`, `NUMERIC(18, 3)` or
        `STRUCT<shop STRING>`.
        """
        dataset, condition = self._information_schema_of(table)
        wildcard = condition.startswith("table_name = (")
        rows = self.query(
            f"SELECT column_name, data_type FROM {dataset}.INFORMATION_SCHEMA.COLUMNS "  # noqa: S608
            f"WHERE {condition} ORDER BY ordinal_position",
        ).fetchall()
        if not rows:
            msg = f"Table {table!r} not found in BigQuery"
            raise DatabaseError(msg)
        types = dict(rows)
        # INFORMATION_SCHEMA lists _PARTITIONTIME of an ingestion-time partitioned table, but not _PARTITIONDATE
        if "_PARTITIONTIME" in (column.upper() for column in types):
            types["_PARTITIONDATE"] = "DATE"
        if wildcard:
            types["_TABLE_SUFFIX"] = "STRING"
        return types

    def stored_name(self, table: str) -> tuple[str, ...]:
        """Return the parts of `table` in their case, which BigQuery's datasets and tables are told apart by.

        A quoted part with dots (`` `sales.orders` ``) split at them, as BigQuery does.
        """
        return tuple(piece for part in split_table_name(table) for piece in part.split("."))

    def tables(self, patterns: Sequence[str] = ()) -> list[str]:
        """Return the tables of the datasets `patterns` name, from each dataset's INFORMATION_SCHEMA.TABLES.

        BigQuery lists the tables of a dataset (or of a region, which a pattern doesn't say), so each pattern is
        `dataset.<glob>` or `project.dataset.<glob>` with the dataset written out, in its case, and only the tables
        matching its glob (in any case) are listed: standard tables and clones, not views, external tables or
        snapshots (https://cloud.google.com/bigquery/docs/information-schema-tables,
        https://github.com/ottogroup/koality/issues/761). A table of a pattern with a project is named with it.

        Raises:
            DatabaseError: If a pattern names no dataset, e.g. `*`, `orders` or `sales_*.orders`.

        """
        globs: dict[tuple[str, ...], list[str]] = {}
        for pattern in patterns:
            # From the end, as a project's ID may have a dot (`example.com:shop`), but no dataset's or table's name
            *dataset, name = pattern.rsplit(".", 2)
            if not all(dataset) or not dataset or re.search(r"[*?\[]", "".join(dataset)):
                msg = (
                    f"BigQuery lists the tables of a dataset, which the pattern {pattern!r} doesn't name: write it "
                    "out, e.g. 'my_dataset.*' or 'my-project.my_dataset.*', and give a pattern per dataset"
                )
                raise DatabaseError(msg)
            globs.setdefault(tuple(dataset), []).append(name.lower())
        found = []
        for dataset, names in globs.items():
            rows = self.query(
                f"SELECT table_name FROM {self._qualified(list(dataset))}.INFORMATION_SCHEMA.TABLES "  # noqa: S608
                "WHERE table_type IN ('BASE TABLE', 'CLONE') ORDER BY table_name",
            ).fetchall()
            # A project's ID with a dot is one part of the table's name only in backticks
            parents = [_backtick(part) if "." in part else part for part in dataset]
            found += [
                ".".join([*parents, table if _PLAIN_TABLE.fullmatch(table) else _backtick(table)])
                for (table,) in rows
                if any(fnmatch.fnmatchcase(table.lower(), glob) for glob in names)
            ]
        return found

    def _information_schema_of(self, table: str, *, every_shard: bool = False) -> tuple[str, str]:
        """Return the dataset of `table`, whose INFORMATION_SCHEMA describes it, and the condition selecting its rows.

        For a wildcard table (e.g. `events_*`), the most recently created table it matches, whose schema BigQuery
        reads it with, or with `every_shard` every table it matches.

        Raises:
            DatabaseError: If `table` isn't written as dataset.table or project.dataset.table.

        """
        try:
            parts = split_table_name(table)
        except ValueError:
            parts = []
        # A quoted part with dots (`` `sales.orders` ``) is split at them, as BigQuery does
        *qualifier, name = [piece for part in parts for piece in part.split(".")] or [""]
        if not qualifier:
            msg = f"BigQuery table {table!r} must be written as dataset.table or project.dataset.table"
            raise DatabaseError(msg)
        # The project's ID as one part: a domain-scoped one has a dot (`example.com:shop`), but no dataset's name
        # (https://github.com/ottogroup/koality/issues/820)
        parents = [".".join(qualifier[:-1]), qualifier[-1]] if len(qualifier) > 1 else qualifier
        dataset = self._qualified(parents) if _is_quoted(table) else f"`{'.'.join(qualifier)}`"
        if name.endswith("*") and every_shard:
            condition = f"STARTS_WITH(table_name, {bigquery_literal(name[:-1])})"
        elif name.endswith("*"):
            condition = (
                f"table_name = (SELECT table_name FROM {dataset}.INFORMATION_SCHEMA.TABLES "  # noqa: S608
                f"WHERE STARTS_WITH(table_name, {bigquery_literal(name[:-1])}) AND table_type = 'BASE TABLE' "
                "ORDER BY creation_time DESC LIMIT 1)"
            )
        else:
            condition = f"table_name = {bigquery_literal(name)}"
        return dataset, condition

    def filter_at_source(  # noqa: PLR0911
        self,
        config: Mapping[str, Any],
        table: str | None = None,
    ) -> FilterAtSource:
        """Return how BigQuery applies the filter `config` (see `SqlDialect.filter_at_source`).

        "none", applied in DuckDB only, where BigQuery would select fewer rows, by the columns the filter references
        (`_column_kinds`, from INFORMATION_SCHEMA), and where they can't be looked up:

        - `>` or `>=` a number on a FLOAT64 column: NaN is the largest number in DuckDB, while in BigQuery every
          comparison with NaN but `!=` is false (https://github.com/ottogroup/koality/issues/754);
        - `!=`, `NOT IN`, `NOT LIKE`, `<`, `<=`, `>` or `>=` a text value on a column with a collation (e.g. `und:ci`,
          under which `!= 'ok'` drops 'OK'), as SQL Server's text filters are
          (https://github.com/ottogroup/koality/issues/756). `=`, `IN` and `LIKE` select DuckDB's rows and maybe
          more there: "wider", so a check with one isn't computed at the source
          (https://github.com/ottogroup/koality/issues/508);
        - on an expression with a column in double quotes (`"user" || shop`), which is a text in BigQuery
          (https://github.com/ottogroup/koality/issues/860).

        A pseudo-column (e.g. `_TABLE_SUFFIX`) has none.
        """
        if self._collation_table is not None:
            # By the collations of the columns it references, not by those of the table's other columns
            plain = copy.copy(self)
            plain._collation_table = None  # noqa: SLF001
            return plain.filter_at_source(config, table)
        at_source = super().filter_at_source(config, table)
        column = config.get("column")
        operator = config.get("operator", "=")
        if at_source != "exact" or not isinstance(column, str) or config.get("type") == "date":
            return at_source
        if self._has_quoted_column(column, table):
            return "none"
        if compares_text(config):
            kind = "collated"
        elif operator in (">", ">=") and any(
            isinstance(value, int | float) and not isinstance(value, bool) for value in filter_values(config)
        ):
            kind = "FLOAT64"
        else:
            return at_source
        # By a collation, `=`, `IN` and `LIKE` select DuckDB's rows and maybe more ('OK' for 'ok')
        otherwise: FilterAtSource = "wider" if kind == "collated" and operator in ("=", "IN", "LIKE") else "none"
        names = column_names(column)
        # An expression may set a collation itself, e.g. COLLATE(status, 'und:ci')
        if kind == "collated" and "collate" in names:
            return otherwise
        if names <= {name.lower() for name in self.pseudo_columns}:
            return at_source
        kinds = None if table is None else self._column_kinds(table)
        known = [kinds[name] for name in names if name in kinds] if kinds is not None else []
        # A number's comparison only of the columns' values: an expression may make a FLOAT64 of others, e.g. with
        # SAFE_CAST or IEEE_DIVIDE, whose names aren't columns
        unknown = kind == "FLOAT64" and len(known) < len(names)
        return "exact" if known and not unknown and not any(kind in kinds_of for kinds_of in known) else otherwise

    def computes(self, expression: str, table: str | None = None) -> bool:
        """Return whether BigQuery computes `expression` as DuckDB does (see `SqlDialect.computes`).

        Also not one with a column of `table` in double quotes (`"user" || shop`), which is a text in BigQuery
        (https://github.com/ottogroup/koality/issues/860, https://github.com/ottogroup/koality/issues/876). Where
        `table`'s columns can't be looked up, a check with a part in double quotes stays at the source, which can't
        tell a column (`"first"`) from a text (`COALESCE(shop, "unknown")`), which DuckDB would read as a column; a
        filter on it is applied in DuckDB only then (`filter_at_source`).
        """
        return super().computes(expression, table) and not self._has_quoted_column(expression, table, unknown=False)

    def compares_within(self, column: str, table: str | None = None) -> bool:
        """Return whether a filter's `column` has a comparison BigQuery makes otherwise (see `SqlDialect`): with NaN.

        Not one only of pseudo-columns (`_TABLE_SUFFIX >= '2024'`) or of columns known to be neither FLOAT64 nor
        collated (`_column_kinds`), whose values it compares as DuckDB does; nor one with a part in double quotes, a
        text in BigQuery's own SQL (`shop = "a"`), which `computes` rates (https://github.com/ottogroup/koality/issues/871).
        """
        if not super().compares_within(column, table) or any(
            part.startswith('"') for part in QUOTED_ESCAPED.findall(column)
        ):
            return False
        # The columns it reads, by DuckDB's parse, which can run it
        names = (referenced_names(column) or frozenset()) - {name.lower() for name in self.pseudo_columns}
        if not names:
            return False
        kinds = None if table is None else self._column_kinds(table)
        known = [kinds[name] for name in names if name in kinds] if kinds is not None else []
        return len(known) < len(names) or any(kinds_of & {"FLOAT64", "collated"} for kinds_of in known)

    def _has_quoted_column(self, column: str, table: str | None, *, unknown: bool = True) -> bool:
        """Return whether the expression `column` has a column of `table` in double quotes, not (only) texts.

        `unknown` if `table`'s columns can't be looked up.
        """
        quoted = {part[1:-1].lower() for part in QUOTED_ESCAPED.findall(column) if part.startswith('"')}
        parts = QUOTED_ESCAPED.sub("\0", column).split(".")
        # Not in a name (`info."group"`), whose parts are put in backticks (`column`)
        if not quoted or not any("\0" in part and part.strip() != "\0" for part in parts):
            return False
        kinds = None if table is None else self._column_kinds(table)
        return unknown if kinds is None else not quoted.isdisjoint(kinds)

    def _column_kinds(self, table: str) -> dict[str, set[str]] | None:
        """Return the lower-cased columns and fields of `table`, each with "FLOAT64" and "collated" if they apply.

        By INFORMATION_SCHEMA.COLUMN_FIELD_PATHS' `data_type` and `collation_name` (other than binary): a field
        (`info.status`) by its name (`status`), so a column of that name too; of every table a wildcard table matches.
        None if they can't be read (logged).
        """
        if table not in self._kinds:
            kinds: dict[str, set[str]] | None = {}
            try:
                dataset, condition = self._information_schema_of(table, every_shard=True)
                rows = self.query(
                    "SELECT DISTINCT field_path, data_type, collation_name "  # noqa: S608
                    f"FROM {dataset}.INFORMATION_SCHEMA.COLUMN_FIELD_PATHS WHERE {condition}",
                ).fetchall()
            except duckdb.InterruptException:
                raise
            except (duckdb.Error, DatabaseError) as e:
                log.warning(
                    "Could not look up the column types of %s in BigQuery; its text filters with !=, NOT IN, NOT LIKE, "
                    "<, <=, > or >= and its number filters with > or >= are applied in DuckDB only: %s",
                    table,
                    self.masked(e),
                )
                kinds = None
            else:
                for path, data_type, collation in rows:
                    of_name = kinds.setdefault(str(path).rsplit(".", 1)[-1].lower(), set())
                    if str(data_type).upper() == "FLOAT64":
                        of_name.add("FLOAT64")
                    if collation is not None and str(collation).lower() not in _BINARY_COLLATIONS:
                        of_name.add("collated")
                if not kinds:
                    # Not found; its fetch reports that
                    log.debug("BigQuery's INFORMATION_SCHEMA has no columns of %s", table)
                    kinds = None
            self._kinds[table] = kinds
        return self._kinds[table]

    def query(self, sql: str) -> duckdb.DuckDBPyRelation:
        """Run `sql` in BigQuery: `bigquery_execute` for statements that write, `bigquery_query` otherwise.

        A read runs to completion here, into a DuckDB TEMP table (`RESULT_TABLE`), and the relation reads that table:
        so a transient error is retried (see `_read`), and the BigQuery job runs once, not again when the relation is
        used. The next read replaces the table, so use a read's relation before the next one (as koality does).
        """
        accessor = sql_literal(self.database_accessor)
        if sql.strip().upper().startswith(_WRITE_STATEMENTS):
            # Not retried: the client may not know whether a failed write took effect ("non-idempotent operation"),
            # so running it again could write the results twice
            return self.duckdb_client.query(f"CALL bigquery_execute({accessor}, {_dollar_quoted(sql)})")
        return self._read(f"SELECT * FROM bigquery_query({accessor}, {_dollar_quoted(sql)}{self._options()})")  # noqa: S608

    def _options(self, **extra: object) -> str:
        """Return `query_options` and `extra` as named arguments of `bigquery_query`, e.g. ", use_rest_api := true"."""
        return "".join(f", {name} := {sql_literal(value)}" for name, value in {**self.query_options, **extra}.items())

    # MIN returns NaN if any value is NaN, and a comparison with NaN is false
    nan_is_largest = False
    # It has no operator %, and ^ is an exclusive or
    computes_otherwise = re.compile(r"%|\^")
    # An array's first element is its 0th, but by ORDINAL(...)
    counts_elements_from_zero = True
    element_positions = frozenset({"offset", "ordinal", "safe_offset", "safe_ordinal"})

    def date_column(self, column: str, date_format: str | None = None) -> str:
        """Return `column` converted to a date, as BigQuery's SQL writes `SqlDialect.date_column`.

        A strptime format is read with PARSE_DATETIME, whose format elements are strptime's (e.g. %Y, %m, %d); an
        epoch's day in UTC, as in koality's DuckDB session.
        """
        if date_format is None:
            return super().date_column(column)
        if (divisor := EPOCH_FORMATS.get(date_format)) is not None:
            # Floored, as DuckDB reads a fraction: a cast to INT64 would round to the next day
            unit = "MILLIS" if divisor > 1 else "SECONDS"
            return f"DATE(TIMESTAMP_{unit}(CAST(FLOOR({column}) AS INT64)))"
        if unknown := sorted(set(re.findall(r"%(.)", date_format)) - set(_SHARED_DIRECTIVES)):
            msg = (
                f"The date filter's format {date_format!r} has %{unknown[0]}, which BigQuery's PARSE_DATETIME reads "
                f"otherwise than DuckDB's strptime, or not at all: use {', '.join(f'%{d}' for d in _SHARED_DIRECTIVES)}"
            )
            raise KoalityError(msg)
        return f"DATE(PARSE_DATETIME({self.format_filter_value(date_format, '=')}, CAST({column} AS STRING)))"

    def regex_match(self, value: str, pattern: str) -> str:
        """Return BigQuery's `REGEXP_CONTAINS`, which matches anywhere in `value` as DuckDB's `regexp_matches`.

        On a table with a collated column, of `value` without a collation, which `REGEXP_CONTAINS` refuses
        ("Collation is not allowed on argument 1").
        """
        if not self.compares_text_exactly:
            value = f"COLLATE({value}, '')"
        return f"REGEXP_CONTAINS({value}, {pattern})"

    def row_value(self, columns: list[str]) -> None:  # noqa: ARG002
        """Return None: a composite key's duplicates are counted on fetched rows, by DuckDB's typed values.

        BigQuery can't count distinct STRUCTs, and their JSON text (`TO_JSON_STRING`) compares texts, not values, e.g.
        maybe a FLOAT64 `0` and `-0` as two, which DuckDB takes for one (https://github.com/ottogroup/koality/issues/771,
        as Snowflake's, https://github.com/ottogroup/koality/issues/753).
        """
        return

    # SAFE_CAST parses text otherwise than DuckDB's TRY_CAST (e.g. a DATE of '2024-01-10 08:00' is NULL), so a check
    # with a `cast` isn't computed at the source; only a FreshnessCheck's latest value is (https://github.com/ottogroup/koality/issues/455)
    casts_like_duckdb = False

    def magnitude(self, value: str) -> str:
        """Return the absolute value of the number `value` as a FLOAT64, also of an exact one (no `typeof`).

        Through its text, NULL of an INTERVAL, which BigQuery sums but doesn't cast to a FLOAT64.
        """
        return f"ABS(SAFE_CAST(CAST({value} AS STRING) AS FLOAT64))"

    def try_cast(self, value: str, type_: str) -> str:
        """Return BigQuery's SAFE_CAST of `value` to the BigQuery type of the DuckDB type `type_`.

        E.g. INT64 for BIGINT; a type without one (e.g. a BigQuery type's own name) as written.
        """
        try:
            duckdb_type = duckdb.sqltype(type_).id
        except duckdb.Error:
            duckdb_type = ""
        return f"SAFE_CAST({value} AS {_BIGQUERY_TYPES.get(duckdb_type, type_)})"

    def plan(self, sql: str) -> str:
        """Return BigQuery's dry run of `sql`: the bytes it would process (what a run is billed for) and where.

        A dry run validates the query without running it, and is free; an invalid one (e.g. a missing column)
        raises a `duckdb.Error` (https://github.com/ottogroup/koality/issues/373). It is read like a query (see
        `_read`), so a transient error is retried.
        """
        return self.plan_estimate(sql)[0]

    def plan_estimate(self, sql: str) -> tuple[str, int | None]:
        """Return BigQuery's dry run of `sql` (see `plan`) and the bytes it would process, None if it doesn't say.

        `plan` returns its text, and `koality explain` calls this, so a subclass changing the plan overrides this.
        """
        accessor = sql_literal(self.database_accessor)
        relation = self._read(
            f"SELECT * FROM bigquery_query({accessor}, {_dollar_quoted(sql)}{self._options(dry_run=True)})",  # noqa: S608
        )
        rows = relation.fetchall()
        row = dict(zip(relation.columns, rows[0] if rows else (), strict=False))
        processed = None if row.get("total_bytes_processed") is None else int(row["total_bytes_processed"])
        lines = [
            f"BigQuery dry run: {format_bytes(processed) if processed is not None else 'unknown bytes'} processed"
            + (" (cached)" if row.get("cache_hit") else ""),
        ]
        if row.get("location"):
            lines.append(f"Location: {row['location']}")
        return "\n".join(lines), processed

    def _read(self, statement: str) -> duckdb.DuckDBPyRelation:
        """Run the read `statement` into the TEMP table, again after a transient BigQuery error, and return it.

        Up to `RETRIES` times, with backoff, after an error saying that BigQuery's job failed and may succeed again
        ("Retrying may solve the problem", a rate limit) (https://github.com/ottogroup/koality/issues/222).
        """
        table = f'"temp".main.{self.RESULT_TABLE}'
        retries = max(self.RETRIES, 0)
        for attempt in range(retries + 1):
            try:
                self.duckdb_client.execute(f"CREATE OR REPLACE TEMP TABLE {self.RESULT_TABLE} AS {statement}")
                return self.duckdb_client.query(f"SELECT * FROM {table}")  # noqa: S608
            except duckdb.Error as e:
                # Not DuckDB's context after the message ("LINE 1: ..."), which quotes the statement
                if attempt == retries or not _TRANSIENT.search(without_query_context(e)):
                    raise
                log.warning(
                    "BigQuery failed transiently, retrying (%d of %d): %s",
                    attempt + 1,
                    retries,
                    self.masked(e),
                )
                time.sleep(self.RETRY_DELAY * 2**attempt)
        raise AssertionError  # unreachable: the last attempt returns or raises

    def read_results(
        self,
        result_table: str,
        identifier_column: str,
        metric_names: list[str],
        dates: tuple[dt.date, dt.date],
        *,
        result_keys: Iterable[ResultKey] | None = None,
    ) -> list[dict]:
        """Read `result_table` through BigQuery, as `write_results` writes it; see `Backend.read_results`."""
        selected = ", ".join(
            f"`{_column_name(identifier_column)}` AS IDENTIFIER" if name == "IDENTIFIER" else f"`{name}`"
            for name in HISTORY_COLUMNS
        )
        metrics = ", ".join(bigquery_literal(name) for name in metric_names)
        keys = result_key_conditions(
            result_keys,
            {"TABLE": "`TABLE`", "COLUMN": "`COLUMN`", "IDENTIFIER": f"`{_column_name(identifier_column)}`"},
            bigquery_literal,
        )
        sql = (
            f"SELECT {selected} FROM {self.table_ref(result_table)} "  # noqa: S608
            f"WHERE `DATE` >= DATE {bigquery_literal(dates[0].isoformat())} "
            f"AND `DATE` < DATE {bigquery_literal(dates[1].isoformat())} "
            f"AND `METRIC_NAME` IN ({metrics}){keys} AND `RESULT` <> 'ERROR' AND `VALUE` IS NOT NULL"
        )
        try:
            # INSERT_TIMESTAMP without Python's time zones (https://github.com/ottogroup/koality/issues/724)
            rows = fetch_rows(self.query(sql))
        except duckdb.Error as e:
            if _is_table_not_found(e):
                # No run has written results yet
                return []
            msg = f"Could not read the history of adaptive thresholds from {result_table}"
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
        """Read the latest row per key of `table` through BigQuery; see `Backend.read_latest`."""
        identifier = f"`{_column_name(identifier_column)}`"
        names = [*LATEST_KEY_COLUMNS, *columns, "INSERT_TIMESTAMP"]
        selected = {f"`{name}`": identifier if name == "IDENTIFIER" else f"`{name}`" for name in names}
        conditions = f"`METRIC_NAME` IN ({', '.join(bigquery_literal(name) for name in metric_names)})"
        if len(set(tables)) <= MAX_FILTERED_TABLES:
            conditions += f" AND `TABLE` IN ({', '.join(bigquery_literal(name) for name in sorted(set(tables)))})"
        partition = ["`METRIC_NAME`", "`TABLE`", "`COLUMN`", identifier]
        sql = latest_rows_sql(selected, self.table_ref(table), conditions, "`INSERT_TIMESTAMP`", partition)
        if not metric_names or not tables:
            return []
        try:
            rows = self.query(sql).fetchall()
        except duckdb.Error as e:
            if _is_table_not_found(e):
                return []
            msg = f"Could not read the latest results from {table}"
            raise DatabaseError(msg) from e
        return [dict(zip(names, row, strict=True)) for row in rows]

    #: BigQuery's names of the generic column types (see `result_columns`)
    TYPE_NAMES: ClassVar[dict[str, str]] = {
        "date": "DATE",
        "text": "STRING",
        "float": "FLOAT64",
        "timestamp": "TIMESTAMP",
    }

    def write_results(self, result_table: str, rows: list[dict], identifier_column: str, now: dt.datetime) -> str:
        """Append `rows` to `result_table` through BigQuery, with values as escaped BigQuery literals.

        In one INSERT, so either all are written or none, unless they're longer than BigQuery takes in one statement
        (`MAX_STATEMENT_BYTES`): then in as few as fit (https://github.com/ottogroup/koality/issues/755).
        """
        return self._append(result_table, rows, result_columns(identifier_column, self.TYPE_NAMES), now)

    #: Rows per INSERT into keys_table: keys_limit rows per check would exceed BigQuery's limit of a query's length
    KEYS_BATCH_SIZE: ClassVar[int] = 1_000
    #: Bytes per INSERT: BigQuery takes a query of at most 1 MB
    #: (https://cloud.google.com/bigquery/quotas#query_jobs, https://github.com/ottogroup/koality/issues/755)
    MAX_STATEMENT_BYTES: ClassVar[int] = 1_000_000

    def write_keys(self, keys_table: str, rows: Sequence[dict], identifier_column: str, now: dt.datetime) -> str:
        """Append failing rows' keys to `keys_table` through BigQuery, as `write_results` does, in batches."""
        columns = keys_columns(identifier_column, self.TYPE_NAMES)
        return self._append(keys_table, rows, columns, now, max_rows=self.KEYS_BATCH_SIZE)

    def _append(
        self,
        table: str,
        rows: Sequence[dict],
        columns: dict[str, str],
        now: dt.datetime,
        max_rows: int | None = None,
    ) -> str:
        """Append `rows` (their values of `columns`, `now` as INSERT_TIMESTAMP) to a table, creating it if needed.

        In INSERTs of at most `max_rows` rows (any without) and `MAX_STATEMENT_BYTES`. If one fails after others were
        inserted, the error says how many rows were.
        """
        column_list = ", ".join(f"`{_column_name(name)}`" for name in columns)
        # In backticks as a check's table, e.g. one with a dash (https://github.com/ottogroup/koality/issues/554)
        prefix = f"INSERT INTO {self.table_ref(table)} ({column_list}) VALUES "  # noqa: S608
        batch: list[str] = []
        size = len(prefix.encode())
        inserted = 0
        for row in rows:
            values = (
                "("
                + ", ".join(
                    bigquery_literal(str(now) if name == "INSERT_TIMESTAMP" else row.get(name)) for name in columns
                )
                + ")"
            )
            values_size = len(values.encode()) + len(", ")
            if batch and (len(batch) == max_rows or size + values_size > self.MAX_STATEMENT_BYTES):
                self._insert(table, prefix + ", ".join(batch), columns, inserted, now)
                inserted += len(batch)
                batch, size = [], len(prefix.encode())
            batch.append(values)
            size += values_size
        if batch:
            self._insert(table, prefix + ", ".join(batch), columns, inserted, now)
        return f"{self.database_accessor}.{table}"

    def _insert(self, table: str, insert: str, columns: dict[str, str], inserted: int, now: dt.datetime) -> None:
        """Run the INSERT `insert` into `table`, after `inserted` rows; if BigQuery doesn't find it, create it first.

        Inserted first, and the table created only if BigQuery doesn't find it: a DDL statement may need permission to
        create tables in the dataset, which an account that may only insert into the table lacks; an existing table
        takes one statement (https://github.com/ottogroup/koality/issues/331).
        """
        timestamp = (now.astimezone(dt.UTC) if now.tzinfo else now).replace(tzinfo=None)
        written = f" ({inserted} rows were inserted before, with the INSERT_TIMESTAMP {timestamp})" if inserted else ""
        try:
            self.query(insert)
        except duckdb.Error as e:
            if not _is_table_not_found(e):
                msg = f"Could not insert rows into table {table}{written}"
                raise DatabaseError(msg) from e
            column_definitions = ", ".join(f"`{_column_name(name)}` {type_}" for name, type_ in columns.items())
            try:
                self.query(f"CREATE TABLE IF NOT EXISTS {self.table_ref(table)} ({column_definitions})")
            except duckdb.Error as create_error:
                msg = f"Could not create table {table}, which inserting rows didn't find ({e})"
                raise DatabaseError(msg) from create_error
            try:
                self.query(insert)
            except duckdb.Error as insert_error:
                msg = f"Could not insert rows into table {table}{written}"
                raise DatabaseError(msg) from insert_error
