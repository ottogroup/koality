# Copyright (c) 2026 koality maintainers
"""Snowflake, attached through DuckDB's community `snowflake` extension (https://github.com/ottogroup/koality/issues/448).

Not tested against Snowflake yet: there's no Snowflake emulator, and the opt-in live tests
(`tests/live_snowflake/test_snowflake_live.py`) need a Snowflake account.
"""

import copy
import datetime as dt
import logging
import math
import re
import time
from collections.abc import Callable, Iterable, Mapping, Sequence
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
    FilterAtSource,
    column_names,
    compares_text,
    fetch_rows,
    format_filter_value,
    has_comparison,
    is_duckdb_sql,
    literal_with,
    quote_identifier,
    quote_reserved,
    referenced_names,
    split_table_name,
    sql_literal,
)

log = logging.getLogger(__name__)

# Snowflake's reserved keywords, which a column can be named like only in double quotes
# (https://docs.snowflake.com/en/sql-reference/reserved-keywords)
_RESERVED_KEYWORDS = frozenset(
    [
        "account",
        "all",
        "alter",
        "and",
        "any",
        "as",
        "between",
        "by",
        "case",
        "cast",
        "check",
        "column",
        "connect",
        "connection",
        "constraint",
        "create",
        "cross",
        "current",
        "current_date",
        "current_time",
        "current_timestamp",
        "current_user",
        "database",
        "delete",
        "distinct",
        "drop",
        "else",
        "exists",
        "false",
        "following",
        "for",
        "from",
        "full",
        "grant",
        "group",
        "gscluster",
        "having",
        "ilike",
        "in",
        "increment",
        "inner",
        "insert",
        "intersect",
        "into",
        "is",
        "issue",
        "join",
        "lateral",
        "left",
        "like",
        "localtime",
        "localtimestamp",
        "minus",
        "natural",
        "not",
        "null",
        "of",
        "on",
        "or",
        "order",
        "organization",
        "qualify",
        "regexp",
        "revoke",
        "right",
        "rlike",
        "row",
        "rows",
        "sample",
        "schema",
        "select",
        "set",
        "some",
        "start",
        "table",
        "tablesample",
        "then",
        "to",
        "trigger",
        "true",
        "try_cast",
        "union",
        "unique",
        "update",
        "using",
        "values",
        "view",
        "when",
        "whenever",
        "where",
        "window",
        "with",
    ],
)
# A part of a dotted name: quoted (its case kept) or plain (folded to upper case by Snowflake), or a dot
_NAME_TOKEN = re.compile(r'"(?:[^"]|"")*"|`(?:[^`]|``)*`|\.|[^."`]+')
# Snowflake's error for a table that doesn't exist: "Object 'DQ.RESULTS' does not exist or not authorized." when read,
# "Table '...' ..." when inserted into
_TABLE_NOT_FOUND = re.compile(r"\b(object|table) '.*?' does not exist or not authorized", re.IGNORECASE)
_MAX_NAME_PARTS = 3
# Snowflake's types of a timestamp with a time zone, whose day depends on the session's TIMEZONE or the value's offset
_ZONED_TYPES = frozenset({"TIMESTAMP_LTZ", "TIMESTAMP_TZ"})
# A type of DESCRIBE TABLE: its name, and its collation, e.g. VARCHAR(16777216) COLLATE 'en-ci'
_DESCRIBED_TYPE = re.compile(r"\s*(\w+)(?:.*\bCOLLATE\s+'((?:[^']|'')*)')?", re.IGNORECASE | re.DOTALL)
# DESCRIBE TABLE's names of a text type, which INFORMATION_SCHEMA.COLUMNS calls TEXT
_TEXT_TYPES = frozenset({"VARCHAR", "CHAR", "CHARACTER", "STRING", "TEXT", "NCHAR", "NVARCHAR", "NVARCHAR2"})
# The collations that compare, sort and count text by its code points, as DuckDB does: none ('') and 'utf8', which is
# 'bin' (https://docs.snowflake.com/en/sql-reference/collation)
_EXACT_COLLATIONS = frozenset({"", "utf8", "bin"})
# An offset after a text timestamp's time, as Snowflake reads it, e.g. 10:00+02:00, 10:00:00.5 -0500, 10:00:00Z,
# 04:01:07 PM +0200 or Mon Jul 08 18:09:51 +0000 2013; without a backslash, which a Snowflake literal escapes
_TEXT_OFFSET = "[0-9]:[0-9]{2}(:[0-9]{2}([.][0-9]+)?)?( *[AaPp][Mm])? *([+-][0-9:]+( +[0-9]{4})?|[Zz])$"
# A column's name, also qualified with its table's, not an expression
_COLUMN_PATH = re.compile(r'(?:[^\W\d][\w$]*|"(?:[^"]|"")+")(?:\s*\.\s*(?:[^\W\d][\w$]*|"(?:[^"]|"")+"))*')
# A name as Snowflake stores one written without quotes: in upper case
_PLAIN_STORED_NAME = re.compile(r"[A-Z_][A-Z0-9_]*")


def _snowflake_quote(text: str) -> str:
    # A backslash starts an escape sequence in a Snowflake string literal
    return "'" + text.replace("\\", "\\\\").replace("'", "''") + "'"


def snowflake_literal(value: object) -> str:
    r"""Return `value` as a Snowflake SQL literal.

    Strings are single-quoted with quotes doubled and backslashes escaped (a backslash starts an escape sequence in
    Snowflake), and infinite or NaN floats are cast from the strings Snowflake reads them from. For example, `a\b`
    becomes `'a\\b'` and `-inf` becomes `CAST('-inf' AS FLOAT)`.
    """
    if isinstance(value, float) and not math.isfinite(value):
        return f"CAST('{'NaN' if math.isnan(value) else ('inf' if value > 0 else '-inf')}' AS FLOAT)"
    return literal_with(value, _snowflake_quote, "FLOAT")


def _stored_parts(name: str, fold: Callable[[str], str] = str.upper) -> list[str]:
    """Return the parts of a dotted name as Snowflake stores them: a plain part upper-cased, a quoted one as written.

    Or with another `fold` as another database does (`str.lower`: Redshift).

    Raises:
        ValueError: If `name` isn't a valid dotted name.

    """
    parts = split_table_name(name)
    quoted: list[bool] = []
    current = False
    for piece in _NAME_TOKEN.findall(name):
        if piece == ".":
            quoted.append(current)
            current = False
        elif piece[0] in '"`':
            current = True
    quoted.append(current)
    return [part if is_quoted else fold(part) for part, is_quoted in zip(parts, quoted, strict=True)]


def _named_schema(pattern: str) -> str | None:
    """Return the schema a glob of `schema.table` names, None if it has none, a glob, or another dot (of either name).

    >>> _named_schema("sales.*"), _named_schema("*"), _named_schema("sales_*.orders"), _named_schema("a.b.*")
    ('sales', None, None, None)
    """
    schema, _, name = pattern.partition(".")
    return schema if schema and name and "." not in name and not re.search(r"[*?\[]", schema) else None


def _double_quoted(name: str) -> str:
    """Return `name` with each backtick-quoted part double-quoted, as Snowflake reads no backticks: `a`.b as "a".b."""
    if "`" not in name:
        return name
    return "".join(
        quote_identifier(piece[1:-1].replace("``", "`")) if piece.startswith("`") and piece.endswith("`") else piece
        for piece in _NAME_TOKEN.findall(name)
    )


def _is_table_not_found(error: duckdb.Error) -> bool:
    """Return whether `error` is Snowflake's for a table that doesn't exist (or that the role can't see).

    Told also by the exception's type, as in `BigQueryBackend`: an error that may repeat a value of the data (e.g. a
    ConversionException) isn't one (https://github.com/ottogroup/koality/issues/226).
    """
    if not (isinstance(error, duckdb.BinderException | duckdb.IOException) or type(error) is duckdb.Error):
        return False
    return _TABLE_NOT_FOUND.search(str(error)) is not None


# The strptime directives a date filter's `format` may have at Snowflake and Redshift, as their format elements
# (https://github.com/ottogroup/koality/issues/686)
# Not %y: Snowflake and Redshift read 69 as 2069, DuckDB as 1969
_DATE_ELEMENTS = {"Y": "YYYY", "m": "MM", "b": "MON", "d": "DD", "H": "HH24", "M": "MI", "S": "SS"}
_FORMAT_ELEMENTS = {"snowflake": {**_DATE_ELEMENTS, "f": "FF"}, "redshift": {**_DATE_ELEMENTS, "f": "US"}}


def datetime_format(date_format: str, database: str) -> str:
    """Return the strptime format `date_format` (a date filter's) in the format elements of `database`.

    `database` is "snowflake" or "redshift"; a letter outside a directive is double-quoted, as both read it so.

    Raises:
        KoalityError: If `date_format` has a directive without an element there (e.g. %j), or a double quote.

    Examples:
        >>> datetime_format("%Y%m%d", "snowflake")
        'YYYYMMDD'
        >>> datetime_format("%d.%m.%YT%H", "redshift")
        'DD.MM.YYYY"T"HH24'

    """
    elements = _FORMAT_ELEMENTS[database]
    parts, index = [], 0
    while index < len(date_format):
        char = date_format[index]
        if char == "%" and index + 1 < len(date_format):
            directive = date_format[index + 1]
            if directive == "%":
                parts.append("%")
            elif directive in elements:
                parts.append(elements[directive])
            else:
                msg = (
                    f"The date filter's format {date_format!r} has %{directive}, which koality can't write for "
                    f"{database.capitalize()}: use {', '.join(f'%{key}' for key in elements)} and other characters"
                )
                raise KoalityError(msg)
            index += 2
            continue
        if char == '"':
            msg = (
                f"The date filter's format {date_format!r} has a double quote, which koality can't write for "
                f"{database.capitalize()}"
            )
            raise KoalityError(msg)
        parts.append(f'"{char}"' if char.isalpha() else char)
        index += 1
    return "".join(parts)


class SnowflakeBackend(Backend):
    """Runs SQL in Snowflake itself, through the extension's `snowflake_query` passthrough.

    The extension's attached catalog is read-only, and its scans fetch a whole table unless it's attached with
    `enable_pushdown true` (and even then only simple filters reach Snowflake), so koality sends its queries to
    Snowflake instead: only the rows and columns the checks need are fetched, `aggregate_at_source` computes in
    Snowflake, and `result_table` and `keys_table` are written there. `snowflake_query` takes the name of a Snowflake
    secret, not the attached database, so the database must be attached with `SECRET` (see `secret`).

    `table` and `result_table` are passed to Snowflake as written (`table`, `schema.table` or
    `database.schema.table`, resolved in the secret's database and schema), so a plain name is upper-cased by
    Snowflake and a double-quoted one keeps its case; filter values are written as Snowflake literals.
    """

    type: ClassVar[str] = "snowflake"
    # The DuckDB TEMP table a statement's result is held in (see `query`)
    RESULT_TABLE: ClassVar[str] = "koality_snowflake_result"
    #: Rows per INSERT; Snowflake takes at most 16,384 rows in one VALUES clause
    INSERT_BATCH_SIZE: ClassVar[int] = 1_000
    # A constant with an exponent (1e0) is a fixed-point NUMBER in Snowflake, which divides and averages to 6 decimals;
    # DOUBLE is a synonym of FLOAT (https://github.com/ottogroup/koality/issues/752)
    float_one = "CAST(1 AS DOUBLE)"
    float_zero = "CAST(0 AS DOUBLE)"
    # A backslash escapes a quote in a single-quoted text ('it\'s'), as Snowflake reads a user's SQL (`sql_lexer`,
    # https://github.com/ottogroup/koality/issues/932)
    backslash_escapes = True
    # Numbers are divided to 6 decimals
    computes_otherwise = re.compile(r"/")
    # An array's first element is its 0th
    counts_elements_from_zero = True
    #: Seconds after which a failed lookup of a table's column types is tried again
    TYPES_RETRY_DELAY: ClassVar[float] = 60.0
    # The table it writes SQL on, see `for_table`
    _table: str | None = None

    def __init__(
        self,
        duckdb_client: duckdb.DuckDBPyConnection,
        database_accessor: str,
        database_provider: DatabaseProvider | None,
        *,
        owns_connection: bool = False,
    ) -> None:
        """Bind the backend as `Backend` does, with no column types looked up yet (see `_types_of`)."""
        super().__init__(duckdb_client, database_accessor, database_provider, owns_connection=owns_connection)
        self._types: dict[str, dict[str, str]] = {}
        # Of each table in `_types`, its lower-cased columns with a collation (`_collated_columns`), None if not known
        self._collated: dict[str, set[str] | None] = {}
        # The tables whose types couldn't be looked up, with the time (`time.monotonic`)
        self._failed: dict[str, float] = {}
        # The expressions warned about in `date_column`, by table
        self._warned: set[tuple[str, str]] = set()

    def for_table(self, table: str | None) -> "SnowflakeBackend":
        """Return this backend as it writes SQL on `table`, by its columns' types (`date_column`, `regex_match`).

        And by their collations (`compares_text_exactly`). Both are looked up when one of them needs them, once per
        table (`_types_of`).
        """
        dialect = copy.copy(self)
        dialect._table = table  # noqa: SLF001
        return dialect

    @property
    def compares_text_exactly(self) -> bool:  # ty: ignore[incompatible-property-override]
        """Whether text is compared with a literal exactly, as in DuckDB: not on a table with a collated column.

        A column's collation (e.g. `en-ci`, also from the table's, schema's, database's or account's
        `DEFAULT_DDL_COLLATION`) compares, groups and counts text by it, `'OK' = 'ok'`
        (https://docs.snowflake.com/en/sql-reference/collation), as SQL Server's does: a check with a text value or
        counting distinct values (`counts_distinct_exactly`) on a table (`for_table`) with such a column, or whose
        collations can't be looked up (`_collated_columns`), isn't computed at the source
        (https://github.com/ottogroup/koality/issues/963). Looked up only when asked.
        """
        if self._table is None:
            return True
        collated = self._collated_columns(self._table)
        return collated is not None and not collated

    @property
    def counts_distinct_exactly(self) -> bool:  # ty: ignore[incompatible-property-override]
        """Whether distinct text values are told apart exactly, as in DuckDB: as `compares_text_exactly`."""
        return self.compares_text_exactly

    def collates(self, expression: str) -> bool:
        """Return whether `expression` may read a collated column of the table (`for_table`), computed by its collation.

        As BigQuery's (`BigQueryBackend.collates`): by its columns DuckDB reads (`referenced_names`), all of them the
        table's (not e.g. `day` of `DATEDIFF(day, d, e)`), or if the collations can't be looked up
        (`_collated_columns`), an expression reading any column (https://github.com/ottogroup/koality/issues/966).
        """
        if self._table is None or self.compares_text_exactly:
            return False
        if (kinds := self._column_kinds(self._table)) is None:
            return super().collates(expression)
        read = referenced_names(expression)
        if read is None or not read <= kinds.keys():
            return False
        collated = self._collated_columns(self._table)
        return bool(read) if collated is None else bool(read & collated)

    @property
    def secret(self) -> str:
        """Return the name of the secret the database was attached with (`ATTACH '' AS sf (TYPE snowflake, SECRET s)`).

        Raises:
            DatabaseError: If it was attached without one (e.g. with a connection string).

        """
        options = self.database_provider.options if self.database_provider is not None else None
        if isinstance(options, Mapping):
            for name, value in options.items():
                if str(name).lower() == "secret" and value:
                    return str(value)
        msg = (
            f"Snowflake database {self.database_accessor!r} must be attached with a secret, e.g. ATTACH '' AS "
            f"{self.database_accessor} (TYPE snowflake, SECRET my_secret, READ_ONLY): koality runs its queries through "
            "snowflake_query, which takes the secret's name"
        )
        raise DatabaseError(msg)

    def table_ref(self, table: str) -> str:
        """Return `table` as written (a backtick-quoted part double-quoted): Snowflake upper-cases its plain parts."""
        return _double_quoted(table.strip())

    def column(self, column: str) -> str:
        """Return a configured column with each Snowflake reserved keyword part quoted upper-cased, e.g. info."GROUP".

        Snowflake folds a plain name to upper case, so a keyword is quoted as it's stored; other names, also quoted
        ones (whose case Snowflake keeps), stay as written.
        """
        return quote_reserved(_double_quoted(column), _RESERVED_KEYWORDS, lambda part: quote_identifier(part.upper()))

    def format_filter_value(self, value: object, operator: str) -> str:
        """Format a filter value as a Snowflake literal; LIKE has no default escape character, as in DuckDB."""
        return format_filter_value(value, operator, literal=snowflake_literal)

    @property
    def sql_lexer(self) -> str:
        """Return "snowflake": texts with backslash escapes and doubled quotes, `$$...$$`, `//` comments."""
        return "snowflake"

    def date_column(self, column: str, date_format: str | None = None) -> str:
        """Return `column` converted to a date, as Snowflake's SQL writes `SqlDialect.date_column`.

        An epoch's day in UTC, as in koality's DuckDB session. The day of a `TIMESTAMP_LTZ` or `TIMESTAMP_TZ` column of
        the table (`for_table`) in the DuckDB session's time zone (UTC unless `database_setup` sets another), in which
        DuckDB filters the fetched rows again: Snowflake would take it in its own session's `TIMEZONE` or the value's
        offset (https://docs.snowflake.com/en/sql-reference/data-types-datetime), so select other rows
        (https://github.com/ottogroup/koality/issues/574). Only of these types: CONVERT_TIMEZONE with two arguments
        reads a `TIMESTAMP_NTZ` or a `DATE` in the session's time zone, which would shift it
        (https://docs.snowflake.com/en/sql-reference/functions/convert_timezone). An expression's type isn't known,
        so one of such a column stays as it is (logged).
        """
        if date_format is None:
            if self._column_type(column) in _ZONED_TYPES:
                return self._day_in(column, self._duckdb_time_zone())
            self._warn_of_zoned_expression(column)
            return super().date_column(column)
        if (scale := EPOCH_FORMATS.get(date_format)) is not None:
            # Floored, as DuckDB reads a fraction: a cast to a NUMBER would round to the next day
            return f"CAST(TO_TIMESTAMP_NTZ(CAST(FLOOR({column}) AS NUMBER(38, 0)), {3 if scale > 1 else 0}) AS DATE)"
        elements = self.format_filter_value(datetime_format(date_format, "snowflake"), "=")
        return f"CAST(TO_TIMESTAMP_NTZ(TO_VARCHAR({column}), {elements}) AS DATE)"

    def _duckdb_time_zone(self) -> str:
        """Return the DuckDB session's time zone, UTC unless e.g. `database_setup` sets another."""
        return self.duckdb_client.execute("SELECT current_setting('TimeZone')").fetchall()[0][0]

    @staticmethod
    def _day_in(column: str, zone: str) -> str:
        """Return the day of the timestamp with a time zone `column` in `zone`."""
        return f"CAST(CONVERT_TIMEZONE({snowflake_literal(zone)}, {column}) AS DATE)"

    def through_day(self, column: str, day: str, time_zone: str | None = None) -> str:
        """Return whether `column` is on or before `day`, a `TIMESTAMP_LTZ` or `TIMESTAMP_TZ` column by its UTC day.

        Not the DuckDB session's (as `date_column`), as `SqlDialect.through_day` cuts them.
        """
        if self._column_type(column) in _ZONED_TYPES:
            return f"{self._day_in(column, 'UTC')} <= {self.date_literal(day)}"
        return super().through_day(column, day, time_zone)

    def regex_match(self, value: str, pattern: str) -> str | None:
        """Return a match anywhere in `value`, as DuckDB's `regexp_matches` (Snowflake's REGEXP_LIKE matches whole).

        None for anything but a text column of the table (`for_table`): Snowflake coerces e.g. a DATE or NUMBER to text
        by the session's output formats (https://docs.snowflake.com/en/sql-reference/data-type-conversion), where
        DuckDB, which then matches the fetched rows, raises an error (https://github.com/ottogroup/koality/issues/615).

        On a table with a collated column (`compares_text_exactly`), of `value` without a collation: a function that
        doesn't support one, as the regular expressions, raises an error on it
        (https://docs.snowflake.com/en/sql-reference/collation).
        """
        if self._table is not None and self._column_type(value) != "TEXT":
            return None
        if not self.compares_text_exactly:
            value = f"COLLATE({value}, '')"
        return f"REGEXP_INSTR({value}, {pattern}) > 0"

    # Snowflake's TRY_CAST parses text otherwise than DuckDB's, so a check with a `cast` isn't computed at the source;
    # only a FreshnessCheck's latest value is (https://github.com/ottogroup/koality/issues/455)
    casts_like_duckdb = False

    def try_cast(self, value: str, type_: str) -> str:
        """Return Snowflake's TRY_CAST of the text `value` to the DuckDB type `type_`, as Snowflake names it.

        Snowflake's TRY_CAST takes only text: a column of another type is Snowflake's error, not converted through a
        text whose format depends on the session (and would drop a TIMESTAMP_TZ's offset). TIMESTAMP_NTZ for a
        TIMESTAMP; others (e.g. DATE, DECIMAL(18, 2)) as written, which Snowflake names alike.

        A TIMESTAMPTZ as the TIMESTAMP_NTZ of its instant in UTC, as koality reads a timestamp without a time zone: a
        TIMESTAMP_TZ gives a text without an offset the session's (by default America/Los_Angeles's,
        https://docs.snowflake.com/en/sql-reference/data-types-datetime), which is the DuckDB session's in DuckDB (UTC
        unless `database_setup` sets another), and takes the day of one with an offset in that (https://github.com/ottogroup/koality/issues/830).
        """
        try:
            duckdb_type = duckdb.sqltype(type_).id
        except duckdb.Error:
            duckdb_type = ""
        if duckdb_type in ("timestamp with time zone", "timestamptz_ns"):
            local = f"TRY_CAST({value} AS TIMESTAMP_NTZ)"
            if (zone := self._duckdb_time_zone()) not in ("UTC", "Etc/UTC"):
                local = f"CONVERT_TIMEZONE({snowflake_literal(zone)}, 'UTC', {local})"
            return (
                # Without a collation, which Snowflake's regular expressions don't take
                f"CASE WHEN REGEXP_INSTR(TRIM(COLLATE({value}, '')), {snowflake_literal(_TEXT_OFFSET)}) > 0 "
                f"THEN CAST(CONVERT_TIMEZONE('UTC', TRY_CAST({value} AS TIMESTAMP_TZ)) AS TIMESTAMP_NTZ) "
                f"ELSE {local} END"
            )
        if duckdb_type in ("timestamp", "timestamp_s", "timestamp_ms", "timestamp_ns"):
            type_ = "TIMESTAMP_NTZ"
        return f"TRY_CAST({value} AS {type_})"

    def magnitude(self, value: str) -> str:
        """Return the absolute value of the number `value` as a FLOAT, also of an exact one; NULL if it isn't one.

        Through its text: Snowflake's TRY_CAST takes only text.
        """
        return f"ABS(TRY_CAST(TO_VARCHAR({value}) AS FLOAT))"

    def row_value(self, columns: list[str]) -> None:  # noqa: ARG002
        """Return None: a composite key's duplicates are counted on fetched rows, by DuckDB's typed values.

        Snowflake's text of a value (TO_VARCHAR) drops digits by default, e.g. a timestamp's beyond milliseconds, and a
        hash of the values may collide (https://github.com/ottogroup/koality/issues/753).
        """
        return

    def filter_at_source(self, config: Mapping[str, Any], table: str | None = None) -> FilterAtSource:
        """Return how Snowflake applies the filter `config` (see `SqlDialect.filter_at_source`).

        A text filter that selects fewer rows under a case-insensitive collation (`!=`, `NOT IN`, `NOT LIKE`, `<`,
        `<=`, `>`, `>=`, e.g. `!= 'ok'` drops 'OK' under `en-ci`) is "none" unless the columns it references are known
        not to be text (`_column_kinds`): an account, database, schema or table may set a collation, so such a filter is
        applied as SQL Server's are (https://github.com/ottogroup/koality/issues/756). So is a filter whose column has a
        comparison of its own (`status != 'ok'`), which DuckDB can run, as it may compare text
        (https://github.com/ottogroup/koality/issues/871). `=`, `IN` and `LIKE` select DuckDB's rows and maybe more
        there: "wider", so a check with one isn't computed at the source, unless the columns it references are known
        to have no collation (`_collated_columns`, https://github.com/ottogroup/koality/issues/963).

        By the columns it references, not by the other columns of the table `for_table` returned this backend for.
        """
        if self._table is not None:
            plain = copy.copy(self)
            plain._table = None  # noqa: SLF001
            return plain.filter_at_source(config, table)
        at_source = super().filter_at_source(config, table)
        column = config.get("column")
        text = compares_text(config)
        collated = text and config.get("operator", "=") not in ("=", "IN", "LIKE")
        compared = isinstance(column, str) and has_comparison(column) and is_duckdb_sql(column)
        if at_source != "exact" or not (text or compared):
            return at_source
        kinds = None if table is None or not isinstance(column, str) else self._column_kinds(table)
        names = column_names(str(column))
        if collated or compared:
            referenced = set().union(*(kinds[name] for name in names if name in kinds)) if kinds is not None else set()
            return "exact" if referenced and "TEXT" not in referenced and "collate" not in names else "none"
        # By a collation, `=`, `IN` and `LIKE` select DuckDB's rows and maybe more ('OK' for 'ok')
        collations = None if kinds is None or table is None else self._collated_columns(table)
        known = names & kinds.keys() if kinds is not None else set()
        exact = collations is not None and known and not known & collations and "collate" not in names
        return "exact" if exact else "wider"

    def _column_kinds(self, table: str) -> dict[str, set[str]] | None:
        """Return `table`'s lower-cased columns with their `column_types`; None if they can't be read (`_types_of`).

        A set, for columns whose names differ only in case (`STATUS` and `"status"`).
        """
        if (types := self._types_of(table)) is None:
            return None
        kinds: dict[str, set[str]] = {}
        for name, type_ in types.items():
            kinds.setdefault(name.lower(), set()).add(type_)
        return kinds

    def _column_type(self, column: str) -> str | None:
        """Return the type of the table's (`for_table`) `column`, None if it isn't one or its type isn't known."""
        if self._table is None or not _COLUMN_PATH.fullmatch(column):
            return None
        return (self._types_of(self._table) or {}).get(_stored_parts(column)[-1])

    def _warn_of_zoned_expression(self, column: str) -> None:
        """Log, once, that the day of `column`, if an expression of a `_ZONED_TYPES` column, may differ."""
        if self._table is None or (self._table, column) in self._warned or _COLUMN_PATH.fullmatch(column):
            return
        kinds = self._column_kinds(self._table) or {}
        if any(kinds.get(name, set()) & _ZONED_TYPES for name in column_names(column)):
            self._warned.add((self._table, column))
            log.warning(
                "Snowflake takes the day of %s of %s, an expression of a TIMESTAMP_LTZ or TIMESTAMP_TZ column, in the "
                "session's TIMEZONE or the value's offset, not in DuckDB's time zone: filter on the column itself",
                column,
                self._table,
            )

    def _collated_columns(self, table: str) -> set[str] | None:
        """Return `table`'s lower-cased columns with a collation (see `_described`); None if it isn't known."""
        if self._types_of(table) is None:
            return None
        return self._collated.get(table)

    def _types_of(self, table: str) -> dict[str, str] | None:
        """Return `table`'s column types, as `column_types` names them, looked up once; None if they can't be read.

        From DESCRIBE TABLE, which also tells their collations (`_described`): one query per table and run. If it fails,
        from INFORMATION_SCHEMA (`column_types`), which doesn't tell them, so they're not known (logged). They're then
        looked up again only after `TYPES_RETRY_DELAY`, not for every check, but for later queries: the connection may
        have been lost, or the table created before the executor's next run.
        """
        failed = self._failed.get(table)
        if failed is not None and time.monotonic() - failed < self.TYPES_RETRY_DELAY:
            return None
        if table not in self._types:
            try:
                self._types[table], self._collated[table] = self._described(table)
            except duckdb.InterruptException:
                raise
            except (duckdb.Error, DatabaseError) as e:
                # Its text, not the error, whose traceback would keep this frame (https://github.com/ottogroup/koality/issues/943)
                described = self.masked(e)
            else:
                return self._types[table]
            try:
                types = self.column_types(table)
            except duckdb.InterruptException:
                raise
            except (duckdb.Error, DatabaseError) as e:
                self._failed[table] = time.monotonic()
                # Also of a table not found, which its fetch may find, e.g. in another schema of the SEARCH_PATH
                log.warning(
                    "Could not look up the column types of %s in Snowflake; its text filters with !=, NOT IN, "
                    "NOT LIKE, <, <=, > or >= and its RegexMatchChecks are applied in DuckDB only, as are its checks "
                    "with a text filter or value or counting distinct values, and the day of a TIMESTAMP_LTZ or "
                    "TIMESTAMP_TZ column is Snowflake's, which may not be DuckDB's: %s",
                    table,
                    self.masked(e),
                )
                return None
            log.warning(
                "Could not look up the collations of %s in Snowflake (DESCRIBE TABLE); its checks with a text filter "
                "or value or counting distinct values are computed in DuckDB: %s",
                table,
                described,
            )
            self._types[table], self._collated[table] = types, None
        return self._types[table]

    def _described(self, table: str) -> tuple[dict[str, str], set[str]]:
        """Return `table`'s columns with their types, as `column_types` names them, and its collated columns.

        From DESCRIBE TABLE, whose `type` includes a column's collation, e.g. `VARCHAR(16777216) COLLATE 'en-ci'`
        (https://docs.snowflake.com/en/sql-reference/sql/desc-table); also one set by a default collation
        (`DEFAULT_DDL_COLLATION`) when the column was added. INFORMATION_SCHEMA.COLUMNS' `collation_name` is "Not
        applicable for Snowflake" (https://docs.snowflake.com/en/sql-reference/info-schema/columns). The collated
        columns are the lower-cased names of those with a collation other than none and `utf8` (`_EXACT_COLLATIONS`):
        e.g. `en-ci`, `en-ai`, `utf8-upper` or `utf8-rtrim` compare text otherwise than DuckDB.
        """
        relation = self.query(f"DESCRIBE TABLE {self.table_ref(table)}")
        columns = [str(column).lower() for column in relation.columns]
        if "name" not in columns or "type" not in columns:
            msg = f"DESCRIBE TABLE {table} has no columns name and type, but {columns}"
            raise DatabaseError(msg)
        name_at, type_at = columns.index("name"), columns.index("type")
        types: dict[str, str] = {}
        collated: set[str] = set()
        for row in relation.fetchall():
            name, described = str(row[name_at]), str(row[type_at])
            match = _DESCRIBED_TYPE.match(described)
            type_ = match[1].upper() if match else described
            collation = match[2] if match else None
            types[name] = "TEXT" if type_ in _TEXT_TYPES or collation is not None else type_
            if collation is not None and collation.replace("''", "'").lower() not in _EXACT_COLLATIONS:
                collated.add(name.lower())
        if not types:
            msg = f"Table {table!r} not found in Snowflake"
            raise DatabaseError(msg)
        return types, collated

    def query(self, sql: str) -> duckdb.DuckDBPyRelation:
        """Run `sql` in Snowflake through `snowflake_query`, once, and return its result.

        The result is held in a DuckDB TEMP table (`RESULT_TABLE`), which the relation reads: using the relation
        doesn't run the statement again (`snowflake_query` runs a write when the query is bound). The next statement
        replaces the table, so use a statement's relation before the next one (as koality does).
        """
        statement = f"SELECT * FROM snowflake_query({sql_literal(sql)}, {sql_literal(self.secret)})"  # noqa: S608
        self.duckdb_client.execute(f"CREATE OR REPLACE TEMP TABLE {self.RESULT_TABLE} AS {statement}")
        return self.duckdb_client.query(f'SELECT * FROM "temp".main.{self.RESULT_TABLE}')  # noqa: S608

    def plan(self, sql: str) -> str:
        """Return Snowflake's plan of `sql` (`EXPLAIN USING TEXT`), which compiles it without running it.

        Through `snowflake_query`, as `query` sends `sql`; an invalid one (e.g. a missing column) raises an error, so
        that `koality validate --connect` and `koality explain --connect` bind the queries a run sends
        (https://github.com/ottogroup/koality/issues/650).
        """
        return "\n".join(str(row[0]) for row in self.query(f"EXPLAIN USING TEXT {sql}").fetchall())

    def stored_name(self, table: str) -> tuple[str, ...]:
        """Return the parts of `table` as Snowflake stores them: a plain one in upper case, a quoted one as written."""
        return tuple(_stored_parts(table))

    def tables(self, patterns: Sequence[str] = ()) -> list[str]:
        """Return the tables the role may see in the session's database, the secret's, as `schema.table`.

        From INFORMATION_SCHEMA.TABLES, whose `BASE TABLE`s aren't views, external or temporary tables
        (https://docs.snowflake.com/en/sql-reference/info-schema/tables,
        https://github.com/ottogroup/koality/issues/761). If all `patterns` name their schema (`sales.*`), only those
        schemas', in any case: Snowflake refuses a query of INFORMATION_SCHEMA that would return too much. A name
        Snowflake wouldn't resolve unquoted (a lower-case one, or a keyword) is quoted.
        """
        schemas = [_named_schema(pattern) for pattern in patterns]
        condition = ""
        if schemas and None not in schemas:
            # The column without a function around it, for Snowflake to look the schemas up by; an _ in a name, which
            # ILIKE takes for any character, may list another schema's too
            names = " OR ".join(f"table_schema ILIKE {snowflake_literal(schema)}" for schema in dict.fromkeys(schemas))
            condition = f" AND ({names})"
        rows = self.query(
            "SELECT table_schema, table_name FROM INFORMATION_SCHEMA.TABLES "  # noqa: S608
            f"WHERE table_type = 'BASE TABLE'{condition} ORDER BY table_schema, table_name",
        ).fetchall()
        return [
            ".".join(
                part
                if _PLAIN_STORED_NAME.fullmatch(part) and part.lower() not in _RESERVED_KEYWORDS
                else quote_identifier(part)
                for part in row
            )
            for row in rows
        ]

    def columns(self, table: str) -> list[str]:
        """Return the column names of `table` from INFORMATION_SCHEMA, as `column_types` finds them."""
        return list(self.column_types(table))

    def column_types(self, table: str) -> dict[str, str]:
        """Return the columns of `table` with Snowflake's names of their types, from its database's INFORMATION_SCHEMA.

        The types are INFORMATION_SCHEMA.COLUMNS' `data_type`, e.g. `NUMBER`, `TEXT`, `TIMESTAMP_NTZ` or `VARIANT`
        (without precision or length). A table without a schema is looked up in the session's current schema.
        """
        try:
            parts = _stored_parts(table)
        except ValueError:
            parts = []
        if not 1 <= len(parts) <= _MAX_NAME_PARTS:
            msg = f"Snowflake table {table!r} must be written as table, schema.table or database.schema.table"
            raise DatabaseError(msg)
        *qualifier, name = parts
        information_schema = "INFORMATION_SCHEMA.COLUMNS"
        if len(qualifier) == _MAX_NAME_PARTS - 1:
            information_schema = f"{quote_identifier(qualifier[0])}.{information_schema}"
        schema = snowflake_literal(qualifier[-1]) if qualifier else "CURRENT_SCHEMA()"
        rows = self.query(
            f"SELECT column_name, data_type FROM {information_schema} "  # noqa: S608
            f"WHERE table_schema = {schema} AND table_name = {snowflake_literal(name)} ORDER BY ordinal_position",
        ).fetchall()
        if not rows:
            msg = f"Table {table!r} not found in Snowflake"
            raise DatabaseError(msg)
        return dict(rows)

    def read_results(
        self,
        result_table: str,
        identifier_column: str,
        metric_names: list[str],
        dates: tuple[dt.date, dt.date],
        *,
        result_keys: Iterable[ResultKey] | None = None,
    ) -> list[dict]:
        """Read `result_table` through Snowflake, as `write_results` writes it; see `Backend.read_results`."""
        selected = ", ".join(
            f"{quote_identifier(identifier_column)} AS IDENTIFIER" if name == "IDENTIFIER" else quote_identifier(name)
            for name in HISTORY_COLUMNS
        )
        metrics = ", ".join(snowflake_literal(name) for name in metric_names)
        keys = result_key_conditions(
            result_keys,
            {"TABLE": '"TABLE"', "COLUMN": '"COLUMN"', "IDENTIFIER": quote_identifier(identifier_column)},
            snowflake_literal,
        )
        sql = (
            f"SELECT {selected} FROM {self.table_ref(result_table)} "  # noqa: S608
            f'WHERE "DATE" >= {self.date_literal(dates[0].isoformat())} '
            f'AND "DATE" < {self.date_literal(dates[1].isoformat())} '
            f"""AND "METRIC_NAME" IN ({metrics}){keys} AND "RESULT" <> 'ERROR' AND "VALUE" IS NOT NULL"""
        )
        try:
            # INSERT_TIMESTAMP without Python's time zones (https://github.com/ottogroup/koality/issues/724)
            rows = fetch_rows(self.query(sql))
        except duckdb.Error as e:
            if _is_table_not_found(e):
                # No run has written results yet, or the role may not read them: Snowflake doesn't tell which
                log.warning(
                    "Snowflake didn't find %s, or the role may not read it: adaptive thresholds have no history (%s)",
                    result_table,
                    self.masked(e),
                )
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
        """Read the latest row per key of `table` through Snowflake; see `Backend.read_latest`."""
        identifier = quote_identifier(identifier_column)
        names = [*LATEST_KEY_COLUMNS, *columns, "INSERT_TIMESTAMP"]
        selected = {
            quote_identifier(name): identifier if name == "IDENTIFIER" else quote_identifier(name) for name in names
        }
        conditions = f'"METRIC_NAME" IN ({", ".join(snowflake_literal(name) for name in metric_names)})'
        if len(set(tables)) <= MAX_FILTERED_TABLES:
            conditions += f' AND "TABLE" IN ({", ".join(snowflake_literal(name) for name in sorted(set(tables)))})'
        partition = ['"METRIC_NAME"', '"TABLE"', '"COLUMN"', identifier]
        sql = latest_rows_sql(selected, self.table_ref(table), conditions, '"INSERT_TIMESTAMP"', partition)
        if not metric_names or not tables:
            return []
        try:
            rows = self.query(sql).fetchall()
        except duckdb.Error as e:
            if _is_table_not_found(e):
                # No run has written to it yet, or the role may not read it: Snowflake doesn't tell which
                log.warning(
                    "Snowflake didn't find %s, or the role may not read it: no latest results (%s)",
                    table,
                    self.masked(e),
                )
                return []
            msg = f"Could not read the latest results from {table}"
            raise DatabaseError(msg) from e
        return [dict(zip(names, row, strict=True)) for row in rows]

    #: Snowflake's names of the generic column types (see `result_columns`)
    TYPE_NAMES: ClassVar[dict[str, str]] = {
        "date": "DATE",
        "text": "VARCHAR",
        "float": "FLOAT",
        "timestamp": "TIMESTAMP_NTZ",
    }

    def write_results(self, result_table: str, rows: list[dict], identifier_column: str, now: dt.datetime) -> str:
        """Append `rows` to `result_table` through Snowflake, with values as escaped Snowflake literals."""
        return self._append(result_table, rows, result_columns(identifier_column, self.TYPE_NAMES), now)

    def write_keys(self, keys_table: str, rows: Sequence[dict], identifier_column: str, now: dt.datetime) -> str:
        """Append failing rows' keys to `keys_table` through Snowflake, as `write_results` does."""
        return self._append(keys_table, rows, keys_columns(identifier_column, self.TYPE_NAMES), now)

    def _append(self, table: str, rows: Sequence[dict], columns: dict[str, str], now: dt.datetime) -> str:
        """Append `rows` (their values of `columns`, `now` as INSERT_TIMESTAMP) to `table`, creating it if needed.

        In batches of `INSERT_BATCH_SIZE` rows. Each is inserted first, and the table created only if Snowflake
        doesn't find it, so a role that may only insert into an existing table needs no privilege to create one.
        """
        target = self.table_ref(table)
        column_definitions = ", ".join(f"{quote_identifier(name)} {type_}" for name, type_ in columns.items())
        column_list = ", ".join(quote_identifier(name) for name in columns)
        # Stored as naive UTC
        insert_timestamp = now.astimezone(dt.UTC).replace(tzinfo=None) if now.tzinfo else now
        for start in range(0, len(rows), self.INSERT_BATCH_SIZE):
            values = ", ".join(
                "("
                + ", ".join(
                    snowflake_literal(str(insert_timestamp) if name == "INSERT_TIMESTAMP" else row.get(name))
                    for name in columns
                )
                + ")"
                for row in rows[start : start + self.INSERT_BATCH_SIZE]
            )
            insert = f"INSERT INTO {target} ({column_list}) VALUES {values}"  # noqa: S608
            try:
                self.query(insert)
            except duckdb.Error as e:
                if not _is_table_not_found(e):
                    msg = f"Could not insert rows into table {table}"
                    raise DatabaseError(msg) from e
                try:
                    self.query(f"CREATE TABLE IF NOT EXISTS {target} ({column_definitions})")
                except duckdb.Error as create_error:
                    msg = f"Could not create table {table}, which inserting rows didn't find ({e})"
                    raise DatabaseError(msg) from create_error
                try:
                    self.query(insert)
                except duckdb.Error as insert_error:
                    msg = f"Could not insert rows into table {table}"
                    raise DatabaseError(msg) from insert_error
        return target
