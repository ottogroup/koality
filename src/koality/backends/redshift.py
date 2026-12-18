# Copyright (c) 2026 koality maintainers
"""Amazon Redshift, through AWS's DuckDB `redshift` extension (https://github.com/ottogroup/koality/issues/567).

Not tested against Redshift yet: there's no Redshift emulator, and the opt-in live tests
(`tests/live_redshift/test_redshift_live.py`) need an AWS account with a Redshift workgroup or cluster.
"""

import datetime as dt
import logging
import math
import re
from collections.abc import Iterable, Sequence
from typing import ClassVar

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
from koality.backends.snowflake import _double_quoted, _stored_parts, datetime_format
from koality.exceptions import DatabaseError
from koality.utils import (
    EPOCH_FORMATS,
    fetch_rows,
    format_filter_value,
    literal_with,
    quote_identifier,
    quote_reserved,
    sql_literal,
)

log = logging.getLogger(__name__)

# Redshift's reserved words, which a column can be named like only in double quotes
# (https://docs.aws.amazon.com/redshift/latest/dg/r_pg_keywords.html)
_RESERVED_KEYWORDS = frozenset(
    [
        "aes128",
        "aes256",
        "all",
        "allowoverwrite",
        "analyse",
        "analyze",
        "and",
        "any",
        "array",
        "as",
        "asc",
        "authorization",
        "az64",
        "backup",
        "between",
        "binary",
        "blanksasnull",
        "both",
        "bytedict",
        "bzip2",
        "case",
        "cast",
        "check",
        "collate",
        "column",
        "constraint",
        "create",
        "credentials",
        "cross",
        "current_date",
        "current_time",
        "current_timestamp",
        "current_user",
        "current_user_id",
        "default",
        "deferrable",
        "deflate",
        "defrag",
        "delta",
        "delta32k",
        "desc",
        "disable",
        "distinct",
        "do",
        "else",
        "emptyasnull",
        "enable",
        "encode",
        "encrypt",
        "encryption",
        "end",
        "except",
        "explicit",
        "false",
        "for",
        "foreign",
        "freeze",
        "from",
        "full",
        "globaldict256",
        "globaldict64k",
        "grant",
        "group",
        "gzip",
        "having",
        "identity",
        "ignore",
        "ilike",
        "in",
        "initially",
        "inner",
        "intersect",
        "interval",
        "into",
        "is",
        "isnull",
        "join",
        "leading",
        "left",
        "like",
        "limit",
        "localtime",
        "localtimestamp",
        "lun",
        "luns",
        "lzo",
        "lzop",
        "minus",
        "mostly16",
        "mostly32",
        "mostly8",
        "natural",
        "new",
        "not",
        "notnull",
        "null",
        "nulls",
        "off",
        "offline",
        "offset",
        "oid",
        "old",
        "on",
        "only",
        "open",
        "or",
        "order",
        "outer",
        "overlaps",
        "parallel",
        "partition",
        "percent",
        "permissions",
        "pivot",
        "placing",
        "primary",
        "raw",
        "readratio",
        "recover",
        "references",
        "rejectlog",
        "resort",
        "respect",
        "restore",
        "right",
        "select",
        "session_user",
        "similar",
        "snapshot",
        "some",
        "sysdate",
        "system",
        "table",
        "tag",
        "tdes",
        "text255",
        "text32k",
        "then",
        "timestamp",
        "to",
        "top",
        "trailing",
        "true",
        "truncatecolumns",
        "union",
        "unique",
        "unnest",
        "unpivot",
        "user",
        "using",
        "verbose",
        "wallet",
        "when",
        "where",
        "with",
        "without",
    ],
)
# Characters a string literal writes as CHR(...): the extension's driver reads a ? anywhere in the SQL as a parameter
# marker, and Redshift reads a backslash in a literal as an escape
_CHR_CHARACTERS = re.compile(r"([?\\])")
# Redshift's error for a table (or its schema) that doesn't exist, e.g. 'relation "dq.results" does not exist'
# (not a missing column's, 'column "x" of relation "t" does not exist')
_TABLE_NOT_FOUND = re.compile(r'(?<!of )\b(relation|schema|database) ".*?" does not exist', re.IGNORECASE)
_MAX_NAME_PARTS = 3
# A name as Redshift stores one written without quotes: in lower case
_PLAIN_STORED_NAME = re.compile(r"[a-z_][a-z0-9_]*")


def _redshift_quote(text: str) -> str:
    """Return `text` as a Redshift string expression: quoted, with each ? and backslash as CHR(63) and CHR(92)."""
    pieces = [
        f"CHR({ord(piece)})" if _CHR_CHARACTERS.fullmatch(piece) else "'" + piece.replace("'", "''") + "'"
        for piece in _CHR_CHARACTERS.split(text)
        if piece
    ]
    if not pieces:
        return "''"
    return pieces[0] if len(pieces) == 1 else "(" + " || ".join(pieces) + ")"


def redshift_literal(value: object) -> str:
    r"""Return `value` as a Redshift SQL literal (a string one may be an expression).

    Strings are single-quoted with quotes doubled; a `?` (which the extension's driver would take for a parameter
    marker, also inside a literal) and a backslash are concatenated as `CHR(63)` and `CHR(92)`, e.g. `a?b` becomes
    `('a' || CHR(63) || 'b')`. Infinite or NaN floats are cast from the text Redshift reads them from.
    """
    if isinstance(value, float) and not math.isfinite(value):
        special = "NaN" if math.isnan(value) else ("Infinity" if value > 0 else "-Infinity")
        return f"CAST('{special}' AS DOUBLE PRECISION)"
    return literal_with(value, _redshift_quote, "DOUBLE PRECISION")


def _is_table_not_found(error: duckdb.Error) -> bool:
    """Return whether `error` is Redshift's for a table (or its schema or database) that doesn't exist.

    Told also by the exception's type: an error that may repeat a value of the data (a ConversionException) isn't one
    (https://github.com/ottogroup/koality/issues/226). Any other type may be, as the extension's for a failed statement
    isn't known (not tested against Redshift).
    """
    if isinstance(error, duckdb.ConversionException):
        return False
    return _TABLE_NOT_FOUND.search(str(error)) is not None


class RedshiftBackend(Backend):
    """Runs SQL in Redshift itself, through the extension's `redshift_query` passthrough.

    The extension attaches a handle, not a catalog (`rs.public.orders` is refused), so koality sends its queries to
    Redshift in Redshift's SQL: only the rows and columns the checks need are fetched, and `result_table` and
    `keys_table` are written there. Koality's aggregates aren't computed in Redshift (`aggregates_like_duckdb`):
    Redshift's AVG keeps a DECIMAL's scale and an integer's type, so values would change rather than fail.

    `table` and `result_table` are passed to Redshift as written (`table`, `schema.table` or `database.schema.table`,
    resolved in the attachment's DATABASE and the session's search path); Redshift folds names to lower case. Filter
    values are written as Redshift literals.
    """

    type: ClassVar[str] = "redshift"
    # The DuckDB TEMP table a statement's result is held in (see `query`)
    RESULT_TABLE: ClassVar[str] = "koality_redshift_result"
    #: Rows per INSERT
    INSERT_BATCH_SIZE: ClassVar[int] = 1_000
    #: Bytes per INSERT, below Redshift's limit of 16 MB for a statement
    MAX_STATEMENT_BYTES: ClassVar[int] = 15 * 1024 * 1024
    aggregates_like_duckdb: ClassVar[bool] = False
    # A database or column can be CASE_INSENSITIVE, and Redshift ignores trailing blanks when it compares text
    compares_text_exactly = False
    counts_distinct_exactly = False
    # Integers are divided without a fraction, and an array's first element is its 0th: any bracket but a key in quotes
    # (`['a']`, without its quoted part), as Redshift has no list in brackets (`[1, 2]`, DuckDB's)
    computes_otherwise = re.compile(r"/|\[(?!\s*\])")
    # A backslash in a single-quoted text is an escape, '\\d' is \d (AWS's examples of LIKE, POSIX operators and
    # QUOTE_LITERAL), DuckDB's \\d: a filter on an expression with one is applied in DuckDB only (`SqlDialect.computes`,
    # https://github.com/ottogroup/koality/issues/949)
    backslash_escapes = True

    @property
    def sql_lexer(self) -> str:
        """Return "redshift": texts, names and comments split as DuckDB's, which differ only by a text's backslash.

        DuckDB's reading finds a single-quoted text with one too (`reads_texts_otherwise`), as both read it alike up to
        the backslash; with "redshift" also an `E'...'` one, which AWS doesn't document.
        """
        return "redshift"

    @property
    def handle(self) -> str:
        """Return the name the handle was attached as, which `redshift_query` takes."""
        if self.database_provider is not None and self.database_provider.database_name:
            return str(self.database_provider.database_name)
        return self.database_accessor

    def table_ref(self, table: str) -> str:
        """Return `table` as written (a backtick-quoted part double-quoted): Redshift folds its names to lower case."""
        return _double_quoted(table.strip())

    def column(self, column: str) -> str:
        """Return a configured column with each part that is a Redshift reserved word quoted, e.g. info."open"."""
        # In lower case, as Redshift stores a name created without quotes (also with enable_case_sensitive_identifier)
        return quote_reserved(_double_quoted(column), _RESERVED_KEYWORDS, lambda part: quote_identifier(part.lower()))

    def format_filter_value(self, value: object, operator: str) -> str:
        """Format a filter value as a Redshift literal; a backslash in a LIKE pattern matches itself, as in DuckDB."""
        if operator in ("LIKE", "NOT LIKE", "ILIKE", "NOT ILIKE") and isinstance(value, str):
            # Redshift's LIKE escapes with a backslash by default, DuckDB's (where checks run) has no escape character
            value = value.replace("\\", "\\\\")
        return format_filter_value(value, operator, literal=redshift_literal)

    def date_column(self, column: str, date_format: str | None = None) -> str:
        """Return `column` converted to a date, as Redshift's SQL writes `SqlDialect.date_column`.

        An epoch's day in UTC, as in koality's DuckDB session (the extension's session is in UTC).
        """
        if date_format is None:
            return super().date_column(column)
        if (divisor := EPOCH_FORMATS.get(date_format)) is not None:
            # Floored, as DuckDB reads a fraction or a negative number: a cast to BIGINT would round, and an integer
            # division truncate toward zero
            seconds = f"CAST(FLOOR({column}{f' / {divisor}.0' if divisor > 1 else ''}) AS BIGINT)"
            return f"CAST(TIMESTAMP 'epoch' + {seconds} * INTERVAL '1 second' AS DATE)"
        elements = self.format_filter_value(datetime_format(date_format, "redshift"), "=")
        return f"CAST(TO_TIMESTAMP(CAST({column} AS VARCHAR), {elements}) AS DATE)"

    def query(self, sql: str) -> duckdb.DuckDBPyRelation:
        """Run `sql` in Redshift through `redshift_query`, once, and return its result.

        The result is held in a DuckDB TEMP table (`RESULT_TABLE`), which the relation reads: using the relation
        doesn't run the statement again. The next statement replaces the table, so use a statement's relation before
        the next one (as koality does). A statement without a result set (e.g. an INSERT) returns a column `rowcount`
        (https://docs.aws.amazon.com/redshift/latest/mgmt/duckdb-redshift-querying.html).

        Raises:
            DatabaseError: If `sql` has a `?` (e.g. in a column's name), which the extension's driver would replace
                with a parameter marker; koality's literals write it as `CHR(63)`.

        """
        if "?" in sql:
            msg = (
                "Redshift's driver reads a ? in SQL as a parameter marker, so koality can't send this query (a "
                f"table's or column's name with a ?): {sql.strip()}"
            )
            raise DatabaseError(msg)
        statement = f"SELECT * FROM redshift_query({sql_literal(self.handle)}, {sql_literal(sql)})"  # noqa: S608
        self.duckdb_client.execute(f"CREATE OR REPLACE TEMP TABLE {self.RESULT_TABLE} AS {statement}")
        return self.duckdb_client.query(f'SELECT * FROM "temp".main.{self.RESULT_TABLE}')  # noqa: S608

    def plan(self, sql: str) -> str:
        """Return Redshift's plan of `sql` (`EXPLAIN`), which plans it without running it.

        Through `redshift_query`, as `query` sends `sql`; an invalid one (e.g. a missing column) raises an error, so
        that `koality validate --connect` and `koality explain --connect` bind the queries a run sends
        (https://github.com/ottogroup/koality/issues/650).
        """
        return "\n".join(str(row[0]) for row in self.query(f"EXPLAIN {sql}").fetchall())

    # Redshift's TRY_CAST parses text otherwise than DuckDB's, so a check with a `cast` isn't computed at the source;
    # only a FreshnessCheck's latest value is (https://github.com/ottogroup/koality/issues/455)
    casts_like_duckdb = False

    def try_cast(self, value: str, type_: str) -> str:
        """Return Redshift's TRY_CAST of `value`'s text to the DuckDB type `type_`, as Redshift names it.

        E.g. TIMESTAMP for a TIMESTAMP_MS, TIMESTAMPTZ for a TIMESTAMP WITH TIME ZONE, DOUBLE PRECISION for a DOUBLE;
        others (e.g. DATE, BIGINT, DECIMAL(18, 2)) as written, which Redshift names alike. From text, trimmed and NULL
        if blank: Redshift's TRY_CAST raises an error for a blank text and for some pairs of types, where DuckDB's gives
        NULL.
        """
        try:
            duckdb_type = duckdb.sqltype(type_).id
        except duckdb.Error:
            duckdb_type = ""
        redshift_types = {
            **dict.fromkeys(("timestamp", "timestamp_s", "timestamp_ms", "timestamp_ns"), "TIMESTAMP"),
            **dict.fromkeys(("timestamp with time zone", "timestamptz_ns"), "TIMESTAMPTZ"),
            "double": "DOUBLE PRECISION",
            "float": "REAL",
            **dict.fromkeys(("tinyint", "utinyint"), "SMALLINT"),
            "usmallint": "INTEGER",
            "uinteger": "BIGINT",
            "ubigint": "DECIMAL(20, 0)",
            "hugeint": "DECIMAL(38, 0)",
        }
        text = f"NULLIF(TRIM(CAST({value} AS VARCHAR(65535))), '')"
        return f"TRY_CAST({text} AS {redshift_types.get(duckdb_type, type_)})"

    def stored_name(self, table: str) -> tuple[str, ...]:
        """Return the parts of `table`, a plain one in lower case as Redshift folds it, a quoted one as written."""
        return tuple(_stored_parts(table, str.lower))

    def tables(self, patterns: Sequence[str] = ()) -> list[str]:  # noqa: ARG002
        """Return the tables the user may see in the handle's database, as `schema.table`, from SVV_REDSHIFT_TABLES.

        That lists Redshift's tables and views, not external ones
        (https://docs.aws.amazon.com/redshift/latest/dg/r_SVV_REDSHIFT_TABLES.html,
        https://github.com/ottogroup/koality/issues/761): all but the views, the tables Redshift keeps the materialized
        views' rows in (`mv_tbl__<view>__0`) and the system catalog's. A name Redshift wouldn't resolve unquoted is
        quoted: a reserved word, or one with upper-case letters, which it resolves only with
        `enable_case_sensitive_identifier` on (logged).
        """
        # In a query of its own, as `column_types` asks for it. The views and the system catalog's tables are left out
        # here: AWS advises against functions in a metadata query's filters
        # (https://docs.aws.amazon.com/redshift/latest/mgmt/discovering-metadata-system-tables.html)
        ((database,),) = self.query("SELECT CURRENT_DATABASE()").fetchall()
        rows = self.query(
            "SELECT schema_name, table_name, table_type FROM svv_redshift_tables "  # noqa: S608
            f"WHERE database_name = {redshift_literal(str(database))} ORDER BY schema_name, table_name",
        ).fetchall()
        found = [
            (schema, table)
            for schema, table, type_ in rows
            if "VIEW" not in type_.upper()
            and not table.startswith("mv_tbl__")
            and not schema.startswith("pg_")
            and schema != "information_schema"
        ]
        tables = [
            ".".join(
                part
                if _PLAIN_STORED_NAME.fullmatch(part) and part not in _RESERVED_KEYWORDS
                else quote_identifier(part)
                for part in name
            )
            for name in found
        ]
        if mixed := [table for table in tables if table != table.lower()]:
            log.warning(
                "Redshift reads a name with upper-case letters (%s) in lower case, so maybe as another table, unless "
                "enable_case_sensitive_identifier is on for koality's user",
                ", ".join(mixed),
            )
        return tables

    def columns(self, table: str) -> list[str]:
        """Return the column names of `table` from SVV_ALL_COLUMNS, as `column_types` finds them."""
        return list(self.column_types(table))

    def column_types(self, table: str) -> dict[str, str]:
        """Return the columns of `table` with Redshift's names of their types, from SVV_ALL_COLUMNS.

        SVV_ALL_COLUMNS lists the tables and views of every database of the warehouse and external ones alike, so no
        `SELECT *` is sent, whose columns of a type the extension can't read (e.g. GEOMETRY) would fail. The types are
        its `data_type`, e.g. `integer`, `character varying` or `timestamp without time zone`. A table without a
        database is looked up in the handle's, one without a schema in the session's current schema (the first of its
        search path that exists).

        Names are compared with `=`, as AWS advises against functions such as LOWER() in a metadata query's filters
        (https://docs.aws.amazon.com/redshift/latest/mgmt/discovering-metadata-system-tables.html,
        https://github.com/ottogroup/koality/issues/817): as Redshift stores them, a plain name in lower case and a
        quoted one as written, with `enable_case_sensitive_identifier` on, or in lower case too
        (https://docs.aws.amazon.com/redshift/latest/dg/r_enable_case_sensitive_identifier.html). Only if that finds
        nothing, ignoring case.
        """
        try:
            parts = _stored_parts(table, str.lower)
        except ValueError:
            parts = []
        if not 1 <= len(parts) <= _MAX_NAME_PARTS:
            msg = f"Redshift table {table!r} must be written as table, schema.table or database.schema.table"
            raise DatabaseError(msg)
        # The handle's database and the current schema for the parts the name leaves out, asked for in a query of their
        # own: CURRENT_SCHEMA() runs only on the leader node, which a query of SVV_ALL_COLUMNS doesn't
        defaults: list[str] = []
        if len(parts) < _MAX_NAME_PARTS:
            ((current_database, current_schema),) = self.query("SELECT CURRENT_DATABASE(), CURRENT_SCHEMA()").fetchall()
            if current_schema is None and len(parts) == 1:
                msg = f"Redshift table {table!r} has no schema, and the session's search path none that exists"
                raise DatabaseError(msg)
            defaults = [str(current_database), str(current_schema)][: _MAX_NAME_PARTS - len(parts)]
        names = ("database_name", "schema_name", "table_name")
        as_stored = [*defaults, *parts]
        folded = [*defaults, *(part.lower() for part in parts)]
        lookups = [dict(zip(names, values, strict=True)) for values in dict.fromkeys([tuple(as_stored), tuple(folded)])]
        lookups.append({f"LOWER({name})": value.lower() for name, value in zip(names, as_stored, strict=True)})
        for lookup in lookups:
            conditions = " AND ".join(f"{name} = {redshift_literal(value)}" for name, value in lookup.items())
            rows = self.query(
                f"SELECT column_name, data_type FROM svv_all_columns WHERE {conditions} "  # noqa: S608
                "ORDER BY ordinal_position",
            ).fetchall()
            if rows:
                return dict(rows)
        msg = f"Table {table!r} not found in Redshift"
        raise DatabaseError(msg)

    def read_results(
        self,
        result_table: str,
        identifier_column: str,
        metric_names: list[str],
        dates: tuple[dt.date, dt.date],
        *,
        result_keys: Iterable[ResultKey] | None = None,
    ) -> list[dict]:
        """Read `result_table` through Redshift, as `write_results` writes it; see `Backend.read_results`."""
        selected = ", ".join(
            f"{quote_identifier(identifier_column)} AS IDENTIFIER" if name == "IDENTIFIER" else quote_identifier(name)
            for name in HISTORY_COLUMNS
        )
        metrics = ", ".join(redshift_literal(name) for name in metric_names)
        keys = result_key_conditions(
            result_keys,
            {"TABLE": '"TABLE"', "COLUMN": '"COLUMN"', "IDENTIFIER": quote_identifier(identifier_column)},
            redshift_literal,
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
                log.warning(
                    "Redshift didn't find %s: adaptive thresholds have no history (%s)",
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
        """Read the latest row per key of `table` through Redshift; see `Backend.read_latest`."""
        identifier = quote_identifier(identifier_column)
        names = [*LATEST_KEY_COLUMNS, *columns, "INSERT_TIMESTAMP"]
        selected = {
            quote_identifier(name): identifier if name == "IDENTIFIER" else quote_identifier(name) for name in names
        }
        conditions = f'"METRIC_NAME" IN ({", ".join(redshift_literal(name) for name in metric_names)})'
        if len(set(tables)) <= MAX_FILTERED_TABLES:
            conditions += f' AND "TABLE" IN ({", ".join(redshift_literal(name) for name in sorted(set(tables)))})'
        partition = ['"METRIC_NAME"', '"TABLE"', '"COLUMN"', identifier]
        sql = latest_rows_sql(selected, self.table_ref(table), conditions, '"INSERT_TIMESTAMP"', partition)
        if not metric_names or not tables:
            return []
        try:
            rows = self.query(sql).fetchall()
        except duckdb.Error as e:
            if _is_table_not_found(e):
                log.warning("Redshift didn't find %s: no latest results (%s)", table, self.masked(e))
                return []
            msg = f"Could not read the latest results from {table}"
            raise DatabaseError(msg) from e
        return [dict(zip(names, row, strict=True)) for row in rows]

    #: Redshift's names of the generic column types (see `result_columns`); a plain VARCHAR holds only 256 bytes
    TYPE_NAMES: ClassVar[dict[str, str]] = {
        "date": "DATE",
        "text": "VARCHAR(65535)",
        "float": "DOUBLE PRECISION",
        "timestamp": "TIMESTAMP",
    }

    def write_results(self, result_table: str, rows: list[dict], identifier_column: str, now: dt.datetime) -> str:
        """Append `rows` to `result_table` through Redshift, with values as Redshift literals."""
        return self._append(result_table, rows, result_columns(identifier_column, self.TYPE_NAMES), now)

    def write_keys(self, keys_table: str, rows: Sequence[dict], identifier_column: str, now: dt.datetime) -> str:
        """Append failing rows' keys to `keys_table` through Redshift, as `write_results` does."""
        return self._append(keys_table, rows, keys_columns(identifier_column, self.TYPE_NAMES), now)

    def _append(self, table: str, rows: Sequence[dict], columns: dict[str, str], now: dt.datetime) -> str:
        """Append `rows` (their values of `columns`, `now` as INSERT_TIMESTAMP) to `table`, creating it if needed.

        In INSERTs of at most `INSERT_BATCH_SIZE` rows and `MAX_STATEMENT_BYTES`, each its own statement (the extension
        commits each). Each is inserted first, and the table created only if Redshift doesn't find it, so a user who may
        only insert into an existing table needs no privilege to create one.
        """
        target = self.table_ref(table)
        column_list = ", ".join(quote_identifier(name) for name in columns)
        prefix = f"INSERT INTO {target} ({column_list}) VALUES "  # noqa: S608
        # Stored as naive UTC
        insert_timestamp = now.astimezone(dt.UTC).replace(tzinfo=None) if now.tzinfo else now
        batch: list[str] = []
        size = len(prefix.encode())
        for row in rows:
            values = ", ".join(
                redshift_literal(str(insert_timestamp) if name == "INSERT_TIMESTAMP" else row.get(name))
                for name in columns
            )
            values_size = len(values.encode()) + len("(), ")
            if batch and (len(batch) == self.INSERT_BATCH_SIZE or size + values_size > self.MAX_STATEMENT_BYTES):
                self._insert(table, prefix + ", ".join(batch), columns)
                batch, size = [], len(prefix.encode())
            batch.append(f"({values})")
            size += values_size
        if batch:
            self._insert(table, prefix + ", ".join(batch), columns)
        return target

    def _insert(self, table: str, insert: str, columns: dict[str, str]) -> None:
        """Run the INSERT `insert` into `table`; if Redshift doesn't find the table, create it and run it again."""
        try:
            self.query(insert)
        except duckdb.Error as e:
            if not _is_table_not_found(e):
                msg = f"Could not insert rows into table {table}"
                raise DatabaseError(msg) from e
            column_definitions = ", ".join(f"{quote_identifier(name)} {type_}" for name, type_ in columns.items())
            try:
                self.query(f"CREATE TABLE IF NOT EXISTS {self.table_ref(table)} ({column_definitions})")
            except duckdb.Error as create_error:
                msg = f"Could not create table {table}, which inserting rows didn't find ({e})"
                raise DatabaseError(msg) from create_error
            try:
                self.query(insert)
            except duckdb.Error as insert_error:
                msg = f"Could not insert rows into table {table}"
                raise DatabaseError(msg) from insert_error
