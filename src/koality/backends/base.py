# Copyright (c) 2026 koality maintainers
"""The interface between koality and the database attached as `database_accessor`."""

import abc
import datetime as dt
from collections.abc import Callable, Iterable, Sequence
from typing import ClassVar

import duckdb

from koality.exceptions import DatabaseError
from koality.models import DatabaseProvider
from koality.utils import SqlDialect, escaped_error, mask_values

# The result_table columns adaptive thresholds read (see `Backend.read_results`), the identifier's as IDENTIFIER
HISTORY_COLUMNS = ("DATE", "METRIC_NAME", "TABLE", "COLUMN", "IDENTIFIER", "VALUE", "RESULT", "INSERT_TIMESTAMP")
# A check's key in result_table (see `Backend.read_results`): its METRIC_NAME, TABLE, COLUMN and identifier
ResultKey = tuple[str, str | None, str | None, str | None]
# The key columns of a row `Backend.read_latest` returns, the identifier's as IDENTIFIER
LATEST_KEY_COLUMNS = ("METRIC_NAME", "TABLE", "COLUMN", "IDENTIFIER")
# More TABLE values than this aren't filtered in `read_latest`'s query, as in `result_key_conditions`
MAX_FILTERED_TABLES = 1_000


def latest_rows_sql(
    selected: dict[str, str],
    source: str,
    conditions: str,
    order: str,
    partition: Sequence[str],
) -> str:
    """Return the SQL of the latest row (by `order`, descending, NULL last) per `partition`, for `Backend.read_latest`.

    `selected` maps each returned column's alias to its SQL (quoted as the database quotes names), of the rows of
    `source` that meet `conditions`. Portable: a window function in a subquery with an alias, as Redshift needs.

    Examples:
        >>> print(latest_rows_sql({"A": "a", "B": "b"}, "t", "a = 1", "ts", ["a"]))  # doctest: +NORMALIZE_WHITESPACE
        SELECT A, B FROM (SELECT a AS A, b AS B, ROW_NUMBER() OVER (PARTITION BY a ORDER BY ts DESC NULLS LAST)
        AS koality_row FROM t WHERE a = 1) AS koality_latest WHERE koality_row = 1

    """
    inner = ", ".join(f"{expression} AS {alias}" for alias, expression in selected.items())
    return (
        f"SELECT {', '.join(selected)} FROM (SELECT {inner}, "  # noqa: S608
        f"ROW_NUMBER() OVER (PARTITION BY {', '.join(partition)} ORDER BY {order} DESC NULLS LAST) AS koality_row "
        f"FROM {source} WHERE {conditions}) AS koality_latest WHERE koality_row = 1"
    )


def result_key_conditions(
    result_keys: Iterable[ResultKey] | None,
    columns: dict[str, str],
    literal: Callable[[str], str],
    max_values: int = 1_000,
    sendable: Callable[[str], bool] | None = None,
) -> str:
    """Return the conditions, each after " AND ", that select the history rows of `result_keys` (see `read_results`).

    A condition per key part: TABLE, COLUMN and IDENTIFIER (`columns` maps each to its SQL) are each in the keys'
    values of it, as `literal` writes them (a literal, or a bound parameter's placeholder), or NULL where a key's is
    None. METRIC_NAME is `read_results`' `metric_names`. Rows of other combinations of these values may match, which
    `koality.adaptive` leaves out. None (no keys given) selects all rows, and a part with more than `max_values`
    values isn't filtered, which keeps the query short (e.g. BigQuery's and Snowflake's are limited to 1 MB); nor
    is a part with a value that isn't `sendable` to the source as DuckDB reads it (e.g. a backslash, which MySQL reads
    as an escape in the condition DuckDB's extension pushes into its scan,
    https://github.com/ottogroup/koality/issues/737).

    Examples:
        >>> print(
        ...     result_key_conditions(
        ...         [("row_count", "orders", "*", "shop=A"), ("row_count", "orders", None, "shop=B")],
        ...         {"TABLE": "tbl", "COLUMN": "col", "IDENTIFIER": "shop"},
        ...         lambda value: f"'{value}'",
        ...     )
        ... )
         AND tbl IN ('orders') AND (col IN ('*') OR col IS NULL) AND shop IN ('shop=A', 'shop=B')

    """
    if result_keys is None:
        return ""
    keys = list(result_keys)
    if not keys:
        return " AND 1 = 0"
    conditions = []
    for position, name in enumerate(("TABLE", "COLUMN", "IDENTIFIER"), start=1):
        column = columns[name]
        values = sorted({str(key[position]) for key in keys if key[position] is not None})
        if len(values) > max_values or (sendable is not None and not all(sendable(value) for value in values)):
            continue
        parts = [f"{column} IN ({', '.join(literal(value) for value in values)})"] if values else []
        if any(key[position] is None for key in keys):
            parts.append(f"{column} IS NULL")
        conditions.append(parts[0] if len(parts) == 1 else f"({' OR '.join(parts)})")
    return "".join(f" AND {condition}" for condition in conditions)


def result_columns(identifier_column: str, type_names: dict[str, str]) -> dict[str, str]:
    """Return the `result_table` columns in order, with their types named by `type_names`.

    `type_names` maps each generic type ("date", "text", "float" and "timestamp") to the database's type name.
    """
    columns = {
        "DATE": "date",
        "METRIC_NAME": "text",
        "TABLE": "text",
        identifier_column: "text",
        "COLUMN": "text",
        "VALUE": "float",
        "LOWER_THRESHOLD": "float",
        "UPPER_THRESHOLD": "float",
        "RESULT": "text",
        "INSERT_TIMESTAMP": "timestamp",
    }
    return {name: type_names[type_] for name, type_ in columns.items()}


def keys_columns(identifier_column: str, type_names: dict[str, str]) -> dict[str, str]:
    """Return the `keys_table` columns in order, with their types named by `type_names` (as in `result_columns`).

    A row per failing row of a check: its result's DATE, METRIC_NAME, TABLE, identifier and COLUMN, and its key
    columns' values as a JSON object in KEYS (https://github.com/ottogroup/koality/issues/368).
    """
    columns = {
        "DATE": "date",
        "METRIC_NAME": "text",
        "TABLE": "text",
        identifier_column: "text",
        "COLUMN": "text",
        "KEYS": "text",
        "INSERT_TIMESTAMP": "timestamp",
    }
    return {name: type_names[type_] for name, type_ in columns.items()}


class Backend(SqlDialect, abc.ABC):
    """How koality reads source tables from, and writes results to, one kind of attached database.

    Koality copies the rows its checks need into DuckDB and runs every check there, so a backend only
    covers the source side: naming a source table, writing filter values, date columns and date literals
    for the source's SQL (`SqlDialect`, DuckDB's by default), running SQL against the source, and appending
    results to `result_table`.

    A backend is chosen by the attached database's type in `duckdb_databases()` (e.g. "bigquery");
    register one with `koality.backends.register_backend` or the `koality.backends` entry point group.
    The type comes from the database attached in `database_setup`, so a source needs a DuckDB extension that
    attaches it with its own type. A backend may still fetch the data another way (e.g. through the source's
    API) as long as `query` returns a DuckDB relation on `duckdb_client`, for instance
    `self.duckdb_client.from_arrow(...)`; a relation from another connection (such as `duckdb.from_arrow`)
    cannot be staged. Failures should be raised as `duckdb.Error` or `koality.exceptions.DatabaseError`, which
    koality reports as database errors.
    """

    #: The `duckdb_databases().type` of the attached databases this backend handles
    type: ClassVar[str]
    #: Upper-cased columns that a `SELECT *` leaves out (e.g. BigQuery's `_PARTITIONTIME`), fetched by name
    pseudo_columns: ClassVar[frozenset[str]] = frozenset()
    #: The least bytes a query is billed for, for a source that bills the bytes a query processes (e.g. BigQuery)
    min_billed_bytes: ClassVar[int] = 0
    #: Values (database_setup's variable values, e.g. from `-dsv`) that what the backend logs mustn't repeat: set by
    #: the executor, masked with `masked` (https://github.com/ottogroup/koality/issues/465)
    masked_values: tuple[str, ...] = ()

    reads_text_offsets = False

    #: Whether the source computes koality's aggregates as DuckDB does (e.g. an AVG of a CASE of 1e0 and 0e0 as a
    #: DOUBLE). A source where it doesn't (e.g. Redshift, whose AVG keeps a DECIMAL's scale and an integer's type)
    #: computes no check's value: with `aggregate_at_source` the check's rows are fetched, and a two-table check's side
    #: there is computed in DuckDB on the rows it selects (https://github.com/ottogroup/koality/issues/567)
    aggregates_like_duckdb: ClassVar[bool] = True

    #: Whether the source's SQL takes a timestamp's day in the DuckDB session's time zone, which the config's
    #: `time_zone` sets: DuckDB's own (`DuckDBBackend`), not a source running its SQL itself (e.g. BigQuery), which
    #: refuses a `time_zone` (https://github.com/ottogroup/koality/issues/687)
    applies_time_zone: ClassVar[bool] = False
    #: Whether the SQL it runs is DuckDB's, which reads a configured column as written, also an expression (e.g. a
    #: filter's `CAST(d AS DATE)`): `koality validate --connect` then looks up the columns an expression references
    #: on a two-table check's side there, as DuckDB parses it (https://github.com/ottogroup/koality/issues/624)
    parses_like_duckdb: ClassVar[bool] = False

    def masked(self, text: object) -> str:
        """Return `text` (e.g. an error) as text, with `masked_values` masked (`koality.utils.mask_values`), to log.

        Its control characters escaped (`koality.utils.escaped_error`): an error may quote the data.
        """
        return escaped_error(mask_values(str(text), self.masked_values))

    def through_day(self, column: str, day: str, time_zone: str | None = None) -> str:  # noqa: ARG002
        """Return whether `column` is on or before `day` by its date, in SQL a source takes (not DuckDB's text rule).

        Its date in the source's time zone: a backend that doesn't apply `time_zone` refuses it (`applies_time_zone`).
        """
        return f"{self.date_column(column)} <= {self.date_literal(day)}"

    def is_text(self, column: str) -> str | None:  # noqa: ARG002
        """Return None: a source's SQL doesn't tell text columns by DuckDB's `typeof` (see `SqlDialect.is_text`)."""
        return None

    def magnitude(self, value: str) -> str | None:  # noqa: ARG002
        """Return None: a source's SQL doesn't tell floating-point numbers by `typeof` (see `SqlDialect.magnitude`)."""
        return None

    def __init__(
        self,
        duckdb_client: duckdb.DuckDBPyConnection,
        database_accessor: str,
        database_provider: DatabaseProvider | None,
        *,
        owns_connection: bool = False,
    ) -> None:
        """Bind the backend to a connection and the attached database named `database_accessor`.

        Args:
            duckdb_client: The DuckDB connection koality runs on.
            database_accessor: The name of the attached database ("" if there is none).
            database_provider: The attached database's entry in `duckdb_databases()`, if any.
            owns_connection: Whether koality created the connection, so that in-memory data is lost when
                koality exits.

        """
        self.duckdb_client = duckdb_client
        self.database_accessor = database_accessor
        self.database_provider = database_provider
        self.owns_connection = owns_connection

    @abc.abstractmethod
    def table_ref(self, table: str) -> str:
        """Return the SQL reference to the source `table`, for use in queries passed to `query`."""

    @abc.abstractmethod
    def query(self, sql: str) -> duckdb.DuckDBPyRelation:
        """Run `sql` against the source database and return the result as a DuckDB relation."""

    def plan(self, sql: str) -> str | None:  # noqa: ARG002
        """Return the source's plan of `sql` without running it (for `koality explain --connect`), or None.

        The default is None: a backend that sends its queries to the source can't have them planned without sending
        them, unless the source plans a query without running it (e.g. BigQuery's dry run, `BigQueryBackend.plan`).

        Raises:
            duckdb.Error | koality.exceptions.DatabaseError: If `sql` can't be planned (e.g. a missing column).

        """
        return None

    def plan_estimate(self, sql: str) -> tuple[str | None, int | None]:
        """Return the source's plan of `sql` (see `plan`) and the bytes it would process, None if it doesn't say.

        `koality explain --connect` adds the bytes up to estimate a run's cost
        (https://github.com/ottogroup/koality/issues/405); the default is `plan`'s, without bytes.
        """
        return self.plan(sql), None

    def bind(self, sql: str) -> duckdb.DuckDBPyRelation | None:
        """Bind `sql` at the source without reading data, and return its result's columns, for `validate --connect`.

        An empty relation on `duckdb_client` with the columns and types `query(sql)` returns, on which validate binds
        the checks' own queries in DuckDB (https://github.com/ottogroup/koality/issues/650); None if the source binds
        `sql` but can't tell them without running it. The default binds it with `plan_estimate` (e.g. BigQuery's dry
        run) and returns None.

        Raises:
            NotImplementedError: If the backend can't bind `sql` without running it (`plan_estimate` gives no plan):
                validate then looks the configured tables and columns up by name (`columns`).
            duckdb.Error | koality.exceptions.DatabaseError: If `sql` doesn't bind (e.g. a missing column).

        """
        if self.plan_estimate(sql)[0] is None:
            msg = f"{type(self).__name__} can't bind a query without running it"
            raise NotImplementedError(msg)
        return None

    def retype_copy(self, table: str, copy: str) -> None:
        """Give `copy`, the rows of the source `table` staged in DuckDB without a database_accessor, the scan's types.

        The query staging them (`executor.direct_copy_query`) may take its result's types from the source where a scan
        of the table reads others. None differ by default.
        """

    def columns(self, table: str) -> list[str]:
        """Return the column names of the source `table`, e.g. to check a config's columns against the database.

        The default binds `SELECT * ... LIMIT 0` through `query`, which DuckDB catalogs answer from their
        metadata without reading rows; override it for a source that would scan the table instead.

        Raises:
            duckdb.Error | koality.exceptions.DatabaseError: If the table doesn't exist or can't be read.

        """
        return self.query(f"SELECT * FROM {self.table_ref(table)} LIMIT 0").columns  # noqa: S608

    def default_schema(self) -> str | None:
        """Return the schema a table name without one is in, or None if it isn't known (the default).

        For `koality init` to tell two names of one table apart (https://github.com/ottogroup/koality/issues/632).
        """
        return None

    def stored_name(self, table: str) -> tuple[str, ...] | None:  # noqa: ARG002
        """Return the parts of `table` as the source stores them, None (the default) if DuckDB's catalog resolves it.

        For `koality init` too: two names with the same parts are one table, others two, e.g. of BigQuery's datasets
        `Sales` and `sales` (https://github.com/ottogroup/koality/issues/761).

        Raises:
            ValueError: If `table` isn't a valid dotted name.

        """
        return None

    def tables(self, patterns: Sequence[str] = ()) -> list[str]:
        """Return the source's tables (not views) as a check's `table` names them, for `koality init --tables`.

        `patterns` are its globs, of which a backend may list only the schemas they name (BigQuery needs one); tables
        not matching them may be listed too, as `koality.init.matching_tables` selects.

        Raises NotImplementedError by default: a backend overrides it with its source's catalog.

        Raises:
            NotImplementedError: If the backend can't list its tables.
            duckdb.Error | koality.exceptions.DatabaseError: If they can't be listed.

        """
        msg = f"{type(self).__name__} can't list its tables: name them with --table"
        raise NotImplementedError(msg)

    def column_types(self, table: str) -> dict[str, str]:
        """Return the columns of the source `table` with their types as the source names them (for a SchemaCheck).

        The default binds `SELECT * ... LIMIT 0` through `query`, as `columns` does, so the types are DuckDB's names
        of them (e.g. `VARCHAR`, `DECIMAL(18,3)` or `STRUCT(shop VARCHAR)`); override it for a source that would scan
        the table instead.

        Raises:
            duckdb.Error | koality.exceptions.DatabaseError: If the table doesn't exist or can't be read.

        """
        relation = self.query(f"SELECT * FROM {self.table_ref(table)} LIMIT 0")  # noqa: S608
        return {column: str(type_) for column, type_ in zip(relation.columns, relation.types, strict=True)}

    def read_results(
        self,
        result_table: str,  # noqa: ARG002
        identifier_column: str,  # noqa: ARG002
        metric_names: list[str],  # noqa: ARG002
        dates: tuple[dt.date, dt.date],  # noqa: ARG002
        *,
        result_keys: Iterable[ResultKey] | None = None,  # noqa: ARG002
    ) -> list[dict]:
        """Return the rows of `result_table` that adaptive thresholds learn from (see `koality.adaptive`).

        The rows with a METRIC_NAME in `metric_names` and a DATE from `dates[0]` up to, not including, `dates[1]`,
        except errored ones (RESULT `ERROR`) and those without a VALUE, as dicts with the keys DATE (a date),
        METRIC_NAME, TABLE, COLUMN, IDENTIFIER (the value of `identifier_column`), VALUE, RESULT and
        INSERT_TIMESTAMP (`HISTORY_COLUMNS`). No rows if `result_table` doesn't exist yet. A backend that doesn't
        override this can't use adaptive thresholds.

        `result_keys`, the (METRIC_NAME, TABLE, COLUMN, identifier) of the checks whose history is read, may leave
        out the rows of other checks, e.g. with `result_key_conditions`: without, a run reads the rows of every
        table and identifier that has one of the metrics (https://github.com/ottogroup/koality/issues/671). Rows
        of other keys may still be returned; `koality.adaptive` matches each check's own. A backend whose
        `read_results` doesn't take `result_keys` gets all rows of the metrics.
        """
        msg = f"{type(self).__name__} can't read result_table, which adaptive_thresholds need"
        raise DatabaseError(msg)

    def read_latest(
        self,
        table: str,
        identifier_column: str,  # noqa: ARG002
        metric_names: list[str],  # noqa: ARG002
        tables: list[str],  # noqa: ARG002
        columns: Sequence[str] = ("DATE", "RESULT"),  # noqa: ARG002
    ) -> list[dict]:
        """Return the latest row (by INSERT_TIMESTAMP) of each check's key in `table`, of any DATE and RESULT.

        `table` is a `result_table` (or a table with its METRIC_NAME, TABLE, COLUMN, identifier and INSERT_TIMESTAMP
        columns). Of its rows with a METRIC_NAME in `metric_names` and a TABLE in `tables` (all TABLEs if there are
        more than `MAX_FILTERED_TABLES`), the latest of each (METRIC_NAME, TABLE, COLUMN, identifier), as a dict with
        those (`LATEST_KEY_COLUMNS`, the identifier's as IDENTIFIER), `columns` and INSERT_TIMESTAMP; no rows if
        `table` doesn't exist yet. Read before a run writes its results, e.g. for alerts on a change of a check's
        result (https://github.com/ottogroup/koality/issues/630). A backend that doesn't override this can't.
        """
        msg = f"{type(self).__name__} can't read the latest results of {table}"
        raise DatabaseError(msg)

    def write_problem(self, table: str) -> str | None:  # noqa: ARG002
        """Return why `table`, a `result_table` or `keys_table`, can't be written, or None (the default).

        Checked before a run's checks query the source, and by `koality validate --connect`, so that e.g. a read-only
        source fails at once (https://github.com/ottogroup/koality/issues/400).
        """
        return None

    def write_target_columns(self, table: str) -> list[str]:
        """Return the column names of `table`, a `result_table` or `keys_table`, where `write_results` writes it.

        Compared with the columns a run writes before its checks run (https://github.com/ottogroup/koality/issues/557).
        The default is `columns`'s.

        Raises:
            duckdb.Error | koality.exceptions.DatabaseError: If the table doesn't exist or can't be read.

        """
        return self.columns(table)

    def write_keys(
        self,
        keys_table: str,  # noqa: ARG002
        rows: Sequence[dict],  # noqa: ARG002
        identifier_column: str,  # noqa: ARG002
        now: dt.datetime,  # noqa: ARG002
    ) -> str:
        """Append failing rows' keys to `keys_table`, creating it if needed, and return where they were written.

        As `write_results`, with the columns of `keys_columns`. A backend that doesn't override this can't write
        `keys_table`.
        """
        msg = f"{type(self).__name__} can't write keys_table"
        raise DatabaseError(msg)

    def write_run(
        self,
        results: tuple[str, list[dict]] | None,
        keys: tuple[str, Sequence[dict]] | None,
        identifier_column: str,
        now: dt.datetime,
    ) -> tuple[str | None, str | None]:
        """Append a run's results and its failing rows' keys, each `(table, rows)` or None; return where they went.

        The default writes the keys (`write_keys`), then the results (`write_results`): if the results can't be
        written, what's left behind are keys, which no result's INSERT_TIMESTAMP joins, not results without their keys,
        which a run again would append a second time (https://github.com/ottogroup/koality/issues/679). The error then
        says that the keys were written. A backend that can write both in one transaction overrides this. One that can't
        write keys (doesn't override `write_keys`) writes the results first, as it did.
        """
        if keys is not None and results is not None and type(self).write_keys is Backend.write_keys:
            results_target = self.write_results(*results, identifier_column, now)
            return results_target, self.write_keys(*keys, identifier_column, now)
        try:
            keys_target = None if keys is None else self.write_keys(*keys, identifier_column, now)
        except DatabaseError as e:
            if results is None:
                raise
            # Written in batches (e.g. BigQuery's), some may have been
            msg = (
                f"{e}, so the run's results weren't persisted; keys written in batches may have been in part, with "
                f"the INSERT_TIMESTAMP {(now.astimezone(dt.UTC) if now.tzinfo else now).replace(tzinfo=None)}"
            )
            raise DatabaseError(msg) from e.__cause__ or e
        if results is None:
            return None, keys_target
        try:
            results_target = self.write_results(*results, identifier_column, now)
        except DatabaseError as e:
            if keys is None:
                raise
            msg = (
                f"{e}, after the run's {len(keys[1])} failing rows' keys were persisted to {keys_target} with the "
                f"INSERT_TIMESTAMP {(now.astimezone(dt.UTC) if now.tzinfo else now).replace(tzinfo=None)}"
            )
            raise DatabaseError(msg) from e.__cause__ or e
        return results_target, keys_target

    @abc.abstractmethod
    def write_results(self, result_table: str, rows: list[dict], identifier_column: str, now: dt.datetime) -> str:
        """Append result `rows` to `result_table`, creating it if needed, and return where they were written.

        Args:
            result_table: The configured `result_table`.
            rows: Aggregated result dicts with the keys DATE, METRIC_NAME, TABLE, `identifier_column`,
                COLUMN, VALUE, LOWER_THRESHOLD, UPPER_THRESHOLD and RESULT.
            identifier_column: The name of the identifier field (e.g. IDENTIFIER).
            now: The insert timestamp (UTC).

        """
