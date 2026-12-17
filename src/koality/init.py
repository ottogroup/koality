# Copyright (c) 2026 koality maintainers
"""Generate a starter configuration: a commented template, or checks proposed from a table's data."""

import datetime as dt
import fnmatch
import logging
import math
import re
from collections.abc import Callable, Iterable
from typing import Any

import duckdb

from koality.backends import Backend, backend_for
from koality.exceptions import KoalityError
from koality.executor import CheckExecutor
from koality.models import SCHEMA_URL, Config, ExtensionConfig
from koality.utils import identify_database_provider, quote_identifier, split_table_name

log = logging.getLogger(__name__)

#: A commented example configuration, valid as it is (`koality validate`), to adapt
TEMPLATE = f"""\
# yaml-language-server: $schema={SCHEMA_URL}
# A koality configuration: https://ottogroup.github.io/koality/configuration/
name: my-checks

# Extensions to install (if missing) and load before database_setup, e.g. httpfs, postgres or
# {{name: bigquery, repository: community}}
extensions: []

# SQL run before the checks, e.g. to create secrets and attach the database to check; ${{VAR}} placeholders are set
# with -dsv VAR=value (or the DATABASE_SETUP_VARIABLES environment variable)
database_setup: ""
#  CREATE SECRET shop_db (TYPE postgres, HOST 'db.example.com', DATABASE 'shop', USER 'koality',
#                         PASSWORD '${{PG_PASSWORD}}');
#  ATTACH '' AS shop (TYPE postgres, SECRET shop_db, READ_ONLY);

# The attached database the tables are in ("" for tables in DuckDB itself)
database_accessor: ""

# Apply to every check, unless a bundle or a check overrides them
defaults:
  # result_table: dqm.results   # append the results to this table
  filters:
    partition_date:
      column: order_date        # the date column; checks read the rows of one day
      value: yesterday          # or a date such as 2024-01-31; override per run with -o partition_date=...
      type: date

check_bundles:
  - name: orders
    defaults:
      table: sales.orders
    checks:
      - check_type: CountCheck  # at least 1 row on the day
        check_column: "*"
        lower_threshold: 1
      - check_type: NullRatioCheck
        check_column: customer_id
        upper_threshold: 0.01   # at most 1% NULLs
      - check_type: DuplicateCheck
        check_column: order_id
        upper_threshold: 0      # no duplicate order IDs
      - check_type: ValueSetCheck
        direction: values_in_set   # the share of rows whose status is one of these
        check_column: status
        value_set: [open, shipped, cancelled]
        lower_threshold: 1.0    # every status is one of these
      - check_type: RelCountChangeCheck
        check_column: "*"       # the day's rows compared with the average of the 7 days before
        rolling_days: 7
        lower_threshold: -0.5
        upper_threshold: 0.5
"""

# A column a check can name as it is; another one is quoted (see `_check_column`)
_PLAIN_COLUMN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
# A text column with at most this many distinct values gets a ValueSetCheck
_MAX_SET_VALUES = 10
_KEY_TYPES = ("VARCHAR", "BIGINT", "INTEGER", "HUGEINT", "SMALLINT", "UBIGINT", "UINTEGER", "UUID")
_PROFILE_TABLE = "koality_init_profile"
# A date column whose latest date is further ahead is a sentinel's (e.g. valid_to = 9999-12-31)
_MAX_DAYS_AHEAD = 366
# A day whose count fell by more than this against the days before isn't typical (e.g. an incomplete day)
_MAX_COUNT_DROP = 0.5


def _check_column(name: str) -> str:
    """Return the column `name` as a check names it: as it is if it's letters, digits and `_`, otherwise quoted.

    E.g. `"my col"` or `"order-id"`, which were left out (https://github.com/ottogroup/koality/issues/565); a name like
    a keyword is quoted where needed (https://github.com/ottogroup/koality/issues/306,
    https://github.com/ottogroup/koality/issues/305).
    """
    return name if _PLAIN_COLUMN.match(name) else quote_identifier(name)


def _date_columns(columns: dict[str, str], date_column: str | None) -> list[str]:
    """Return `date_column`, or else the table's DATE, DATETIME and TIMESTAMP columns, in order."""
    if date_column is not None:
        # Also quoted, as init names it in the configuration ("order date", or `order date` as in BigQuery); DuckDB
        # matches names case-insensitively
        if date_column.startswith(('"', "`")):
            try:
                parts = split_table_name(date_column)
            except ValueError:
                parts = []
            date_column = parts[0] if len(parts) == 1 else date_column
        match = next((name for name in columns if name.lower() == date_column.lower()), None)
        if match is None:
            msg = f"Column {date_column!r} not found; the columns are {', '.join(columns)}"
            raise KoalityError(msg)
        return [match]
    return [
        name
        for name, type_ in columns.items()
        # As the backend names the type (`Backend.column_types`), in any case: DATETIME is e.g. BigQuery's or MySQL's
        # name of a timestamp without a time zone; not a list of them (TIMESTAMP[], ARRAY<TIMESTAMP> starts otherwise)
        # (https://github.com/ottogroup/koality/issues/440)
        if (type_.upper() == "DATE" or type_.upper().startswith(("TIMESTAMP", "DATETIME"))) and not type_.endswith("]")
    ]


def _profile(
    duckdb_client: duckdb.DuckDBPyConnection,
    backend: Backend,
    table: str,
    where: str,
) -> list[dict[str, Any]]:
    """Copy the rows to profile into a TEMP table and return its `SUMMARIZE`, a mapping per column."""
    rows = backend.query(f"SELECT * FROM {backend.table_ref(table)} {where}")  # noqa: S608
    # A TEMP view rather than a replacement scan of a local variable, which a catalog table of that name would shadow;
    # register() creates it in the temp catalog, where create_view() would write it into the current database (USE)
    duckdb_client.register(f"{_PROFILE_TABLE}_rows", rows)
    duckdb_client.execute(f"CREATE OR REPLACE TEMP TABLE {_PROFILE_TABLE} AS SELECT * FROM {_PROFILE_TABLE}_rows")  # noqa: S608
    # A DATE column as a TIMESTAMP: DuckDB's SUMMARIZE raises for a date far from today (e.g. 9999-12-31 as valid_to)
    # (https://github.com/ottogroup/koality/issues/433); an extension's alias of VARCHAR (e.g. the mssql extension's
    # MSSQL_VARCHAR(30)) as VARCHAR, which SUMMARIZE then names it, so it's text (https://github.com/ottogroup/koality/issues/477)
    profile = duckdb_client.sql(f"SELECT * FROM {_PROFILE_TABLE}")  # noqa: S608
    columns = ", ".join(
        f"TRY_CAST({quoted} AS TIMESTAMP) AS {quoted}"
        if str(type_) == "DATE"
        else f"CAST({quoted} AS VARCHAR) AS {quoted}"
        if type_.id == "varchar" and str(type_) not in ("VARCHAR", "JSON")
        else quoted
        for name, type_ in zip(profile.columns, profile.types, strict=True)
        for quoted in ['"' + name.replace('"', '""') + '"']
    )
    summary = duckdb_client.sql(f"SUMMARIZE SELECT {columns} FROM {_PROFILE_TABLE}")  # noqa: S608
    return [dict(zip(summary.columns, row, strict=True)) for row in summary.fetchall()]


def _candidates(duckdb_client: duckdb.DuckDBPyConnection, stats: list[dict[str, Any]], date: str | None) -> list[dict]:
    """Return the checks to propose for the profiled columns, without thresholds."""
    checks: list[dict[str, Any]] = [{"check_type": "CountCheck", "check_column": "*"}]
    if date is not None:
        checks.append({"check_type": "RelCountChangeCheck", "check_column": "*", "rolling_days": 7})
    for column in stats:
        name, type_ = column["column_name"], column["column_type"]
        if name == date:
            continue
        check_column = _check_column(name)
        checks.append({"check_type": "NullRatioCheck", "check_column": check_column})
        count, distinct = column["count"], column["approx_unique"] or 0
        quoted = quote_identifier(name)
        if type_ == "VARCHAR" and 1 <= distinct <= _MAX_SET_VALUES:
            values = duckdb_client.execute(
                f"SELECT DISTINCT {quoted} FROM {_PROFILE_TABLE} WHERE {quoted} IS NOT NULL ORDER BY 1",  # noqa: S608
            ).fetchall()
            if len(values) <= _MAX_SET_VALUES:
                checks.append(
                    {
                        "check_type": "ValueSetCheck",
                        "direction": "values_in_set",
                        "check_column": check_column,
                        "value_set": [value for (value,) in values],
                    },
                )
        # A key-like column (about one distinct value per row), if it really is unique
        if type_ in _KEY_TYPES and float(column["null_percentage"] or 0) == 0 and distinct >= 0.9 * count:
            [(unique,)] = duckdb_client.execute(
                f"SELECT COUNT(DISTINCT {quoted}) = COUNT(*) FROM {_PROFILE_TABLE}",  # noqa: S608
            ).fetchall()
            if unique:
                checks.append({"check_type": "DuplicateCheck", "check_column": check_column})
    return checks


def _round_up(value: float) -> float:
    # Rounded first: 0.06 - 0.05 is 0.00999..., which would floor to 0.0 (so a threshold without a margin around the
    # value it must pass on is rounded with math.ceil/floor alone)
    return math.ceil(round(value * 100, 9)) / 100


def _round_down(value: float) -> float:
    return math.floor(round(value * 100, 9)) / 100


def _percent(value: float) -> str:
    """Return the share `value` as a whole percentage, but not 0% or 100% for a share that isn't, e.g. "nearly 100%"."""
    text = f"{value:.0%}"
    return f"nearly {text}" if text in ("0%", "100%") and value not in (0, 1) else text


def _thresholds(check_type: str, value: float) -> dict[str, float] | None:
    """Return thresholds around `value`, the check's result on the profiled rows, so the check passes on them.

    None if those thresholds couldn't fail, so the check isn't proposed (https://github.com/ottogroup/koality/issues/657):
    a NullRatioCheck's of a column that's NULL in (nearly) all rows (an upper threshold of 100%), a ValueSetCheck's of
    one whose values are (nearly) never in the set (a lower threshold of 0%). A RelCountChangeCheck of a day whose
    count fell by more than 99% (e.g. an incomplete day) gets only its upper threshold: its lower one would be -100%.
    """
    if check_type == "NullRatioCheck":
        # Below 100%, if the value is, so that a column that becomes always NULL fails
        upper = min(_round_up(value + 0.05), max(math.ceil(value * 100) / 100, 0.99)) if value > 0 else 0.0
        return {"upper_threshold": upper} if upper < 1 else None
    if check_type == "ValueSetCheck":
        lower = max(0.0, _round_down(value - 0.05)) if value < 1 else 1.0
        return {"lower_threshold": lower} if lower > 0 else None
    if check_type == "DuplicateCheck":
        return {"upper_threshold": value}
    if check_type == "CountCheck":
        return {"lower_threshold": max(1, math.floor(value / 2))}
    # RelCountChangeCheck: a change of up to ±50%, widened to include the profiled day's change
    upper = max(0.5, _round_up(value + 0.1))
    if value < -0.99:  # noqa: PLR2004 - its lower threshold would be -100%, which a count can't fall below
        return {"upper_threshold": upper}
    # At most a drop of 99%, which still fails (e.g. for -0.899, whose -0.999 would floor to -1.0)
    return {"lower_threshold": max(-0.99, min(-0.5, _round_down(value - 0.1))), "upper_threshold": upper}


def _not_proposed(check: dict[str, Any], value: float, day: str | None) -> str:
    """Return the note that `check` isn't proposed, or a RelCountChangeCheck has no lower threshold (`_thresholds`).

    `value` is its result on the profiled rows.
    """
    if check["check_type"] == "NullRatioCheck":
        return f"{check['check_column']}: NULL in {_percent(value)} of the profiled rows, no NullRatioCheck proposed"
    if check["check_type"] == "ValueSetCheck":
        values = len(check["value_set"])
        return (
            f"{check['check_column']}: {'its value' if values == 1 else f'one of its {values} values'} in "
            f"{_percent(value)} of the profiled rows (the others are NULL), no ValueSetCheck proposed"
        )
    return (
        f"{day} has {_percent(-value)} fewer rows than the average of the 7 days before, the RelCountChangeCheck has "
        "no lower_threshold"
    )


def _column_types(backend: Backend, table: str) -> dict[str, str]:
    """Return `table`'s columns with their types, from the source's metadata if it can be read.

    BigQuery bills a `SELECT * ... LIMIT 0` as a scan of the whole table, so the types come from `column_types`
    (BigQuery's INFORMATION_SCHEMA) (https://github.com/ottogroup/koality/issues/191), without its pseudo-columns,
    which `SELECT *` doesn't return. If the metadata can't be read (e.g. without access to the dataset's, or a table
    named in another case than INFORMATION_SCHEMA lists it), they come from the `SELECT * ... LIMIT 0`, as before.
    """
    try:
        types = backend.column_types(table)
    except (duckdb.Error, KoalityError) as e:
        log.warning(
            "Could not read the column types of %s from its metadata (%s), reading them from a query",
            table,
            backend.masked(e),
        )
        relation = backend.query(f"SELECT * FROM {backend.table_ref(table)} LIMIT 0")  # noqa: S608
        return dict(zip(relation.columns, map(str, relation.types), strict=True))
    return {name: type_ for name, type_ in types.items() if name.upper() not in backend.pseudo_columns}


def _choose_date(
    backend: Backend,
    table: str,
    dates: list[str],
    *,
    given: bool = False,
) -> tuple[str | None, str | None, str]:
    """Return the date column of `dates` to profile, its latest date and the WHERE selecting it (or None, None, "").

    The first with a date that's not far ahead: one that's always NULL (e.g. deleted_at), whose dates can't be read,
    or whose latest is a sentinel (valid_to = 9999-12-31) is passed over; if all are, the latest date that isn't far
    ahead of the first one that has such a date is profiled, else the first one's latest (see `_not_far_ahead`). If
    none has a date, there's none, and the whole table is profiled (https://github.com/ottogroup/koality/issues/560),
    unless the date column was `given` (--date_column) or one's dates couldn't be read (it may have had some): that's
    an error.
    """
    found: list[tuple[str | None, str | None, str]] = []
    # Of a date column whose latest date is far ahead, the latest that isn't
    earlier: list[tuple[str | None, str | None, str]] = []
    unread = False
    ahead = (dt.datetime.now(tz=dt.UTC).date() + dt.timedelta(days=_MAX_DAYS_AHEAD)).isoformat()
    for candidate in dates:
        # Quoted if named like a keyword (https://github.com/ottogroup/koality/issues/306)
        dialect = backend.for_table(table)
        date_expression = dialect.date_column(dialect.column(_check_column(candidate)))
        # Not DuckDB's (or Postgres') infinite dates, which Python reads as 0001-01-01 and 9999-12-31, a date no
        # row has then (https://github.com/ottogroup/koality/issues/717)
        dated = f"{date_expression} BETWEEN {backend.date_literal('0001-01-01')} AND"
        try:
            [(latest, latest_not_ahead)] = backend.query(
                f"SELECT MAX(CASE WHEN {dated} {backend.date_literal('9999-12-31')} THEN {date_expression} END), "  # noqa: S608
                f"MAX(CASE WHEN {dated} {backend.date_literal(ahead)} THEN {date_expression} END) "
                f"FROM {backend.table_ref(table)}",
            ).fetchall()
        except duckdb.Error as e:
            if len(dates) == 1:
                raise
            log.warning("Could not read the dates of %s.%s, passing it over: %s", table, candidate, backend.masked(e))
            unread = True
            continue
        for latest_date, choices in ((latest, found), (latest_not_ahead, earlier)):
            if latest_date is not None:
                day = latest_date.isoformat() if isinstance(latest_date, dt.date) else str(latest_date)
                choices.append((candidate, day, f"WHERE {date_expression} = {backend.date_literal(day)}"))
    if found:
        return _not_far_ahead(found, earlier, ahead, given=given)
    if dates:
        msg = f"Table {table!r} has no rows with a date in {', '.join(map(repr, dates))}"
        if unread:
            msg += (
                " whose dates could be read (see the warnings); name its date column with --date_column, or profile "
                "all rows with --no_date_column"
            )
        if given or unread:
            raise KoalityError(msg)
        log.warning("%s, so no date column: profiling all rows", msg)
    return None, None, ""


def _not_far_ahead(
    found: list[tuple[str | None, str | None, str]],
    earlier: list[tuple[str | None, str | None, str]],
    ahead: str,
    *,
    given: bool = False,
) -> tuple[str | None, str | None, str]:
    """Return the first of `found` (date columns with their latest date) whose date isn't after `ahead`.

    If there's none, the first of `earlier` (their latest dates that aren't), rather than a sentinel's or a typo's
    (e.g. 9999-12-31) (https://github.com/ottogroup/koality/issues/658); else the first of `found`. The warning of it
    doesn't advise --date_column if the date column was `given` with it.
    """
    choice = next((choice for choice in found if (choice[1] or "") <= ahead), None)
    if choice is not None:
        return choice
    # Not advising the option given
    hint = "profile all rows with --no_date_column"
    if not given:
        hint = f"name the date column with --date_column, or {hint}"
    if not earlier:
        log.warning(
            "The latest date in %r is %s, far ahead, and it has no other date: profiling its rows (or %s)",
            found[0][0],
            found[0][1],
            hint,
        )
        return found[0]
    column, day, where = earlier[0]
    log.warning(
        "The latest date in %r is %s, far ahead: profiling the rows of %s instead (or %s)",
        column,
        next(latest for candidate, latest, _ in found if candidate == column),
        day,
        hint,
    )
    return column, day, where


def propose_config(
    duckdb_client: duckdb.DuckDBPyConnection,
    *,
    table: str,
    database_setup: str = "",
    database_accessor: str = "",
    date_column: str | None = None,
    no_date_column: bool = False,
    name: str | None = None,
    extensions: list[ExtensionConfig] | None = None,
    masked_values: Iterable[str] = (),
    notes: list[str] | None = None,
) -> tuple[dict[str, Any], str | None]:
    """Return a configuration with checks proposed from `table`'s data, and the date its rows were profiled on.

    `duckdb_client` must have loaded `extensions` and run `database_setup` already (both are only written into the
    configuration). With a date column (`date_column`, or else the table's first DATE, DATETIME or TIMESTAMP column
    with a date),
    the rows of its latest date are profiled, and the configuration's date filter selects that date; without one (or
    with `no_date_column`), the whole table. The proposed checks
    (a `CountCheck`, a `RelCountChangeCheck` with a date column, a `NullRatioCheck` per column, a `ValueSetCheck`
    per text column with few values, a `DuplicateCheck` per unique key-like column) are run with koality on those
    rows, and each gets thresholds around its result, so the configuration passes on the data it was generated from;
    one whose thresholds couldn't fail isn't proposed, but named in a note appended to `notes`, if given (e.g. a
    NullRatioCheck of a column that's always NULL there, https://github.com/ottogroup/koality/issues/657).
    `masked_values` (database_setup's variable values) are masked in what's logged, as by `CheckExecutor`
    (https://github.com/ottogroup/koality/issues/469).

    Raises:
        KoalityError: If the table can't be read or has no rows, or `date_column` doesn't exist or has no date.
        ValueError: If both `date_column` and `no_date_column` are given.
        duckdb.Error: If a query fails.

    """
    provider = identify_database_provider(duckdb_client, database_accessor) if database_accessor else None
    backend = backend_for(duckdb_client, database_accessor, provider)
    masked_values = (masked_values,) if isinstance(masked_values, str) else tuple(masked_values)
    backend.masked_values = masked_values
    if no_date_column and date_column is not None:
        msg = "Give either a date column or none"
        raise ValueError(msg)
    dates = [] if no_date_column else _date_columns(_column_types(backend, table), date_column)
    date, day, where = _choose_date(backend, table, dates, given=date_column is not None)
    stats = _profile(duckdb_client, backend, table, where)
    if not stats or not stats[0]["count"]:
        msg = f"Table {table!r} has no rows to profile"
        raise KoalityError(msg)
    candidates = _candidates(duckdb_client, stats, date)

    defaults: dict[str, Any] = {}
    if date is not None:
        defaults["filters"] = {"partition_date": {"column": _check_column(date), "value": day, "type": "date"}}
    # The table's own name, also of a quoted one with a dot (https://github.com/ottogroup/koality/issues/768)
    bundle = bundle_names([table])[0]
    config = {
        "name": name or f"{bundle}-checks",
        "extensions": [
            extension.name if extension.repository is None else extension.model_dump() for extension in extensions or []
        ],
        "database_setup": database_setup,
        "database_accessor": database_accessor,
        "defaults": defaults,
        "check_bundles": [{"name": bundle, "defaults": {"table": table}, "checks": candidates}],
    }
    # monitor_only: the candidates have no thresholds yet, they only measure (and aren't rejected for it)
    profiling = {**config, "defaults": {**defaults, "monitor_only": True}}
    executor = CheckExecutor(
        Config.model_validate(profiling),
        duckdb_client=duckdb_client,
        masked_values=masked_values,
    )
    executor.run()
    checks = []
    for check, result in zip(candidates, executor.result_dicts, strict=True):
        if result.get("RESULT") == "ERROR" or result.get("VALUE") is None:
            continue  # e.g. a column type the check can't handle: not proposed
        value = float(result["VALUE"])
        if check["check_type"] == "RelCountChangeCheck" and value < -_MAX_COUNT_DROP:
            log.warning(
                "%s has %s fewer rows than the average of the 7 days before (it may be incomplete): the checks' "
                "thresholds are set from it. Review them, or generate the configuration again once the day is loaded.",
                day,
                _percent(-value),
            )
        thresholds = _thresholds(check["check_type"], value)
        if thresholds is None or (check["check_type"] == "RelCountChangeCheck" and "lower_threshold" not in thresholds):
            note = _not_proposed(check, value, day)
            if notes is not None:
                notes.append(note)
            else:
                log.warning("%s", note)
        if thresholds is not None:
            checks.append({**check, **thresholds})
    config["check_bundles"][0]["checks"] = checks
    return config, day


def matching_tables(
    duckdb_client: duckdb.DuckDBPyConnection,
    database_accessor: str,
    patterns: Iterable[str],
    excluded: Iterable[str] = (),
) -> list[str]:
    """Return the tables of the database (`database_accessor`'s, DuckDB's without) matching one of `patterns`.

    The tables come from `Backend.tables` (e.g. `sales.orders`), and a pattern is a glob of their `schema.table`, in
    any case (`sales.*`, `*.orders`), or with two dots also of their `database.schema.table` (a BigQuery table of
    another project, `my-project.sales.*`); those matching one of `excluded` are left out
    (https://github.com/ottogroup/koality/issues/632).

    Raises:
        NotImplementedError: If the database's backend can't list its tables.
        duckdb.Error | KoalityError: If they can't be listed, e.g. a pattern for BigQuery that names no dataset.

    """
    provider = identify_database_provider(duckdb_client, database_accessor) if database_accessor else None
    backend = backend_for(duckdb_client, database_accessor, provider)
    patterns, excluded = list(patterns), list(excluded)

    def matches(table: str, globs: list[str]) -> bool:
        # schema.table, also of a table named with its database (`Backend.tables`), in any case, as DuckDB's names
        parts = split_table_name(table)
        name, full = ".".join(parts[-2:]).lower(), ".".join(parts).lower()
        return any(
            fnmatch.fnmatchcase(name, glob.lower()) or (glob.count(".") > 1 and fnmatch.fnmatchcase(full, glob.lower()))
            for glob in globs
        )

    return [table for table in backend.tables(patterns) if matches(table, patterns) and not matches(table, excluded)]


def bundle_names(tables: list[str]) -> list[str]:
    """Return a bundle name per table: its name without the schema, or if two tables share it, its whole name.

    Each run of other characters than letters (also non-ASCII ones), digits and _ as _ (e.g. `sales_orders`), so that
    `-o check_bundles.<name>` can name it, and numbered if that's still another table's (`orders_2`).

    Examples:
        >>> bundle_names(["sales.orders", "archive.orders", 'sales."my customers"', "main.sales_orders", "größe"])
        ['sales_orders', 'archive_orders', 'my_customers', 'sales_orders_2', 'größe']

    """

    def plain(parts: list[str]) -> str:
        return re.sub(r"\W+", "_", ".".join(parts))

    short = [plain(split_table_name(table)[-1:]) for table in tables]
    names: list[str] = []
    for table, own in zip(tables, short, strict=True):
        name = own if short.count(own) == 1 else plain(split_table_name(table))
        unique, number = name, 2
        while unique in names:
            unique, number = f"{name}_{number}", number + 1
        names.append(unique)
    return names


def default_schema(duckdb_client: duckdb.DuckDBPyConnection, database_accessor: str) -> str | None:
    """Return the schema a table without one is in, of `database_accessor`'s database; see `Backend.default_schema`."""
    provider = identify_database_provider(duckdb_client, database_accessor) if database_accessor else None
    return backend_for(duckdb_client, database_accessor, provider).default_schema()


def stored_name(
    duckdb_client: duckdb.DuckDBPyConnection,
    database_accessor: str,
) -> Callable[[str], tuple[str, ...] | None]:
    """Return `Backend.stored_name` of `database_accessor`'s database, for `same_tables_once`."""
    provider = identify_database_provider(duckdb_client, database_accessor) if database_accessor else None
    return backend_for(duckdb_client, database_accessor, provider).stored_name


def same_tables_once(
    tables: Iterable[str],
    database_accessor: str = "",
    schema: str | None = "main",
    stored_name: Callable[[str], tuple[str, ...] | None] = lambda _: None,
) -> list[str]:
    """Return `tables` without the repeats of a table written otherwise.

    By its name as the source stores it (`stored_name`), or if that's None (the default), as DuckDB's catalog resolves
    them: with or without the database's default `schema` (see `default_schema`) and the `database_accessor`
    (`shop.orders` is `orders` of the database shop), in any case; the table's own name as written, as a source may hold
    `Orders` and `orders` both.

    Examples:
        >>> same_tables_once(
        ...     ["orders", "main.orders", "MAIN.orders", "Orders", "sales.orders", '"sales".orders', "shop.orders"],
        ...     "shop",
        ... )
        ['orders', 'Orders', 'sales.orders']

    """
    seen: dict[tuple[str, ...], str] = {}
    for table in tables:
        try:
            stored = stored_name(table)
            parts = split_table_name(table)
        except ValueError:
            # Not a table name: profiling it fails, and leaves it out
            stored, parts = None, [table]
        if stored is not None:
            seen.setdefault(stored, table)
            continue
        if len(parts) > 1 and database_accessor and parts[0].lower() == database_accessor.lower():
            parts = parts[1:]
        if len(parts) == 2 and schema is not None and parts[0].lower() == schema.lower():  # noqa: PLR2004
            parts = parts[1:]
        seen.setdefault((*(part.lower() for part in parts[:-1]), parts[-1]), table)
    return list(seen.values())


def combine_configs(configs: list[dict[str, Any]], name: str) -> dict[str, Any]:
    """Return one configuration of the bundles of `configs` (each of `propose_config`), named `name`.

    Each bundle takes its configuration's date filter into its own defaults, and the names of `bundle_names`.
    """
    tables = [config["check_bundles"][0]["defaults"]["table"] for config in configs]
    bundles = []
    for config, bundle_name in zip(configs, bundle_names(tables), strict=True):
        bundle = config["check_bundles"][0]
        defaults = {**bundle["defaults"], **config["defaults"]}
        bundles.append({**bundle, "name": bundle_name, "defaults": defaults})
    return {**configs[0], "name": name, "defaults": {}, "check_bundles": bundles}
