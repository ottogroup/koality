# Copyright (c) 2026 koality maintainers
"""Generate a starter configuration: a commented template, or checks proposed from a table's data."""

import datetime as dt
import logging
import math
import re
from collections.abc import Iterable
from typing import Any

import duckdb

from koality.backends import Backend, backend_for
from koality.exceptions import KoalityError
from koality.executor import CheckExecutor
from koality.models import SCHEMA_URL, Config, ExtensionConfig
from koality.utils import identify_database_provider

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

# A column koality can name in a check as it is (no quoting, no dots for struct fields)
_PLAIN_COLUMN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
# A text column with at most this many distinct values gets a ValueSetCheck
_MAX_SET_VALUES = 10
_KEY_TYPES = ("VARCHAR", "BIGINT", "INTEGER", "HUGEINT", "SMALLINT", "UBIGINT", "UINTEGER", "UUID")
_PROFILE_TABLE = "koality_init_profile"
# A date column whose latest date is further ahead is a sentinel's (e.g. valid_to = 9999-12-31)
_MAX_DAYS_AHEAD = 366


def _plain_column(name: str) -> bool:
    """Return whether a check can name `name` as it is: letters, digits and `_`.

    A name like a keyword is quoted where needed (https://github.com/ottogroup/koality/issues/306,
    https://github.com/ottogroup/koality/issues/305).
    """
    return bool(_PLAIN_COLUMN.match(name))


def _date_columns(columns: dict[str, str], date_column: str | None) -> list[str]:
    """Return `date_column`, or else the table's DATE, DATETIME and TIMESTAMP columns, in order."""
    if date_column is not None:
        # DuckDB matches column names case-insensitively
        match = next((name for name in columns if name.lower() == date_column.lower()), None)
        if match is None:
            msg = f"Column {date_column!r} not found; the columns are {', '.join(columns)}"
            raise KoalityError(msg)
        if not _plain_column(match):
            msg = (
                f"Column {match!r} can't be koality init's date column: checks name columns as they are, so only "
                "letters, digits and _"
            )
            raise KoalityError(msg)
        return [match]
    # Only a column a check can name as it is (see `_plain_column`)
    return [
        name
        for name, type_ in columns.items()
        # As the backend names the type (`Backend.column_types`), in any case: DATETIME is e.g. BigQuery's or MySQL's
        # name of a timestamp without a time zone; not a list of them (TIMESTAMP[], ARRAY<TIMESTAMP> starts otherwise)
        # (https://github.com/ottogroup/koality/issues/440)
        if (type_.upper() == "DATE" or type_.upper().startswith(("TIMESTAMP", "DATETIME")))
        and not type_.endswith("]")
        and _plain_column(name)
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
        if name == date or not _plain_column(name):
            continue
        checks.append({"check_type": "NullRatioCheck", "check_column": name})
        count, distinct = column["count"], column["approx_unique"] or 0
        if type_ == "VARCHAR" and 1 <= distinct <= _MAX_SET_VALUES:
            values = duckdb_client.execute(
                f'SELECT DISTINCT "{name}" FROM {_PROFILE_TABLE} WHERE "{name}" IS NOT NULL ORDER BY 1',  # noqa: S608
            ).fetchall()
            if len(values) <= _MAX_SET_VALUES:
                checks.append(
                    {
                        "check_type": "ValueSetCheck",
                        "direction": "values_in_set",
                        "check_column": name,
                        "value_set": [value for (value,) in values],
                    },
                )
        # A key-like column (about one distinct value per row), if it really is unique
        if type_ in _KEY_TYPES and float(column["null_percentage"] or 0) == 0 and distinct >= 0.9 * count:
            [(unique,)] = duckdb_client.execute(
                f'SELECT COUNT(DISTINCT "{name}") = COUNT(*) FROM {_PROFILE_TABLE}',  # noqa: S608
            ).fetchall()
            if unique:
                checks.append({"check_type": "DuplicateCheck", "check_column": name})
    return checks


def _round_up(value: float) -> float:
    return math.ceil(value * 100) / 100


def _round_down(value: float) -> float:
    return math.floor(value * 100) / 100


def _thresholds(check_type: str, value: float) -> dict[str, float]:
    """Return thresholds around `value`, the check's result on the profiled rows, so the check passes on them."""
    if check_type == "NullRatioCheck":
        return {"upper_threshold": min(1.0, _round_up(value + 0.05)) if value > 0 else 0.0}
    if check_type == "ValueSetCheck":
        return {"lower_threshold": max(0.0, _round_down(value - 0.05)) if value < 1 else 1.0}
    if check_type == "DuplicateCheck":
        return {"upper_threshold": value}
    if check_type == "CountCheck":
        return {"lower_threshold": max(1, math.floor(value / 2))}
    # RelCountChangeCheck: a change of up to ±50%, widened to include the profiled day's change
    return {"lower_threshold": min(-0.5, _round_down(value - 0.1)), "upper_threshold": max(0.5, _round_up(value + 0.1))}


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


def _choose_date(backend: Backend, table: str, dates: list[str]) -> tuple[str | None, str | None, str]:
    """Return the date column of `dates` to profile, its latest date and the WHERE selecting it (or None, None, "").

    The first with a date that's not far ahead: one that's always NULL (e.g. deleted_at), whose dates can't be read,
    or whose latest is a sentinel (valid_to = 9999-12-31) is passed over, unless it's the only one.
    """
    found: list[tuple[str | None, str | None, str]] = []
    for candidate in dates:
        # Quoted if named like a keyword (https://github.com/ottogroup/koality/issues/306)
        date_expression = backend.date_column(backend.column(candidate))
        try:
            [(latest,)] = backend.query(
                f"SELECT MAX({date_expression}) FROM {backend.table_ref(table)}",  # noqa: S608
            ).fetchall()
        except duckdb.Error as e:
            if len(dates) == 1:
                raise
            log.warning("Could not read the dates of %s.%s, passing it over: %s", table, candidate, backend.masked(e))
            continue
        if latest is not None:
            day = latest.isoformat() if isinstance(latest, dt.date) else str(latest)
            found.append((candidate, day, f"WHERE {date_expression} = {backend.date_literal(day)}"))
    ahead = (dt.datetime.now(tz=dt.UTC).date() + dt.timedelta(days=_MAX_DAYS_AHEAD)).isoformat()
    if found:
        return next((choice for choice in found if (choice[1] or "") <= ahead), found[0])
    if dates:
        msg = f"Table {table!r} has no rows with a date in {', '.join(map(repr, dates))}"
        raise KoalityError(msg)
    return None, None, ""


def propose_config(
    duckdb_client: duckdb.DuckDBPyConnection,
    *,
    table: str,
    database_setup: str = "",
    database_accessor: str = "",
    date_column: str | None = None,
    name: str | None = None,
    extensions: list[ExtensionConfig] | None = None,
    masked_values: Iterable[str] = (),
) -> tuple[dict[str, Any], str | None]:
    """Return a configuration with checks proposed from `table`'s data, and the date its rows were profiled on.

    `duckdb_client` must have loaded `extensions` and run `database_setup` already (both are only written into the
    configuration). With a date column (`date_column`, or else the table's first DATE, DATETIME or TIMESTAMP column
    with a date),
    the rows of its latest date are profiled, and the configuration's date filter selects that date; without one, the
    whole table. The proposed checks
    (a `CountCheck`, a `RelCountChangeCheck` with a date column, a `NullRatioCheck` per column, a `ValueSetCheck`
    per text column with few values, a `DuplicateCheck` per unique key-like column) are run with koality on those
    rows, and each gets thresholds around its result, so the configuration passes on the data it was generated from.
    `masked_values` (database_setup's variable values) are masked in what's logged, as by `CheckExecutor`
    (https://github.com/ottogroup/koality/issues/469).

    Raises:
        KoalityError: If the table can't be read or has no rows, or `date_column` doesn't exist.
        duckdb.Error: If a query fails.

    """
    provider = identify_database_provider(duckdb_client, database_accessor) if database_accessor else None
    backend = backend_for(duckdb_client, database_accessor, provider)
    masked_values = (masked_values,) if isinstance(masked_values, str) else tuple(masked_values)
    backend.masked_values = masked_values
    dates = _date_columns(_column_types(backend, table), date_column)
    date, day, where = _choose_date(backend, table, dates)
    stats = _profile(duckdb_client, backend, table, where)
    if not stats or not stats[0]["count"]:
        msg = f"Table {table!r} has no rows to profile"
        raise KoalityError(msg)
    candidates = _candidates(duckdb_client, stats, date)

    defaults: dict[str, Any] = {}
    if date is not None:
        defaults["filters"] = {"partition_date": {"column": date, "value": day, "type": "date"}}
    bundle = table.rsplit(".", 1)[-1]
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
        checks.append({**check, **_thresholds(check["check_type"], float(result["VALUE"]))})
    config["check_bundles"][0]["checks"] = checks
    return config, day
