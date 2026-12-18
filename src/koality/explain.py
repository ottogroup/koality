# Copyright (c) 2026 koality maintainers
"""Explain a configuration without running it: its checks, their filters and thresholds, and the SQL a run executes."""

import contextlib
import functools
import json
import math
import textwrap
from collections.abc import Callable, Collection
from typing import Any, Literal, cast

import duckdb

from koality.backends import Backend, backend_for
from koality.checks import CheckOrigin, DataQualityCheck, SchemaCheck, SourceQueryCheck, TwoTableCheck
from koality.exceptions import DatabaseError
from koality.executor import (
    CheckExecutor,
    Selection,
    _date_window_days,
    _groups_of,
    _inexact_readers,
    _required_columns,
    aggregate_staging,
    check_groups,
    configured_check,
    copy_parts,
    create_checks,
    data_requirements,
    direct_copy_query,
    direct_copy_ref,
    fetch_parts,
    fetch_query,
    fetched_columns,
    fetched_names,
    fetches_remote_rows,
    fetches_source_rows,
    remote_fetch,
    remote_staging,
    schema_staging,
    source_fetch,
    source_query_staging,
    staged_parts,
)
from koality.models import Config
from koality.utils import format_bytes, format_sql, mask_values, sql_literal

#: The staging catalog named in the checks' queries; a run's catalog adds a unique suffix
STAGING_CATALOG = "koality_stage"


def _sql(query: str) -> str:
    """Return `query` for display, re-indented by clause and bracket depth (see `koality.utils.format_sql`)."""
    return format_sql(query)


def _threshold(value: float) -> float | None:
    """Return `value`, or None for an unbounded (infinite) threshold."""
    return None if math.isinf(value) else value


def _filters(check: DataQualityCheck, configured: Collection[str]) -> dict[str, Any]:
    """Return the check's filters by name; `configured` are the names of its config's date filters."""
    if isinstance(check, TwoTableCheck):
        return {"left": check.filters_left, "right": check.filters_right}
    # Rolling checks (e.g. RelCountChangeCheck) move their date filter out of `filters` into their date window:
    # show it under its configured name (e.g. partition_date), which -o overwrites use
    if check.date_filter and check.date_filter not in check.filters.values():
        name = next((name for name in configured if name not in check.filters), "date_filter")
        return {**check.filters, name: check.date_filter}
    return check.filters


def _plan(backend: Backend, query: str) -> dict[str, Any]:
    """Return the backend's plan of `query` (see `Backend.plan`), or why it can't be planned, e.g. a missing column.

    With the bytes the query would process and is billed for, if the source says (see `Backend.plan_estimate`).
    """
    try:
        plan, processed = backend.plan_estimate(query)
    except duckdb.InterruptException:
        raise
    except (duckdb.Error, DatabaseError) as e:
        return {"plan": None, "plan_error": str(e)}
    if processed is None:
        return {"plan": plan}
    # A query that processes nothing (e.g. answered from BigQuery's cache) isn't billed the minimum
    billed = max(processed, backend.min_billed_bytes) if processed else 0
    return {"plan": plan, "bytes_processed": processed, "bytes_billed": billed}


def _cost(explanation: dict[str, Any], price_per_tib: float | None) -> dict[str, Any] | None:
    """Return the bytes the planned queries would process and be billed for, and their cost at `price_per_tib`.

    None if no plan says its bytes (e.g. DuckDB's); `unestimated_queries` are those planned without bytes or that
    couldn't be planned (https://github.com/ottogroup/koality/issues/405).
    """
    planned = [entry for entry in [*explanation["checks"], *explanation["fetch_queries"]] if "plan" in entry]
    sized = [entry for entry in planned if "bytes_processed" in entry]
    if not sized:
        return None
    billed = sum(entry["bytes_billed"] for entry in sized)
    return {
        "aggregate_at_source": explanation["aggregate_at_source"],
        "queries": len(sized),
        "unestimated_queries": len(planned) - len(sized),
        "bytes_processed": sum(entry["bytes_processed"] for entry in sized),
        "bytes_billed": billed,
        "price_per_tib": price_per_tib,
        "estimated_cost": None if price_per_tib is None else billed / 2**40 * price_per_tib,
    }


def failed_plans(explanation: dict[str, Any]) -> int:
    """Return how many of `explanation`'s queries couldn't be planned."""
    return sum("plan_error" in entry for entry in [*explanation["checks"], *explanation["fetch_queries"]])


def check_bundle_names(config: Config, bundles: Collection[str]) -> None:
    """Raise KoalityError if a bundle in `bundles` doesn't exist in `config`; kept for callers of earlier versions.

    `Selection.check` checks a whole selection.
    """
    Selection(bundles=bundles).check(config, allow_empty=True)


def explain(
    config: Config,
    executor: CheckExecutor | None = None,
    *,
    bundles: Collection[str] = (),
    check_types: Collection[str] = (),
    tags: Collection[str] = (),
    exclude_tags: Collection[str] = (),
    price_per_tib: float | None = None,
    compare_aggregate_at_source: bool = False,
) -> dict[str, Any]:
    """Return what a run of `config` does, per check and per source table, without reading data.

    Without `executor`, the SQL is written by the default (DuckDB) backend and no database is contacted. With
    a connected `executor` (whose `database_setup` ran), it is written by the attached database's backend, and
    the queries that read the source (the fetch queries, or without a database_accessor the checks' queries) get
    DuckDB's plan (`EXPLAIN`, which doesn't run them) where DuckDB reads the source itself, or BigQuery's dry run.

    Args:
        config: The configuration, with overwrites applied.
        executor: An executor built from `config`, whose connection ran its setup, to write and plan the SQL for
            its database.
        bundles: Only explain the checks of these bundles (all if empty).
        check_types: Only explain checks of these types (all if empty).
        tags: Only explain checks with one of these tags (all if empty).
        exclude_tags: Don't explain checks with one of these tags.
        price_per_tib: With a connected `executor` whose plans say the bytes a query processes (BigQuery's dry
            runs), the price per TiB billed, to estimate the run's cost (`cost`).
        compare_aggregate_at_source: Also estimate the cost with `defaults.aggregate_at_source` the other way
            (`cost["compared"]`).

    Raises:
        KoalityError: If a bundle, check type or tag of the selection doesn't exist, or a check's settings
            don't work together.
        ValueError: If `executor` was built from another configuration than `config`.

    The plans and their errors have `executor`'s `masked_values` masked, as they may repeat what `database_setup`
    attached; not the configuration's own text.

    """
    if executor is not None and executor.config is not config:
        msg = "executor must be built from config, or its SQL and plans would describe another configuration"
        raise ValueError(msg)
    selection = Selection(bundles, check_types, tags, exclude_tags)
    # One that selects no check is said so (`to_text`)
    selection.check(config, allow_empty=True)
    if executor is not None:
        explanation = _explain_connected(config, executor, selection, price_per_tib)
        if compare_aggregate_at_source and explanation["cost"] is not None:
            config.defaults.aggregate_at_source = not config.defaults.aggregate_at_source
            try:
                compared = _explain_connected(config, executor, selection, price_per_tib)
            finally:
                config.defaults.aggregate_at_source = not config.defaults.aggregate_at_source
            explanation["cost"]["compared"] = compared["cost"]
        for entry in [*explanation["checks"], *explanation["fetch_queries"]]:
            for key in ("plan", "plan_error"):
                if entry.get(key):
                    entry[key] = mask_values(entry[key], executor.masked_values)
        return explanation
    # Only to write SQL in DuckDB's dialect: the in-memory database has no tables and nothing is read
    client = duckdb.connect()
    try:
        backend = backend_for(client, config.database_accessor, None)
        checks = create_checks(config)
        return _explain(
            config,
            checks,
            backend,
            connected=False,
            selection=selection,
            backend_of=lambda accessor: backend_for(client, accessor, None),
        )
    finally:
        client.close()


def _explain_connected(
    config: Config,
    executor: CheckExecutor,
    selection: Selection,
    price_per_tib: float | None,
) -> dict[str, Any]:
    """Return the explanation of `config` with `executor`'s database, and the estimate of its cost."""
    checks = create_checks(config, executor.database_provider)
    explanation = _explain(
        config,
        checks,
        executor.backend,
        connected=True,
        selection=selection,
        backend_of=executor.backend_of,
    )
    explanation["cost"] = _cost(explanation, price_per_tib)
    if not config.time_zone:
        # The session's as database_setup left it, which may have set one; without ICU (no time zones) none to read
        with contextlib.suppress(duckdb.Error):
            # All rows: DuckDB blocks the connection until they're fetched (https://github.com/ottogroup/koality/issues/844)
            ((explanation["time_zone"],),) = executor.duckdb_client.execute(
                "SELECT current_setting('TimeZone')",
            ).fetchall()
    return explanation


def _explain(  # noqa: C901
    config: Config,
    checks: list[DataQualityCheck],
    backend: Backend,
    *,
    connected: bool,
    selection: Selection,
    backend_of: Callable[[str], Backend],
) -> dict[str, Any]:
    # Only the selected checks are staged and fetched for, as in a run of them
    # (https://github.com/ottogroup/koality/issues/642)
    checks = [
        check
        for check in checks
        if selection.selects(cast("CheckOrigin", check.origin).bundle, configured_check(config, check))
    ]
    # With a database_accessor, a run fetches the source rows into a staging catalog and the checks read them there
    fetched = bool(config.database_accessor)
    # With aggregate_at_source, the aggregate checks' values are computed at the source instead of fetching their rows
    aggregates = aggregate_staging(checks, backend) if fetched and config.defaults.aggregate_at_source else {}
    requirements = data_requirements(checks) if fetched else {}
    if connected:
        # As a run fetches them: only the diagnostics' key columns the table has
        requirements = {
            table: CheckExecutor._with_existing_key_columns(table, table_requirements, backend)  # noqa: SLF001
            for table, table_requirements in requirements.items()
        }
    # The names struct fields are fetched under, as a run names them (https://github.com/ottogroup/koality/issues/225)
    table_columns = {
        table: CheckExecutor._columns_fetched_with(table, table_requirements, backend) if connected else []  # noqa: SLF001
        for table, table_requirements in requirements.items()
    }
    names = {
        table: fetched_names(fetched_columns(table_requirements), table_columns[table])
        for table, table_requirements in requirements.items()
    }
    # The part of its table's fetch each filter group's rows are staged in (https://github.com/ottogroup/koality/issues/669)
    parts_of = {table: staged_parts(table_requirements) for table, table_requirements in requirements.items()}
    # A FreshnessCheck fetches only its latest value, a DateGapCheck its rows per day, into a staged table of its own
    source_queries = source_query_staging(checks) if fetched else {}
    # A SchemaCheck fetches its table's column types (`Backend.column_types`), which no fetch query lists
    if fetched:
        schema_staging(checks, backend)
    _name_remote_aggregates(checks)
    copies = {} if fetched else _name_copies(checks, backend)
    explained = []
    tables: dict[str, None] = {}
    # The staged latest values the selected checks read
    staged: set[str | None] = set()
    for check in checks:
        # Where it is in the config: an identifier filter's `each` makes a check per value
        # (https://github.com/ottogroup/koality/issues/538)
        check_config = configured_check(config, check)
        bundle, _, index = cast("CheckOrigin", check.origin)
        date_filters = [name for name, spec in check_config.filters.items() if spec.type == "date"]
        check_type = check_config.check_type
        if fetched:
            check.staging_catalog = STAGING_CATALOG
            check.fetched_names = {table: names.get(table, {}) for table in check.source_tables()}
            # The part of its table's fetch it reads (https://github.com/ottogroup/koality/issues/669)
            check.staged_parts = {
                table: parts_of[table][group]
                for table, group in check_groups(check).items()
                if group in parts_of.get(table, {})
            }
        if connected:
            _read_column_types(check, backend)
        check_tables = list(_required_columns(check, fetched=fetched))
        if isinstance(check, SourceQueryCheck):
            staged.add(check.staged_table)
        elif check.aggregate_table is not None:
            staged.add(check.aggregate_table)
        elif not isinstance(check, SchemaCheck):
            tables.update(dict.fromkeys(check_tables))
        remote = check.remote_sides if isinstance(check, TwoTableCheck) else []
        entry: dict[str, Any] = {
            "bundle": bundle,
            "index": index,
            "check_type": check_type,
            "name": check.name,
            "tables": _shown_tables(check, check_tables),
            "check_column": check.check_column,
            "lower_threshold": _threshold(check.lower_threshold),
            "upper_threshold": _threshold(check.upper_threshold),
            "monitor_only": check.monitor_only,
            "severity": check.severity,
            "missing_data": check.missing_data,
            # Set from the check's history in result_table when it runs (see koality.adaptive)
            "adaptive_thresholds": (
                check.adaptive_thresholds.model_dump() if check.adaptive_thresholds is not None else None
            ),
            "filters": _filters(check, date_filters),
            # Rolling checks also read the days before their date filter's day
            "date_window_days": _date_window_days(check) if check.date_filter else 0,
            "data_exists_query": _sql(check.assemble_data_exists_query()),
            "query": _sql(check.query),
            # A result per value it finds as it runs (https://github.com/ottogroup/koality/issues/538)
            "each": _each_entry(check),
        }
        if isinstance(check, SchemaCheck) and check.compares_previous:
            # Its expected columns are read from schema_table when it runs (https://github.com/ottogroup/koality/issues/631)
            entry["schema_changes"] = list(check.on)
        if connected and not fetched and not remote:
            # Without a database_accessor, the check's query reads the source tables itself (not the staged aggregate
            # of a table in another database, planned among the fetch queries); one reading a copy, which explain
            # doesn't stage, is planned on the table, to find its query's errors
            copies_read, check.staged_copies = check.staged_copies, {}
            entry.update(_plan(backend, check.query))
            check.staged_copies = copies_read
        explained.append(entry)

    # The rows of each table, and the source query's result of each FreshnessCheck and DateGapCheck
    sources: list[tuple[str, Callable[[], str]]] = (
        [
            (
                table if parts == 1 else f"{table} (part {part + 1} of {parts})",
                functools.partial(fetch_query, table, requirements[table], backend, table_columns.get(table, []), part),
            )
            for table in tables
            if fetched
            # Rows of other days that read other columns, a query each (https://github.com/ottogroup/koality/issues/669)
            for parts in [len(fetch_parts(requirements[table]))]
            for part in range(parts)
        ]
        + [
            (
                f"{check.table} ({'rows of ' * fetches_source_rows(check, backend)}{check.source_label}, as {name})",
                functools.partial(_source_query, check, backend, connected=connected),
            )
            for name, check in source_queries.items()
            if name in staged
        ]
        + [
            (f"{checks_of[0].table} (aggregates, as {name})", query)
            for name, (query, checks_of) in aggregates.items()
            if name in staged
        ]
    )
    fetch_queries = (
        ([_fetch_entry(table, query, backend, connected=connected) for table, query in sources] if fetched else [])
        + _copy_entries(copies, backend, connected=connected)
        + [
            _remote_entry(check, side, backend_of, connected=connected)
            for check in checks
            if isinstance(check, TwoTableCheck)
            for side in check.remote_sides
        ]
    )
    return {
        "backend": backend.type,
        "connected": connected,
        "database_accessor": config.database_accessor,
        "staging_catalog": STAGING_CATALOG if fetched else None,
        "aggregate_at_source": config.defaults.aggregate_at_source,
        # The DuckDB session's TimeZone while a run's checks run, on which their days of a TIMESTAMPTZ depend: without
        # a time_zone, that of koality's connection, unless database_setup sets another
        # (https://github.com/ottogroup/koality/issues/762)
        "time_zone": config.time_zone or "UTC",
        "time_zone_configured": bool(config.time_zone),
        # Unconnected, the checks computed at the source are those a DuckDB source computes, without the attached
        # database's type (https://github.com/ottogroup/koality/issues/607)
        "aggregates_assume_duckdb_source": not connected and any(name in staged for name in aggregates),
        "cost": None,
        "checks": explained,
        "fetch_queries": fetch_queries,
    }


def _each_entry(check: DataQualityCheck) -> dict[str, Any] | None:
    """Return how a check of an `each` with `value: "*"` finds its values, a result each; None for another check.

    Its filter and column, the most values it takes, and the query of its values: that of its aggregates if they're
    computed at the source (among the fetch queries), else its own, read in DuckDB.
    """
    if check.each_distinct is None:
        return None
    name, most = check.each_distinct
    # Of the table whose values it finds, e.g. a two-table check's left one (`identifier_sides`)
    (_, filters), *_ = check.identifier_sides()
    return {
        "filter": name,
        "column": filters[name].get("column"),
        "max_identifiers": most,
        "values_query": None if check.aggregate_table is not None else _sql(check.identifier_values_query(most + 1)),
        "aggregates": check.aggregate_table,
    }


def _name_remote_aggregates(checks: list[DataQualityCheck]) -> None:
    """Have each two-table check read what a run stages of its table in another database (e.g. an aggregate).

    https://github.com/ottogroup/koality/issues/370
    """
    for check, side, name in remote_staging(checks):
        check.remote_catalog = STAGING_CATALOG
        check.remote_staged[side] = name


def _name_copies(
    checks: list[DataQualityCheck],
    backend: Backend,
) -> dict[str, tuple[list[DataQualityCheck], set[frozenset]]]:
    """Have the checks read the rows a run without a database_accessor stages of their table; return those copies.

    Of a table whose source applies a check's filter or computes its query otherwise, by table, with the checks reading
    it and their filter groups (see `CheckExecutor._stage_direct_copies`, https://github.com/ottogroup/koality/issues/713,
    https://github.com/ottogroup/koality/issues/770, https://github.com/ottogroup/koality/issues/891).
    """
    copies = _inexact_readers(checks, backend)
    for position, (table, (table_readers, _)) in enumerate(copies.items()):
        for part, readers in copy_parts(table_readers):
            ref = direct_copy_ref(STAGING_CATALOG, f"{position}{part}" if part else position, table)[1]
            for check in readers:
                check.staged_copies = {**check.staged_copies, table: ref}
    return copies


def _copy_entries(
    copies: dict[str, tuple[list[DataQualityCheck], set[frozenset]]],
    backend: Backend,
    *,
    connected: bool,
) -> list[dict[str, Any]]:
    """Return the entries of the queries staging `copies` (see `_name_copies`), with the checks reading each."""
    entries = []
    for position, (table, (table_readers, _)) in enumerate(copies.items()):
        for part, readers in copy_parts(table_readers):
            index = f"{position}{part}" if part else position
            label = f"{table} (rows staged for its checks, as {direct_copy_ref('', index, table)[0]})"
            groups = _groups_of(table, readers)
            query = functools.partial(direct_copy_query, table, readers, groups, backend, columns_known=connected)
            entries.append(
                {**_fetch_entry(label, query, backend, connected=connected), "read_by": [c.name for c in readers]},
            )
    return entries


def _shown_tables(check: DataQualityCheck, check_tables: list[str]) -> list[str]:
    """Return the tables `check` reads: `check_tables`, and a two-table check's table in another database."""
    if not isinstance(check, TwoTableCheck):
        return check_tables
    remote = [check.left_table if side == "left" else check.right_table for side in check.remote_sides]
    return list(dict.fromkeys([*check_tables, *remote]))


def _source_query(check: SourceQueryCheck, backend: Backend, *, connected: bool) -> str:
    """Return the query a run sends to the source for `check`'s source query (see `executor.source_fetch`).

    Unconnected, without the table's columns, which a run looks up for an expression's (`executor._fetched_select`).
    """
    return source_fetch(check, backend, columns_known=connected)[0]


def _read_column_types(check: DataQualityCheck, backend: Backend) -> None:
    """Look up the types, at `backend`, of the columns `check`'s queries compare with a value, as a run compares them.

    Not if a table can't be read, which its plan says.
    """
    try:
        check.read_column_types(
            backend.duckdb_client,
            lambda table, column: backend.for_table(table).type_of(backend.column(column)),
        )
    except duckdb.InterruptException:
        raise
    except (duckdb.Error, DatabaseError):
        return


def _fetch_entry(table: str, query: Callable[[], str], backend: Backend, *, connected: bool) -> dict[str, Any]:
    """Return a fetch query's entry, with its plan if `connected`; a connected lookup's error is its plan_error."""
    try:
        # A connected DuckDB backend looks the table up (`table_ref`), which can fail, e.g. on a broken view
        sql = query()
    except duckdb.InterruptException:
        raise
    except (duckdb.Error, DatabaseError) as e:
        if not connected:
            raise
        return {"table": table, "query": None, "plan": None, "plan_error": str(e)}
    fetch: dict[str, Any] = {"table": table, "query": _sql(sql)}
    if connected:
        fetch.update(_plan(backend, sql))
    return fetch


def _remote_entry(
    check: TwoTableCheck,
    side: Literal["left", "right"],
    backend_of: Callable[[str], Backend],
    *,
    connected: bool,
) -> dict[str, Any]:
    """Return the entry of what a two-table check reads at a side's own database, planned there if `connected`.

    https://github.com/ottogroup/koality/issues/370
    """
    accessor = check.accessors[side]
    table = check.left_table if side == "left" else check.right_table
    label = f"{table} ({check.remote_result} of {check.name} at {accessor or 'DuckDB'})"
    try:
        backend = backend_of(accessor)
    except DatabaseError as e:
        if not connected:
            raise
        return {"table": label, "query": None, "plan": None, "plan_error": str(e)}
    if fetches_remote_rows(check, side, backend):
        label = f"{table} (rows read for {check.name} at {accessor or 'DuckDB'})"
    # The query a run sends (see `executor.remote_fetch`)
    query = functools.partial(remote_fetch, check, side, backend, columns_known=connected)
    return _fetch_entry(label, lambda: query()[0], backend, connected=connected)


def to_json(explanation: dict[str, Any], *, indent: int = 2) -> str:
    """Return `explanation` as JSON; values JSON lacks (e.g. dates in filters) are written as strings.

    Also an infinite or NaN number (e.g. a filter's `.inf`), as "Infinity", "-Infinity" or "NaN": JSON has no literal
    for them, and strict parsers reject Python's (https://github.com/ottogroup/koality/issues/439).
    """

    def finite(value: Any) -> Any:  # noqa: ANN401
        if isinstance(value, float) and not math.isfinite(value):
            return "NaN" if math.isnan(value) else ("Infinity" if value > 0 else "-Infinity")
        if isinstance(value, dict):
            return {key: finite(item) for key, item in value.items()}
        if isinstance(value, list | tuple):
            return [finite(item) for item in value]
        return value

    return json.dumps(finite(explanation), indent=indent, default=str, allow_nan=False)


def _block(title: str, text: str) -> list[str]:
    return [f"  {title}:", textwrap.indent(text, "    ")]


def _value_text(value: Any) -> str:  # noqa: ANN401
    if isinstance(value, list):
        return "[" + ", ".join(_value_text(item) for item in value) + "]"
    if isinstance(value, bool):
        return str(value).upper()
    # Dates and timestamps (e.g. unquoted in YAML) as their text, not their Python repr
    return repr(value) if isinstance(value, str | int | float) else repr(str(value))


def _filter_lines(filters: dict[str, Any], prefix: str = "", each: str | None = None) -> list[str]:
    lines = []
    for name, spec in filters.items():
        value, operator = spec.get("value"), spec.get("operator", "=")
        if name == each:
            lines.append(f"    {prefix}{name}: {spec.get('column')} = each value (identifier, a result per value)")
            continue
        # As in `assemble_where_statement`, an identifier without a column or a concrete value only names results
        if spec.get("type") == "identifier" and (
            "column" not in spec or value == "*" or (value is None and operator != "!=")
        ):
            lines.append(f"    {prefix}{name}: {value!r} (identifier, names the results only; not applied)")
            continue
        if spec.get("column") is None:
            lines.append(f"    {prefix}{name}: {_value_text(value)} (no column; not applied)")
            continue
        if value is None:
            condition = f"{spec.get('column')} IS {'NOT ' if operator == '!=' else ''}NULL"
        else:
            condition = f"{spec.get('column')} {operator} {_value_text(value)}"
        details = f" (type {spec['type']})" if spec.get("type") not in (None, "other") else ""
        lines.append(f"    {prefix}{name}: {condition}{details}")
    return lines


def _each_lines(each: dict[str, Any] | None) -> list[str]:
    """Return how a check of an `each` with `value: "*"` finds its values, a check per value, if it's one."""
    if each is None:
        return []
    line = (
        f"  Each: a result per distinct value of {each['column']} on the checked day (a two-table check's in its left "
        f"table), NULL included, at most {each['max_identifiers']} (more: one ERROR); each value's check is the one "
        f"below with {each['filter']} = the value (IS NULL for NULL)"
    )
    if each["values_query"] is None:
        return [f"{line}. The values come with the aggregates computed at the source ({each['aggregates']})"]
    return [f"{line}. The values query:", format_sql(each["values_query"], margin="    ")]


def _threshold_line(check: dict[str, Any]) -> str:
    if check["check_type"] == "IqrOutlierCheck":
        return "  Thresholds: computed from the data's interquartile range when the check runs"
    lower, upper = check["lower_threshold"], check["upper_threshold"]
    bounds = [f">= {lower}"] if lower is not None else []
    bounds += [f"<= {upper}"] if upper is not None else []
    line = f"  Passes if the result is {' and '.join(bounds)}" if bounds else "  Thresholds: none"
    return line + (f"\n{_adaptive_line(check['adaptive_thresholds'])}" if check["adaptive_thresholds"] else "")


def _result_lines(check: dict[str, Any]) -> list[str]:
    """Return how the check's result counts, if not as a failure of the run: monitor only, a warning, missing data."""
    lines = []
    if check.get("schema_changes"):
        lines.append(
            f"  Expected: the table's columns at the last run, from schema_table (the query shows none); counts "
            f"those {', '.join(check['schema_changes'])}",
        )
    if check["monitor_only"]:
        lines.append("  Monitor only: the result isn't compared to the thresholds")
    elif check["severity"] == "warning":
        lines.append("  Severity: warning (crossing the thresholds warns, WARN, without failing the run)")
    if check["missing_data"] == "warn":
        lines.append("  Missing data: warns (WARN) without failing the run")
    elif check["missing_data"] == "pass":
        lines.append("  Missing data: the check runs on no rows; without a value, it passes")
    return lines


def _adaptive_line(adaptive: dict[str, Any]) -> str:
    sides = {"both": "thresholds", "upper": "upper threshold", "lower": "lower threshold"}[adaptive["how"]]
    factor = f", factor {adaptive['factor']}" if adaptive["factor"] is not None else ""
    period = f", one every {adaptive['period']} days," if adaptive["period"] > 1 else ""
    return (
        f"  Adaptive: the {sides} from its results of the {adaptive['window_days']} days before{period} in "
        "result_table "
        f"({adaptive['method']}{factor}{', failed and warned days left out' if adaptive['exclude_failed'] else ''}), "
        f"within the above; with fewer than {adaptive['min_history']} results, the above"
    )


def _plan_lines(entry: dict[str, Any], backend: str, *, connected: bool) -> list[str]:
    if "plan_error" in entry:
        return _block("Plan failed", entry["plan_error"].rstrip())
    if entry.get("plan"):
        return _block("Plan", entry["plan"].rstrip())
    if connected and "plan" in entry:
        return [f"  Plan: not available for the {backend} backend"]
    return []


def _time_zone_lines(explanation: dict[str, Any]) -> list[str]:
    """Return the run's time zone, with the statement that sets it for the queries shown.

    A query copied into another session reads another day of a TIMESTAMPTZ otherwise
    (https://github.com/ottogroup/koality/issues/762).
    """
    time_zone = explanation["time_zone"]
    unless = (
        ""
        if explanation["time_zone_configured"]
        else ", as database_setup left it"
        if explanation["connected"]
        else ", unless database_setup sets another"
    )
    statement = f"SET TimeZone = {sql_literal(time_zone)};"
    return [f"Time zone: {time_zone} (a run's DuckDB session{unless}; to reproduce its queries, first: {statement})"]


def _data_lines(explanation: dict[str, Any]) -> list[str]:
    """Return where the checks read the data, and which source the aggregates at the source assume, if any."""
    if not explanation["staging_catalog"]:
        copies = [fetch for fetch in explanation["fetch_queries"] if "read_by" in fetch]
        if not copies:
            return ["Data: the checks read their tables directly (no database_accessor)"]
        read_by = sorted({name for fetch in copies for name in fetch["read_by"]})
        return [
            (
                "Data: the checks read their tables directly (no database_accessor), but for the rows a run stages "
                f"first into the staging catalog {STAGING_CATALOG} (a run adds a unique suffix), as their source "
                f"applies a filter otherwise, which {', '.join(read_by)} read"
            ),
        ]
    accessor, catalog = explanation["database_accessor"], explanation["staging_catalog"]
    data = f"Data: fetched from '{accessor}' into the staging catalog {catalog} (a run adds a unique suffix)"
    lines = [f"{data}, where the checks read it"]
    if explanation["aggregates_assume_duckdb_source"]:
        lines.append(
            "Aggregates at the source: as for a source like DuckDB; where the source compares text by a collation "
            "(e.g. SQL Server, MySQL), casts otherwise (e.g. BigQuery) or computes none (Redshift), or its extension "
            "pushes a filter wrongly (e.g. on a Postgres real or ENUM column), a run fetches some or all of these "
            "checks' rows instead (--connect shows the source's own)",
        )
    return lines


def to_text(explanation: dict[str, Any]) -> str:
    """Return `explanation` as text: a section per check, then the queries that fetch each source table."""
    backend = explanation["backend"]
    lines = [
        f"Backend: {backend}"
        + ("" if explanation["connected"] else " (not connected; --connect uses the attached database's)"),
        *_data_lines(explanation),
        *_time_zone_lines(explanation),
    ]

    if not explanation["checks"]:
        lines += ["", "No checks match the selected bundles, check types and tags."]
    for check in explanation["checks"]:
        lines += ["", f"Bundle '{check['bundle']}', check {check['index']}: {check['check_type']} ({check['name']})"]
        lines.append(f"  Tables: {', '.join(check['tables'])}")
        lines.append(f"  Column: {check['check_column']}")
        lines.append(_threshold_line(check))
        lines += _result_lines(check)
        filters = check["filters"]
        each = (check.get("each") or {}).get("filter")
        if check["check_type"] in ("MatchRateCheck", "ReconciliationCheck", "RowDiffCheck"):
            filter_lines = _filter_lines(filters["left"], "left ", each) + _filter_lines(
                filters["right"],
                "right ",
                each,
            )
        else:
            filter_lines = _filter_lines(filters, each=each)
        lines += ["  Filters:", *filter_lines] if filter_lines else ["  Filters: none"]
        if check["date_window_days"]:
            lines.append(f"  Date window: the date filter's day and the {check['date_window_days']} days before it")
        lines += _each_lines(check.get("each"))
        lines += ["  Data check query:", format_sql(check["data_exists_query"], margin="    ")]
        lines += ["  Query:", format_sql(check["query"], margin="    ")]
        lines += _plan_lines(check, backend, connected=explanation["connected"])

    if explanation["fetch_queries"]:
        lines += [
            "",
            (
                "Fetch queries (one per source table, for all checks of the run, or a part per days that read other "
                "columns; a FreshnessCheck's latest value; a DateGapCheck's rows per day; the aggregate of a table in "
                "another database; without a database_accessor, a table's rows staged for the filters its source "
                "applies otherwise):"
            ),
        ]
        for fetch in explanation["fetch_queries"]:
            lines += ["", f"  {fetch['table']}:"]
            if fetch.get("read_by"):
                lines.append(f"    Read by: {', '.join(fetch['read_by'])}")
            if fetch["query"] is not None:
                lines.append(format_sql(fetch["query"], margin="    "))
            lines += _plan_lines(fetch, backend, connected=explanation["connected"])
    if explanation.get("cost"):
        lines += ["", *_cost_lines(explanation["cost"])]
    return "\n".join(lines)


def _cost_line(cost: dict[str, Any], *, compared: bool = False) -> str:
    queries = f"{cost['queries']} quer{'y' if cost['queries'] == 1 else 'ies'}"
    line = (
        f"  With aggregate_at_source: {str(cost['aggregate_at_source']).lower()}: {queries}, "
        f"{format_bytes(cost['bytes_processed'])} processed, {format_bytes(cost['bytes_billed'])} billed"
    )
    if cost["estimated_cost"] is not None:
        estimate = cost["estimated_cost"]
        shown = "< 0.0001" if 0 < estimate < 0.0001 else f"{estimate:.4f}"  # noqa: PLR2004
        line += f", about {shown} at {cost['price_per_tib']:g} per TiB"
    if cost["unestimated_queries"]:
        # The compared setting's queries aren't shown, so neither are their plans
        see = "" if compared else ", see their plans"
        line += f" (and {cost['unestimated_queries']} without an estimate{see})"
    return line


def _cost_lines(cost: dict[str, Any]) -> list[str]:
    """Return the run's estimated bytes and cost, and with aggregate_at_source the other way if compared."""
    lines = [
        "Estimated cost (from the dry runs; each query billed for at least the source's minimum):",
        _cost_line(cost),
    ]
    if cost.get("compared"):
        lines.append(_cost_line(cost["compared"], compared=True))
    lines.append(
        "  Not included: the transfer of the fetched rows (BigQuery's Storage Read API), the rows a check "
        "computed at the source fetches when it fails, for its diagnostics, and the metadata (INFORMATION_SCHEMA) "
        "and result_table queries of a run (e.g. a SchemaCheck's column types, adaptive thresholds' history).",
    )
    return lines
