# Copyright (c) 2026 koality maintainers
"""Module containing the actual check execution logic."""

import bisect
import contextlib
import copy
import datetime as dt
import decimal
import functools
import itertools
import json
import logging
import math
import os
import re
import threading
import time
import uuid
import weakref
from collections import defaultdict
from collections.abc import Callable, Collection, Generator, Iterable, Iterator, Mapping, Sequence
from pathlib import Path
from types import TracebackType
from typing import Any, Literal, NamedTuple, Self, cast, overload

import duckdb
from tqdm import tqdm

from koality import checks
from koality.adaptive import apply_adaptive_thresholds
from koality.backends import Backend, DuckDBBackend, backend_for
from koality.backends.base import keys_columns, result_columns
from koality.checks import (
    _NUMBER_TYPE,
    CheckOrigin,
    ColumnTransformationCheck,
    CountCheck,
    CustomSqlCheck,
    DataQualityCheck,
    DateGapCheck,
    DriftCheck,
    DuplicateCheck,
    FreshnessCheck,
    IqrOutlierCheck,
    LagCheck,
    MissingRows,
    ReconciliationCheck,
    RelChangeCheck,
    RelCountChangeCheck,
    RowDiffCheck,
    SchemaCheck,
    SourceQueryCheck,
    TwoTableCheck,
    _extremes_read_as_numbers,
    _is_check_error,
    _is_missing_table,
    _is_text_type,
    cast_type_name,
    source_filters,
    sql_code,
    staged_schema,
    staged_table_ref,
    validate_table_name,
)
from koality.comparison import distinct_key, told_apart
from koality.exceptions import (
    CheckError,
    ConfigError,
    DatabaseError,
    DatabaseSetupError,
    KoalityError,
    detached,
    wrapped_error,
)
from koality.extensions import connect, load_extensions
from koality.models import (
    _CHECK_FIELDS_BY_TYPE,
    CHECK,
    Config,
    DatabaseProvider,
    FilterConfig,
    _all_filters,
)
from koality.utils import (
    _PLAIN_NAME,
    DUCKDB_DIALECT,
    SqlDialect,
    TypedDialect,
    _parsed_value,
    as_operand,
    attached_databases,
    bound_type,
    escape_control,
    escaped_error,
    escaped_traceback,
    fixed_run_day,
    fixed_time_zone,
    flat_column,
    format_sql,
    has_unterminated_name,
    identifier_selects,
    identify_database_provider,
    is_duckdb_sql,
    kept_types,
    mask_values,
    parse_date,
    quote_identifier,
    reads_texts_otherwise,
    referenced_names,
    run_day,
    split_table_name,
    sql_literal,
    warning_of_created_databases,
    without_query_context,
)

# Logging is the application's to configure (the CLI's, `koality.cli`), not the library's
# (https://github.com/ottogroup/koality/issues/555)
log = logging.getLogger(__name__)

#: A missing data message (`No data in <table> on <date> for: <identifiers>`) or a missing table's (`Table <table> not
#: found for: <identifiers>`): what it's about, and its identifiers. Split at ` for: `, not at a colon, which a table
#: or date may contain (e.g. a timestamp, https://github.com/ottogroup/koality/issues/287)
_MISSING_DATA_MESSAGE = re.compile(r"(No data in .+? on .+?|Table .+? not found) for: (.*)", re.DOTALL)


def insert_timestamp() -> dt.datetime:
    """Return the time now as a run's INSERT_TIMESTAMP: in whole milliseconds, which koality 1's weren't.

    That's how `koality.adaptive` tells koality 1's rows in `result_table`, whose values were rounded, from later ones
    (https://github.com/ottogroup/koality/issues/862); `result_table` has no column of the version.
    """
    now = dt.datetime.now(tz=dt.UTC)
    return now.replace(microsecond=now.microsecond // 1000 * 1000)


def _log_header(config: Config, status: str) -> str:
    """Return a log_path block's first line: when, which configuration, and the run's result (`status`)."""
    now = dt.datetime.now(tz=dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    return f"{now} koality {json.dumps(config.name, ensure_ascii=False)}: {status}"


def _write_log_block(config: Config, log_path: str, block: str) -> None:
    """Write `block` (lines, each ending with a newline) to `log_path`: replacing the file, or appended to it."""
    path = Path(log_path)
    if config.defaults.log_mode == "append":
        # A blank line between runs; a file written before (e.g. by an older koality) may not end with a newline
        separator = ""
        if path.is_file() and path.stat().st_size > 0:
            with path.open("rb") as file:
                file.seek(-1, 2)
                separator = "\n" if file.read(1) == b"\n" else "\n\n"
        with path.open("a", encoding="utf-8") as file:
            file.write(separator + block)
    else:
        path.write_text(block, encoding="utf-8")


def _log_path_problem(log_path: str, log_mode: str = "append") -> str | None:
    """Return why the file `log_path` can't be written, None if it can (as far as its directory tells).

    Checked when an executor that writes it is created, and by `koality validate --connect`, so that it isn't found
    only by the first run with failed checks (https://github.com/ottogroup/koality/issues/556). In `log_mode`
    "overwrite", a run without failures removes the file, so its directory must be writable too.
    """
    path = Path(log_path)
    directory = path.parent
    try:
        if path.is_dir():
            problem = "it's a directory"
        elif not directory.is_dir():
            problem = f"its directory '{directory}' doesn't exist"
            # A directory on the way that can't be searched raises here (is_dir() returns False since Python 3.14)
            with contextlib.suppress(FileNotFoundError):
                directory.stat()
                problem = f"'{directory}' isn't a directory"
        elif path.exists() and not os.access(path, os.W_OK):
            problem = "the file can't be written"
        elif path.exists() and log_mode == "append":
            problem = None
        else:
            problem = None if os.access(directory, os.W_OK) else f"its directory '{directory}' can't be written"
    except OSError as e:
        # E.g. a directory on the way that can't be searched
        problem = str(e)
    return f"log_path '{log_path}' can't be written: {problem}" if problem else None


def _is_interruption(error: BaseException) -> bool:
    """Return whether `error` is an interruption (Ctrl+C, or DuckDB's, e.g. connection.interrupt()), not an error."""
    if isinstance(error, KeyboardInterrupt):
        return True
    # DuckDB turns SIGINT during a query into RuntimeError("Query interrupted"); loading data wraps its interruption
    return (isinstance(error, RuntimeError) and str(error) == "Query interrupted") or any(
        isinstance(cause, duckdb.InterruptException) for cause in (error, error.__cause__)
    )


def _is_checks_own(error: BaseException, backend: Backend | None = None) -> bool:
    """Return whether `error` of a query at `backend`, or a backend's `DatabaseError`'s cause, is a check's own error.

    By `_is_check_error`; but at a source whose SQL isn't DuckDB's (`Backend.parses_like_duckdb` False, e.g.
    BigQuery, Snowflake, Redshift), whose extension raises its errors as types that don't tell what failed (e.g.
    Snowflake's SQL error as a plain `duckdb.Error`, Redshift's as an IO error, BigQuery's denied permission as a
    binder error), any error but a missing table or an interruption, as before
    (https://github.com/ottogroup/koality/issues/767).
    """
    if backend is not None and not backend.parses_like_duckdb:
        return not (_is_missing_table(error) or _is_missing_table(error.__cause__) or _is_interruption(error))
    return any(_is_check_error(cause) for cause in (error, error.__cause__))


#: A cast to a number, e.g. `CAST(x AS NUMERIC(10, 2))` or `SAFE_CAST(x AS FLOAT64)`
_CAST_TO_NUMBER = re.compile(
    rf"\w*CAST\s*\(.*\bAS\s+{_NUMBER_TYPE}[^()]*(\([\d\s,]*\)\s*)?\)",
    re.IGNORECASE | re.DOTALL,
)


def _data_error(error: BaseException) -> BaseException | None:
    """Return `error`, or a backend's `DatabaseError`'s cause, if it's an error of the data (`_is_check_error`)."""
    return next(
        (cause for cause in (error, error.__cause__) if cause and _is_check_error(cause, sql_errors=False)),
        None,
    )


#: The most further fetches of a table's rows after its checks' shared fetch failed for an error of the data, to find
#: the checks whose rows fail it, or fetch them apart (see `CheckExecutor._failing_apart`)
_MOST_FETCHES_APART = 16

#: The most values of one `IN` list of identifier values a query at the source has (see `_values_condition`)
_MOST_IN_VALUES = 1000


def run_error_text(error: BaseException) -> str:
    """Return how reports and alerts name `error`, which stopped a run: `interrupted`, or its type only.

    Not its text, which may repeat database_setup's variables (e.g. a password in a connection string), which the
    executor can't mask (https://github.com/ottogroup/koality/issues/216).
    """
    return "interrupted" if _is_interruption(error) else f"{type(error).__name__} (see the run's log)"


def _write_run_error(config: Config, log_path: str, error: BaseException, *, interrupted: bool = False) -> None:
    """Write to `log_path` that the run stopped with `error` before its checks had results, so no earlier file stays.

    Only the error's type, as in the alerts: its text may repeat database_setup's variables (e.g. a password), which
    the executor can't mask (https://github.com/ottogroup/koality/issues/216). Failing to write is only logged, so
    that the run's own error is raised (https://github.com/ottogroup/koality/issues/301).
    """
    if interrupted:
        status = "INTERRUPTED: the run was interrupted before its checks had results"
    else:
        status = f"ERROR: the run failed with {type(error).__name__} before its checks had results (see the run's log)"
    try:
        _write_log_block(config, log_path, _log_header(config, status) + "\n")
    except OSError:
        log.exception("Could not write the log file %s", log_path)


def _masked(value: Any, values: tuple[str, ...]) -> Any:  # noqa: ANN401
    """Return `value` (text, or a mapping or list of them, e.g. diagnostics) with `values` masked (`mask_values`)."""
    if isinstance(value, str):
        return mask_values(value, values)
    if isinstance(value, dict):
        return {key: _masked(item, values) for key, item in value.items()}
    if isinstance(value, list | tuple):
        return [_masked(item, values) for item in value]
    return value


def _masked_errors(diagnostics: Any, values: tuple[str, ...]) -> Any:  # noqa: ANN401
    """Return a failed check's `diagnostics` with `values` masked in its queries' errors (`error`, `keys_error`)."""
    if not isinstance(diagnostics, dict):
        return diagnostics
    return {
        key: _masked(value, values) if key in ("error", "keys_error") else value for key, value in diagnostics.items()
    }


# Check classes by check_type: every config model in `models.CHECK` names a class in `koality.checks`
CHECK_MAP: dict[str, type[DataQualityCheck]] = {name: getattr(checks, name) for name in _CHECK_FIELDS_BY_TYPE}


def _filter_key(filters: dict[str, dict[str, Any]]) -> frozenset:
    """Return `filters` as a hashable key; list values (IN / NOT IN) become tuples."""
    return frozenset(
        (name, frozenset((key, tuple(value) if isinstance(value, list) else value) for key, value in config.items()))
        for name, config in filters.items()
    )


class _SelectionFields(NamedTuple):
    bundles: Collection[str] = ()
    check_types: Collection[str] = ()
    tags: Collection[str] = ()
    exclude_tags: Collection[str] = ()


def _names(values: Collection[str] | None) -> tuple[str, ...]:
    """Return `values` as a tuple; a single name as one, not its characters."""
    if not values:
        # As before, e.g. an unset option passed on (None or ""): any
        return ()
    return (values,) if isinstance(values, str) else tuple(values)


class Selection(_SelectionFields):
    """The checks a run selects (`koality run --bundle/--check-type/--tag/--exclude-tag`), all by default.

    A check is selected if it is in one of `bundles`, of one of `check_types` and has one of `tags` (each: any if
    empty), and has none of `exclude_tags` (https://github.com/ottogroup/koality/issues/537). Each is kept as a tuple:
    a single name, e.g. `Selection(bundles="orders_eu")`, is that one, not every bundle whose name is part of it
    (https://github.com/ottogroup/koality/issues/698).
    """

    __slots__ = ()

    def __new__(
        cls,
        bundles: Collection[str] = (),
        check_types: Collection[str] = (),
        tags: Collection[str] = (),
        exclude_tags: Collection[str] = (),
    ) -> Self:
        """Create the selection, each of its fields as a tuple of names."""
        return super().__new__(cls, _names(bundles), _names(check_types), _names(tags), _names(exclude_tags))

    @classmethod
    def _make(cls, iterable: Iterable[Collection[str]]) -> Self:
        """Create the selection of the fields `iterable`, as `__new__` does (also for `_replace`)."""
        return cls(*iterable)

    def check(self, config: Config, *, allow_empty: bool = False) -> None:
        """Raise KoalityError for a bundle, check type or tag that `config` doesn't have, or if it selects no check.

        A typo would select no check, or, excluded, every check; so would a check type the config doesn't use. Names
        that all exist may still select no check together (e.g. a tag moved to another bundle), whose run would check
        nothing and read green, from Python as from `koality run` (https://github.com/ottogroup/koality/issues/738);
        with `allow_empty` (e.g. `koality explain`, which says so), that's no error.
        """
        if unknown := set(self.bundles) - {bundle.name for bundle in config.check_bundles}:
            names = ", ".join(repr(bundle.name) for bundle in config.check_bundles)
            msg = f"No bundle named {', '.join(map(repr, sorted(unknown)))}; the bundles are {names}"
            raise KoalityError(msg)
        if unknown := set(self.check_types) - set(CHECK_MAP):
            msg = f"No check type {', '.join(map(repr, sorted(unknown)))}; the types are {', '.join(sorted(CHECK_MAP))}"
            raise KoalityError(msg)
        types = {check.check_type for bundle in config.check_bundles for check in bundle.checks}
        if unknown := set(self.check_types) - types:
            msg = (
                f"No check of type {', '.join(map(repr, sorted(unknown)))}; the configuration's types are "
                f"{', '.join(sorted(types))}"
            )
            raise KoalityError(msg)
        known = {tag for bundle in config.check_bundles for check in bundle.checks for tag in check.tags or ()}
        if unknown := (set(self.tags) | set(self.exclude_tags)) - known:
            names = ", ".join(map(repr, sorted(known))) if known else "none"
            msg = f"No check has the tag {', '.join(map(repr, sorted(unknown)))}; the checks' tags are {names}"
            raise KoalityError(msg)
        if not allow_empty and any(self) and not self.positions(config):
            msg = f"No check matches the selection ({self.options()})"
            raise KoalityError(msg)

    def selects(self, bundle: str, check: CHECK) -> bool:
        """Return whether the check `check` of the bundle named `bundle` is selected."""
        check_tags = set(check.tags or ())
        return (
            (not self.bundles or bundle in self.bundles)
            and (not self.check_types or check.check_type in self.check_types)
            and (not self.tags or bool(check_tags & set(self.tags)))
            and not check_tags & set(self.exclude_tags)
        )

    def positions(self, config: Config) -> list[tuple[str, int]]:
        """Return the selected checks of `config` as their bundle's name and index in the bundle."""
        return [
            (bundle.name, index)
            for bundle in config.check_bundles
            for index, check in enumerate(bundle.checks)
            if self.selects(bundle.name, check)
        ]

    def options(self) -> str:
        """Return the selection as `koality run` options, e.g. for a message."""
        return " ".join(
            f"{option} {value}"
            for option, values in zip(("--bundle", "--check-type", "--tag", "--exclude-tag"), self, strict=True)
            for value in values
        )


def day_configs(
    config: Config,
    days: Iterable[dt.date],
    selection: Selection = Selection(),  # noqa: B008 - immutable
) -> list[tuple[Config, dt.date]]:
    """Return, per day of `days`, oldest first, `config` moved to that day and the day the run is moved to.

    For `koality run --from/--to` (https://github.com/ottogroup/koality/issues/539). The selected checks' date filters
    have a value on one day, as of the run's day (`run_day`, today): a day of `days` moves the run by the days between
    them. The date filters' values (also a MatchRateCheck's `filters_left` and `filters_right`) move by as many days,
    and relative dates (e.g. `today-7` of a `parse_as_date` filter, or a FreshnessCheck's day) are of the moved run's
    day, so that they keep their distance to the date filter's day; fixed dates of other filters stay.

    Raises:
        KoalityError: If a selected check has no date filter with a value, or the date filters are on several days.

    """
    with fixed_time_zone(config.time_zone):
        today = run_day()
    with fixed_run_day(today):
        anchor = _date_filter_day(config, selection)
        moved = []
        ordered = sorted(set(days))
        for day in ordered:
            out_of_range = (
                f"--from/--to move the run's day ({today}) by as many days as from the date filter's day ({anchor}) "
                f"to {day}, which takes it or a date of its checks out of the range of dates (years 1 to 9999)"
            )
            try:
                moved.append((_moved(config, day - anchor), today + (day - anchor)))
                if day in (ordered[0], ordered[-1]):
                    # Its relative dates (e.g. today-7 of a parse_as_date filter) too, furthest at the range's ends
                    create_checks(moved[-1][0], day=moved[-1][1])
            except (OverflowError, ValueError) as e:
                # https://github.com/ottogroup/koality/issues/685
                raise KoalityError(f"{out_of_range}: {e}" if isinstance(e, ValueError) else out_of_range) from None
        return moved


def _date_filter_day(config: Config, selection: Selection) -> dt.date:
    """Return the day of the selected checks' date filters, their results' DATE, for `day_configs`.

    A two-table check's is its left table's, else its right table's (see `TwoTableCheck`).
    """
    found: dict[dt.date, str] = {}
    for check in create_checks(config):
        origin = cast("CheckOrigin", check.origin)
        check_config = configured_check(config, check)
        if not selection.selects(origin.bundle, check_config):
            continue
        label = f"bundle {origin.bundle!r}, check {origin.index} ({check_config.check_type})"
        if not check.date_filter or check.date_filter.get("value") is None:
            msg = (
                f"--from/--to set the day of the checks' date filter, but {label} has no date filter with a value: "
                "give it one, or leave it out with --bundle, --check-type or --exclude-tag"
            )
            raise KoalityError(msg)
        found.setdefault(dt.date.fromisoformat(str(check.date_filter["value"])), label)
    if len(found) > 1:
        on = "; ".join(f"{label} on {day}" for day, label in sorted(found.items()))
        msg = f"--from/--to move the checks' date filter, which must be on one day, but it's on several: {on}"
        raise KoalityError(msg)
    if not found:
        msg = "--from/--to need a selected check"
        raise KoalityError(msg)
    return next(iter(found))


def _moved(config: Config, shift: dt.timedelta) -> Config:
    """Return a copy of `config` whose date filters' values are `shift` later, for `day_configs`."""
    moved = config.model_copy(deep=True)
    for bundle, original_bundle in zip(moved.check_bundles, config.check_bundles, strict=True):
        for check, original in zip(bundle.checks, original_bundle.checks, strict=True):
            for (_, _, spec), (_, _, original_spec) in zip(_all_filters(check), _all_filters(original), strict=True):
                if original_spec.type == "date" and original_spec.value is not None:
                    day = dt.date.fromisoformat(parse_date(str(original_spec.value)))
                    spec.value = (day + shift).isoformat()
    return moved


def configured_check(config: Config, check: DataQualityCheck) -> CHECK:
    """Return the config's check that `create_checks` created `check` from (see `DataQualityCheck.origin`)."""
    if check.origin is None:
        msg = "The check wasn't created from a configuration (create_checks)"
        raise ValueError(msg)
    return config.check_bundles[check.origin.bundle_position].checks[check.origin.index]


def create_checks(
    config: Config,
    database_provider: DatabaseProvider | None = None,
    day: dt.date | None = None,
) -> list[DataQualityCheck]:
    """Create the checks of all bundles of `config`, with their merged defaults; no database is needed.

    All of them run for one day, `day` (by default today, UTC): the day of their relative date filters (e.g.
    `yesterday`) and, without a date filter's value, of their results' DATE, also in a run across midnight UTC
    (https://github.com/ottogroup/koality/issues/464). With the config's `database_accessor`, they read the data
    `CheckExecutor` fetches, so only it runs them (https://github.com/ottogroup/koality/issues/689). A check of an
    identifier filter's `each` with `value: "*"` is created once (`each_distinct`): `CheckExecutor` replaces it
    with a check per value it finds (https://github.com/ottogroup/koality/issues/538).

    Raises:
        KoalityError: If a check's settings don't work together (e.g. a distinct count of `*`), or two checks measure
            different values (e.g. two RangeRatioChecks' ranges) as the same metric of the same table, column,
            identifier and DATE, so their results couldn't be told apart.

    """
    return _checks_of(config, database_provider, day, {})


#: The types of the values an identifier filter's `each` with `value: "*"` finds that select their rows as filter values
_EACH_VALUE_TYPES = (str, bool, int, float, decimal.Decimal, dt.date, dt.time, uuid.UUID)
#: The DuckDB types (`DuckDBPyType.id`) of such values that don't: Python's values of them are cut to microseconds, or
#: of the session's time zone, which would name their results by the machine's
_EACH_REFUSED_TYPES = frozenset(
    {"timestamp_ns", "time_ns", "timestamp with time zone", "timestamptz_ns", "time with time zone"},
)
#: The DuckDB types of such values that may be infinite (`infinity`, `-infinity`), which they don't select either
_INFINITE_TYPES = frozenset({"date", "timestamp", "timestamp_s", "timestamp_ms"})

#: Of each result's key (metric, table, column, identifier, DATE), the first check's bundle, index and what it measures
_Seen = dict[tuple[str, str, str, str, str], tuple[str, int, dict[str, Any]]]


def _checks_of(
    config: Config,
    database_provider: DatabaseProvider | None,
    day: dt.date | None,
    seen: _Seen,
) -> list[DataQualityCheck]:
    """Create the checks of `config` for `create_checks`, the keys of their results added to `seen`."""
    # Today in the config's time zone (https://github.com/ottogroup/koality/issues/687)
    with fixed_time_zone(config.time_zone), fixed_run_day(day or run_day()):
        return _create_checks(config, database_provider, seen)


def _create_checks(config: Config, database_provider: DatabaseProvider | None, seen: _Seen) -> list[DataQualityCheck]:
    """Create the checks of `config` for `create_checks`, within its run's day."""
    checks = []
    for bundle_position, check_bundle in enumerate(config.check_bundles):
        for index, configured in enumerate(check_bundle.checks):
            origin = CheckOrigin(check_bundle.name, bundle_position, index)
            for check_config in _segments(configured):
                check = _create_check(config, database_provider, origin, check_config)
                # Also one whose checks per value are made as it runs (each then compared): its own result, e.g. of
                # missing data, is named `=*`
                if conflict := _key_conflict(seen, origin, check_config, check):
                    raise KoalityError(conflict)
                checks.append(check)
    return checks


def _create_check(
    config: Config,
    database_provider: DatabaseProvider | None,
    origin: CheckOrigin,
    check_config: CHECK,
    null_filter: str | None = None,
) -> DataQualityCheck:
    """Create the check of `check_config`, at `origin` in `config`.

    `null_filter` names an identifier filter whose value is NULL, which it selects (IS NULL), as the NULL value of an
    `each` with `value: "*"` (https://github.com/ottogroup/koality/issues/538).
    """
    check_factory = CHECK_MAP[check_config.check_type]
    check_kwargs = check_config.model_dump(
        exclude={"check_type", "tags", "drop_filters", "fetch_in_parts"},
        exclude_none=True,
    )
    # A MatchRateCheck merges its table filters into the shared ones again: with a `value: null` dropped, a
    # filter would take the shared one's value (https://github.com/ottogroup/koality/issues/350)
    for side in ("filters_left", "filters_right"):
        if getattr(check_config, side, None):
            check_kwargs[side] = check_config.model_dump(include={side})[side]
    if null_filter is not None:
        _select_null(check_kwargs, null_filter)
    if check_config.check_type == "IqrOutlierCheck":
        check_kwargs.pop("lower_threshold", None)
        check_kwargs.pop("upper_threshold", None)

    check_kwargs["database_accessor"] = config.database_accessor
    check_kwargs["database_provider"] = database_provider
    check_kwargs["identifier_format"] = config.defaults.identifier_format
    check_kwargs["identifier_placeholder"] = config.defaults.identifier_placeholder
    try:
        check = check_factory(**check_kwargs)
    except (KoalityError, ValueError) as e:
        # Named as the config model's errors name a check (https://github.com/ottogroup/koality/issues/604)
        if type(e) is not ValueError and not isinstance(e, KoalityError):
            raise
        msg = f"Bundle {origin.bundle!r}, check {origin.index} ({check_config.check_type}): {e}"
        raise type(e)(msg) from e
    except OverflowError as e:
        # A day it reads beyond the range of dates, e.g. of a window before 0001-01-03
        # (https://github.com/ottogroup/koality/issues/699)
        day = next((spec.value for _, _, spec in _all_filters(check_config) if spec.type == "date"), None)
        msg = (
            f"Bundle {origin.bundle!r}, check {origin.index} ({check_config.check_type}): the days it reads "
            f"around its date filter's day ({day}) are beyond the range of dates, 0001-01-01 to 9999-12-31"
        )
        raise ConfigError(msg) from e
    check.origin = origin
    check.fetch_in_parts = check_config.fetch_in_parts is not False
    if (distinct := _each_distinct(check_config)) is not None:
        check.each_distinct = (distinct[0], distinct[1].max_identifiers)
    return check


def _select_null(check_kwargs: dict[str, Any], name: str) -> None:
    """Have the identifier filter `name` of a check's `check_kwargs` (its tables' too) select NULL (`is_null`)."""
    for side in ("filters", "filters_left", "filters_right"):
        if name in (check_kwargs.get(side) or {}):
            check_kwargs[side][name]["is_null"] = True


def _key_conflict(seen: _Seen, origin: CheckOrigin, check_config: CHECK, check: DataQualityCheck) -> str | None:
    """Return why `check` (of `check_config`) can't be told apart from a check of `seen`, None if it can.

    Checks measuring the same value, e.g. once monitor_only and once failing the run, may share a key; `check`'s is
    added to `seen`.
    """
    # With the DATE its results are written with: results of another day can be told apart (e.g. a MatchRateCheck's of
    # filters_left), but a check without a date filter's value writes the run's day, as one of `today` does, and so
    # does a fixed date on that day (https://github.com/ottogroup/koality/issues/463)
    day = str(check.result_date)
    key = (check.name, check.table, check.check_column, check.identifier, day)
    measured = _measured(check_config, check)
    first = seen.setdefault(key, (origin.bundle, origin.index, measured))
    if first[2] == measured:
        return None
    # A CustomSqlCheck's or ConditionCheck's metric name is its `name`, which rejects a metric_name
    rename = "another name" if "name" in type(check_config).model_fields else "a metric_name"
    return (
        f"Bundle {origin.bundle!r}, check {origin.index} ({check_config.check_type}) measures another value than "
        f"bundle {first[0]!r}, check {first[1]} as the same metric {check.name!r} of table {check.table!r}, column "
        f"{check.check_column!r} and identifier {check.identifier!r} on {day}: their results (e.g. in result_table, "
        f"and adaptive_thresholds' history) couldn't be told apart; give one {rename} "
        "(https://github.com/ottogroup/koality/issues/240)"
    )


def _each_distinct(check_config: CHECK) -> tuple[str, FilterConfig] | None:
    """Return the identifier filter of `check_config` with `each` and `value: "*"` (by name), if it has one."""
    return next(
        (
            (name, spec)
            for name, spec in check_config.filters.items()
            if spec.each and isinstance(spec.value, str) and spec.value == "*"
        ),
        None,
    )


def _segments(check_config: CHECK) -> list[CHECK]:
    """Return the check `check_config` once per value of its identifier filter with `each`, else as it is.

    Each copy's filter has one of the values with "=", and so has a two-table check's table filter of its name, as if
    the check were written once per value (https://github.com/ottogroup/koality/issues/538). A filter without listed
    values (`_each_distinct`) gives its values as the checks run.
    """
    each = next(((name, spec) for name, spec in check_config.filters.items() if spec.each), None)
    if each is None or _each_distinct(check_config) is not None:
        return [check_config]
    name, spec = each
    values = spec.value if isinstance(spec.value, list) else [spec.value]
    # Each value once: a value listed twice would give the same result twice
    return [_with_value(check_config, name, value) for value in {repr(value): value for value in values}.values()]


def _with_value(check_config: CHECK, name: str, value: Any) -> CHECK:  # noqa: ANN401
    """Return a copy of `check_config` whose `each` filter `name` has one value, `value`, with "=".

    Also a two-table check's table filter of its name, which has the shared filter's value.
    """
    shared = check_config.filters[name].value
    segment = check_config.model_copy(deep=True)
    for side in ("filters", "filters_left", "filters_right"):
        filters = getattr(segment, side, None) or {}
        if name in filters and (side == "filters" or filters[name].value == shared):
            filters[name] = filters[name].model_copy(update={"value": value, "operator": "=", "each": False})
    return segment


# A check's options that don't change the value it measures (see `_measured`)
_REPORTING_OPTIONS = frozenset(
    {
        "lower_threshold",
        "upper_threshold",
        "monitor_only",
        "extra_info",
        "date_info",
        "diagnostics",
        "adaptive_thresholds",
        "metric_name",
        "severity",
        "missing_data",
        "tags",
        "fetch_in_parts",
        # A CustomSqlCheck's or ConditionCheck's: what's fetched (one fetch per table for all its checks) and what the
        # diagnostics show (https://github.com/ottogroup/koality/issues/363)
        "columns",
        # Likewise a ReconciliationCheck's, per table
        "columns_left",
        "columns_right",
    },
)


def _measured(check_config: CHECK, check: DataQualityCheck) -> dict[str, Any]:
    """Return what a check measures: its options but the thresholds and how it reports.

    Compared as a dict, so filters in another order are the same. Checks of another day aren't compared: the result's
    key has its day. Its `cast` only of the columns it reads (`check.cast`): the defaults' of others don't count.
    """
    # A date as its text, as the SQL writes it, so that an unquoted and a quoted YAML date are the same; a datetime (of
    # the Python API: YAML's ISO timestamp is its text) stays one (its SQL isn't its ISO text's), unless the filter
    # parses it as a date
    measured = _dates_as_text(check_config.model_dump(exclude={*_REPORTING_OPTIONS, "cast", "drop_filters"}))
    for side in ("filters", "filters_left", "filters_right"):
        for config in (measured.get(side) or {}).values():
            # How many values `each` may find, not a value's result; with "*", `each` gives a check per value whose
            # results are named apart, and the check's own result (e.g. missing data) is one over every value's rows
            config.pop("max_identifiers", None)
            if config.get("value") == "*":
                config.pop("each", None)
            if config.get("value") is not None and (config.get("type") == "date" or config.get("parse_as_date")):
                value = config["value"]
                config["value"] = (
                    [parse_date(str(item)) for item in value] if isinstance(value, list) else parse_date(str(value))
                )
    if check.cast:
        # Its types as DuckDB names them, as its metric name does: `INT` and `INTEGER` are one
        measured["cast"] = {column: cast_type_name(type_) for column, type_ in check.cast.items()}
    return measured


def _dates_as_text(value: Any) -> Any:  # noqa: ANN401
    """Return `value` (a dump) with each `datetime.date`, not a `datetime`, as its ISO text."""
    if isinstance(value, dt.date) and not isinstance(value, dt.datetime):
        return value.isoformat()
    if isinstance(value, dict):
        return {key: _dates_as_text(item) for key, item in value.items()}
    if isinstance(value, list | tuple | set | frozenset):
        items = [_dates_as_text(item) for item in value]
        return items if isinstance(value, list | tuple) else frozenset(items)
    return value


def _filter_columns(filters: dict[str, dict[str, Any]], *, fetched: bool) -> set[str]:
    """Return the columns of `filters`; unless the data is fetched, a naming-only identifier filter isn't read."""
    return {
        _filter["column"]
        for _filter in filters.values()
        if "column" in _filter
        and (
            fetched
            or _filter.get("type") != "identifier"
            # Also IS NOT NULL (https://github.com/ottogroup/koality/issues/551) and IS NULL
            or identifier_selects(_filter)
        )
    }


def _required_columns(check: DataQualityCheck, *, fetched: bool = True, keys: bool = True) -> dict[str, set[str]]:  # noqa: C901
    """Return the columns `check` reads from each of its source tables (check, filter, join and date columns).

    With `fetched`, the columns the executor fetches into memory (with a database_accessor); otherwise the
    columns the check's own query reads, which skips identifier filters without a concrete value. Fetched, `*`
    stands for all columns (a CustomSqlCheck without `columns`). With `keys`, also the diagnostics' key columns
    (`_key_columns`).
    """
    if isinstance(check, TwoTableCheck):
        left, right = (set(columns) for columns in check.side_columns(fetched=fetched))
        left.update(_filter_columns(check.filters_left, fetched=fetched))
        right.update(_filter_columns(check.filters_right, fetched=fetched))
        # Not a side read from another database, computed at its source (https://github.com/ottogroup/koality/issues/370)
        required: dict[str, set[str]] = {}
        for table, columns, side in ((check.left_table, left, "left"), (check.right_table, right, "right")):
            if side not in check.remote_sides:
                required.setdefault(table, set()).update(columns)
        return required

    if isinstance(check, (SourceQueryCheck, SchemaCheck)):
        return {check.table: _staged_check_columns(check)}

    columns: set[str] = set()
    if isinstance(check, CustomSqlCheck):
        # Its check_column is only shown in the results; without `columns`, its SQL may read any column
        columns.update(check.columns or (["*"] if fetched else []), check.sql_columns)
    elif isinstance(check, DuplicateCheck) and check.check_columns:
        # Its check_column names the key's columns for the results
        columns.update(check.check_columns)
    elif isinstance(check, LagCheck):
        # Its check_column names both columns for the results
        columns.update((check.start_column, check.end_column))
    elif check.check_column and check.check_column != "*":
        columns.add(check.check_column)
    columns.update(_filter_columns(check.filters, fetched=fetched))
    date_filter: dict[str, Any] | None = getattr(check, "date_filter", None)
    if date_filter and date_filter.get("column"):
        columns.add(date_filter["column"])
    if keys:
        columns.update(_key_columns(check))
    return {check.table: columns}


def _key_columns(check: DataQualityCheck) -> set[str]:
    """Return the key columns of the failing rows `check`'s diagnostics list (https://github.com/ottogroup/koality/issues/236).

    Only of a check whose rows fail one by one (see `DataQualityCheck.failing_row_condition`); of an expression, its
    columns.
    """
    # A monitor_only check never fails, so it never lists keys; nor a check whose rows don't fail one by one (e.g. a
    # ValueSetCheck with set_in_values)
    if check.monitor_only or check.failing_row_condition() is None:
        return set()
    return _with_expression_columns(check.diagnostics_key_columns)


def _staged_check_columns(check: SourceQueryCheck | SchemaCheck) -> set[str]:
    """Return the columns a check whose source query is staged on its own reads (see `source_query_staging`)."""
    if isinstance(check, SchemaCheck):
        # Reads the table's column types (see `schema_staging`), no column; its filters only name the result
        return set()
    # Its own query (`source_query`) reads no naming-only identifier filters, and the date filter's column only
    # to bound the rows to its day
    filters = {name: spec for name, spec in check.filters.items() if spec.get("type") != "date"}
    columns = {check.check_column, *_filter_columns(filters, fetched=False)}
    if check.date_column:
        columns.add(check.date_column)
    return columns


def _top_level_column(column: str) -> str:
    """Return the lower-cased column that `column` names, e.g. `info` for the struct field `info.shop`."""
    return _top_level_name(column).lower()


def _top_level_name(column: str) -> str:
    """Return the column that `column` names, as written, e.g. `Info` for the struct field `Info.shop`.

    Of an expression, its first name (e.g. `info` of `info."x"::INT`); one with an unterminated quoted name (e.g.
    `"my col` or `info.channel"`) as written, which no table has, so that `koality validate --connect` reports it as
    the run fails on it (https://github.com/ottogroup/koality/issues/599).
    """
    if has_unterminated_name(column):
        return column
    try:
        return split_table_name(column)[0]
    except ValueError:
        return column.split(".", maxsplit=1)[0].strip('"')


def _is_plain_name(column: str) -> bool:
    """Return whether `column` is a name or a struct field's path of names, which `quote_reserved` may quote."""
    return all(_PLAIN_NAME.fullmatch(part) for part in column.split("."))


@functools.lru_cache(maxsize=1024)
def _parsed_condition(column: str) -> dict[str, Any] | str | None:
    """Return a filter's condition on `column` as DuckDB parses it (JSON); why the run can't read it; or None.

    Not `"amount" x` (an alias in a select list), more than one expression (e.g. `d LIMIT 1`), a parameter (`$1`), a
    semicolon, an aggregate or a window function, or a line comment, which hides the rest of the run's line. None if
    DuckDB can't take the text at all (e.g. a lone surrogate).
    """
    try:
        with duckdb.connect() as connection:

            def parse(sql: str) -> dict[str, Any]:
                (serialized,) = connection.execute("SELECT json_serialize_sql($sql)", {"sql": sql}).fetchone()  # ty:ignore[not-iterable]
                return json.loads(serialized)

            # At byte offsets
            encoded = column.encode()
            tokens = [encoded[position:].decode(errors="replace") for position, _ in duckdb.tokenize(column)]
            if any(token.startswith(";") for token in tokens):
                return "a semicolon, which ends the run's statement"
            # Not one ending at a line break in the column, e.g. of a YAML block
            if any(token.startswith("--") and not any(end in token for end in "\r\n") for token in tokens):
                return "a line comment hides the rest of the run's line"
            # As a filter compares it with its value
            parsed = parse(f"SELECT 1 WHERE {as_operand(column, strict=True)} = 1")
            if parsed["error"]:
                return str(parsed.get("error_message") or parsed.get("error_type"))
            node = parsed["statements"][0]["node"]
            condition = node.pop("where_clause", None)
            bare = parse("SELECT 1 WHERE 1 = 1")["statements"][0]["node"]
            bare.pop("where_clause", None)
            # Of DuckDB's own: not one also a scalar function's or a macro's name
            aggregates = {"unnest", "grouping", "grouping_id"} | {
                name
                for (name,) in connection.execute(
                    "SELECT function_name FROM duckdb_functions() GROUP BY function_name"
                    " HAVING bool_and(function_type IN ('aggregate', 'window', 'table', 'table_macro'))"
                    " AND bool_or(function_type IN ('aggregate', 'window'))",
                ).fetchall()
            }
            problems = {
                "more than one expression": len(parsed["statements"]) != 1 or node != bare,
                "a parameter, which the run doesn't set": any(
                    expression.get("class") == "PARAMETER" for expression in _json_objects(condition)
                ),
                # Not in a subquery, whose own SELECT may aggregate
                "an aggregate or a window function, which a filter (WHERE) can't take": not any(
                    expression.get("class") == "SUBQUERY" for expression in _json_objects(condition)
                )
                and any(
                    expression.get("class") == "WINDOW"
                    or (expression.get("class") == "FUNCTION" and expression.get("function_name") in aggregates)
                    for expression in _json_objects(condition)
                ),
            }
            if problem := next((problem for problem, found in problems.items() if found), None):
                return problem
            return condition
    except (duckdb.Error, UnicodeError):
        return None


def _is_column_reference(column: str) -> bool:
    """Return whether DuckDB reads `column` as one column or struct field (e.g. `"my col"`), not an expression."""
    parsed = _parsed_condition(column)
    return not isinstance(parsed, dict) or (parsed.get("left") or {}).get("class") == "COLUMN_REF"


@functools.lru_cache(maxsize=1024)
def _binds_without_table(name: str) -> bool:
    """Return whether DuckDB reads the unquoted `name` without a table, e.g. `current_date`."""
    try:
        with duckdb.connect() as connection:
            connection.execute(f"SELECT {name}")
    except duckdb.Error:
        return False
    return True


def _is_session_value(names: Sequence[str], column: str) -> bool:
    """Return whether the `names` of a column reference in `column` are one DuckDB reads without a table.

    E.g. `current_date`. Not `user`, always "duckdb" in DuckDB, so a table's column, nor one written in quotes: not
    fetched, it would be the session's value (https://github.com/ottogroup/koality/issues/860).
    """
    if len(names) != 1 or names[0].lower() == "user" or not _PLAIN_NAME.fullmatch(names[0]):
        return False
    if not _binds_without_table(names[0]):
        return False
    # At byte offsets
    encoded, quoted = column.encode(), quote_identifier(names[0]).encode()
    return not any(encoded.startswith(quoted, position) for position, _ in duckdb.tokenize(column))


def _referenced_columns(column: str) -> frozenset[tuple[str, ...]] | str:
    """Return the lower-cased names of the columns `column`, as DuckDB reads it in a query, references; or why it can't.

    For a column DuckDB reads as written (e.g. without a database_accessor), which may be an expression of the
    table's columns, e.g. a filter's `"d"::DATE` or `CAST(d AS DATE)` (https://github.com/ottogroup/koality/issues/616).
    Each as its parts, e.g. `("info", "shop")` of the struct field `info.shop` (or the table `info`'s column `shop`). In
    an expression, not a lambda's parameter or a name DuckDB reads without a table (e.g. `current_date`); none of one
    with a subquery or a star, whose names needn't be the table's.
    """
    if _is_plain_name(column):
        # A keyword among its parts is quoted (`quote_reserved`), not read as written
        return frozenset({tuple(column.lower().split("."))})
    parsed = _parsed_condition(column)
    if parsed is None:
        return frozenset({(_top_level_column(column),)})
    if isinstance(parsed, str):
        return parsed
    if any(expression.get("class") in {"SUBQUERY", "STAR"} for expression in _json_objects(parsed)):
        return frozenset()
    return frozenset(
        tuple(name.lower() for name in names)
        for names in _column_references(parsed, frozenset())
        if not _is_session_value(names, column)
    )


def _expression_columns(column: str) -> list[str]:
    """Return the top-level columns the expression `column` (e.g. `id % 2`) references, as written; [] if none.

    As `_referenced_columns` finds them, with their spelling (e.g. `"MyCol"` of `CAST("MyCol" AS DOUBLE)`); none of a
    name (but one in parentheses), or of an expression DuckDB can't read or with a subquery or a star.
    """
    if _is_plain_name(column):
        return []
    parsed = _parsed_condition(column)
    if not isinstance(parsed, dict):
        return []
    is_name = (parsed.get("left") or {}).get("class") == "COLUMN_REF" and not column.lstrip().startswith("(")
    if is_name or any(expression.get("class") in {"SUBQUERY", "STAR"} for expression in _json_objects(parsed)):
        return []
    return [names[0] for names in _column_references(parsed, frozenset()) if not _is_session_value(names, column)]


def _column_references(expression: object, parameters: frozenset[str]) -> Iterable[list[str]]:
    """Yield the names of each column `expression` (DuckDB's parsed JSON) references, not of a lambda's `parameters`.

    An arrow whose body doesn't read its left side is JSON's (`payload->'$.shop'`), not a lambda (`x -> x + 1`), which
    DuckDB's parser doesn't tell apart.
    """
    if isinstance(expression, list):
        for item in expression:
            yield from _column_references(item, parameters)
        return
    if not isinstance(expression, dict):
        return
    if expression.get("class") == "COLUMN_REF":
        names = expression["column_names"]
        if names and names[0].lower() not in parameters:
            yield names
        return
    # A method call's column, e.g. `nope` of `nope.upper()`, which DuckDB parses as a function of the schema `nope`
    qualifiers = [part for part in (expression.get("catalog"), expression.get("schema")) if part]
    if (
        expression.get("class") == "FUNCTION"
        and qualifiers
        and qualifiers[0].lower() not in {*parameters, "main", "pg_catalog", "information_schema", "system", "temp"}
    ):
        yield qualifiers
    if expression.get("class") == "LAMBDA":
        left = {names[0].lower() for names in _column_references(expression.get("lhs"), frozenset())}
        body = expression.get("expr")
        if expression.get("syntax_type") == "LAMBDA_KEYWORD" or any(
            names[0].lower() in left for names in _column_references(body, frozenset())
        ):
            yield from _column_references(body, parameters | left)
            return
    for value in expression.values():
        yield from _column_references(value, parameters)


def _has_column(path: tuple[str, ...], qualifiers: tuple[str, ...], available: set[str]) -> bool:
    """Return whether DuckDB finds the column a name's lower-cased `path` reads, of `available` columns.

    Its first part, or the part after the table's `qualifiers` it starts with (a suffix of them), e.g.
    `orders.amount` or `main.orders.amount` of the table `orders` (https://github.com/ottogroup/koality/issues/621).
    """
    return path[0] in available or any(
        len(path) > length and path[:length] == qualifiers[-length:] and path[length] in available
        for length in range(1, len(qualifiers) + 1)
    )


def _table_qualifiers(table: str, *, direct: bool) -> tuple[str, ...]:
    """Return the lower-cased names a column of `table` may be qualified with in its query, see `_has_column`.

    Read `direct`ly by DuckDB, its name and schema (`main` if not given); otherwise, e.g. on a side's rows fetched from
    another database and aliased so, its name alone.
    """
    try:
        parts = tuple(part.lower() for part in split_table_name(table))
    except ValueError:
        return ()
    if not direct:
        return parts[-1:]
    return ("main", *parts) if len(parts) == 1 else parts


def _json_objects(value: object) -> Iterable[dict[str, Any]]:
    """Yield each JSON object in `value` (parsed JSON), itself first."""
    if isinstance(value, dict):
        yield value
        for item in value.values():
            yield from _json_objects(item)
    elif isinstance(value, list):
        for item in value:
            yield from _json_objects(item)


def _date_window_days(check: DataQualityCheck) -> int:
    """Return how many days before its date a check also reads (its rolling window), 0 for a single day."""
    if isinstance(check, (RelCountChangeCheck, RelChangeCheck)):
        return int(check.rolling_days)
    if isinstance(check, IqrOutlierCheck):
        return int(check.interval_days)
    if isinstance(check, DriftCheck):
        return check.reference_days
    if isinstance(check, ColumnTransformationCheck):
        # Its window_days (https://github.com/ottogroup/koality/issues/479), a ValueSetCheck's reference_days or a
        # RollingValuesInSetCheck's rolling_days
        return check.days_before
    if isinstance(check, DateGapCheck):
        return check.window_days - 1
    return 0


def _date_window(check: DataQualityCheck) -> dict[str, Any] | None:
    """Return the date range a rolling check reads (its day and the days before it) as a filter, None for one day."""
    date_filter: dict[str, Any] | None = getattr(check, "date_filter", None)
    window_days = _date_window_days(check)
    if not date_filter or window_days <= 0:
        return None
    date_col = date_filter.get("column")
    date_val = date_filter.get("value")
    if not date_col or date_val is None:
        return None
    end_iso = str(date_val)
    try:
        start_iso = (dt.datetime.fromisoformat(end_iso) - dt.timedelta(days=window_days)).date().isoformat()
    except (ValueError, TypeError, OverflowError):
        # All days up to the date, also of a window reaching before year 1
        start_iso = None
    # A tuple of ISO dates, which is hashable
    window = {"column": date_col, "operator": "BETWEEN", "value": (start_iso, end_iso), "type": "date"}
    # How its column holds its day (https://github.com/ottogroup/koality/issues/686)
    return {**window, "format": date_filter["format"]} if date_filter.get("format") is not None else window


def data_requirements(checks: Iterable[DataQualityCheck]) -> defaultdict[str, defaultdict[str, set]]:
    """Aggregate the tables, columns and filter groups that `checks` read, which a run fetches into memory.

    Returns:
        A mapping of each table to its required "columns", its unique "filters" groups (see `fetch_query`), the
        "key_columns" the checks' diagnostics list, which are fetched only if the table has them, and the
        "column_groups": each filter group with the columns its checks read, and "one_part" if a check's SQL reads the
        table once or a check has `fetch_in_parts: false` (see `fetch_parts`).

    """
    data_requirements = defaultdict(lambda: defaultdict(set))
    for check in checks:
        if check.aggregate_table is not None:
            # Computed at the source (see `aggregate_staging`), so its rows aren't fetched
            continue
        if isinstance(check, (SourceQueryCheck, SchemaCheck)):
            # Fetches only its source query's result, e.g. its latest value (see `source_query_staging`), or its column
            # types (`schema_staging`), not the rows of its table
            continue
        # The columns an expression reads, not the expression (https://github.com/ottogroup/koality/issues/765)
        required = {
            table: _with_expression_columns(columns) for table, columns in _required_columns(check, keys=False).items()
        }
        for table, columns in required.items():
            data_requirements[table]["columns"].update(columns)
            if reason := _one_part(check):
                data_requirements[table]["one_part"].add(reason)
        if key_columns := _key_columns(check):
            data_requirements[check.table]["key_columns"].update(key_columns)
        # Not the label `table` of a two-table check: its left and right tables, each with its own filters
        if isinstance(check, TwoTableCheck):
            # Store unique filter configurations for both tables
            for side, table, filters in (
                ("left", check.left_table, check.filters_left),
                ("right", check.right_table, check.filters_right),
            ):
                if side not in check.remote_sides:
                    data_requirements[table]["filters"].add(_filter_key(filters))
                    data_requirements[table]["column_groups"].add((_filter_key(filters), frozenset(required[table])))
            continue

        # fetch_query ORs the groups, so each check gets exactly its rows (and the others' too)
        data_requirements[check.table]["filters"].add(_row_group(check))
        columns = frozenset(required.get(check.table, set()) | key_columns)
        data_requirements[check.table]["column_groups"].add((_row_group(check), columns))
    return data_requirements


def _fetched_tables(check: DataQualityCheck) -> set[str]:
    """Return the tables whose fetched rows `check` reads (see `data_requirements`)."""
    return set(data_requirements([check]))


def _one_part(check: DataQualityCheck) -> str | None:
    """Return why the check's tables are fetched by one query each, not in parts (see `fetch_parts`), or None."""
    if not check.fetch_in_parts:
        return "fetch_in_parts"
    # Its SQL may read other rows of the table than its filters select, or its two sides' rows of one table
    if isinstance(check, CustomSqlCheck) or (
        isinstance(check, TwoTableCheck) and check.left_table == check.right_table
    ):
        return type(check).__name__
    return None


#: A table filtered by the check's filters alone in a CustomSqlCheck's SQL, also with an alias, e.g.
#: `FROM {table} AS t {where}`: nothing after them widens them, e.g. `{where} OR status IS NULL`
_FILTERED_TABLE = re.compile(
    r"\{table\}(\s+(AS\s+)?\w+)?\s*\{where\}"
    r"(?=\s*($|[),;]|(GROUP|HAVING|WINDOW|QUALIFY|ORDER|LIMIT|OFFSET|UNION|INTERSECT|EXCEPT)\b))",
    re.IGNORECASE,
)


def _reads_others_rows(check: DataQualityCheck) -> bool:
    """Return whether `check` reads the rows of the table's other checks: a `{table}` not filtered by `{where}` alone.

    Its value would depend on which of them its rows are fetched with, if they're fetched apart
    (https://github.com/ottogroup/koality/issues/819). Not without filters, as its own rows are then all of them.
    """
    if not isinstance(check, CustomSqlCheck) or not check.where_statement():
        return False
    code = sql_code(check.sql, backslash_escapes=False)
    return "{table}" in _FILTERED_TABLE.sub("", code)


def _row_group(check: DataQualityCheck) -> frozenset:
    """Return the filter group of the check's own rows: its filters, with a rolling window's days instead of its day."""
    group = dict(check.filters)
    if (window := _date_window(check)) is not None:
        group = {name: spec for name, spec in group.items() if spec.get("type") != "date"}
        group["__date_range__"] = window
    return _filter_key(group)


def _direct_row_groups(check: DataQualityCheck) -> list[tuple[str, frozenset]]:
    """Return each table `check` reads in DuckDB without a database_accessor, with the filter group of its rows there.

    Its own rows (`_row_group`, a DateGapCheck's of its window), and all rows for a CustomSqlCheck whose `{table}` is
    read without `{where}`; a FreshnessCheck's of every day (its query bounds them); each side of a two-table
    check that isn't in another database, by its filters. None of a SchemaCheck, which reads column types.
    """
    if isinstance(check, SchemaCheck):
        return []
    if isinstance(check, TwoTableCheck):
        return [
            (table, _filter_key(filters))
            for side, table, filters in (
                ("left", check.left_table, check.filters_left),
                ("right", check.right_table, check.filters_right),
            )
            if side not in check.remote_sides
        ]
    if isinstance(check, FreshnessCheck):
        group = {n: f for n, f in check.filters.items() if f.get("type") != "date"}
        if check.date_filter and check.date_filter.get("column") and check.last_day is not None:
            # Its query's rows up to its day, by a day more: a text timestamp is read at its offset there
            end = (check.last_day + dt.timedelta(days=1)).isoformat()
            window = {
                "column": check.date_filter["column"],
                "operator": "BETWEEN",
                "value": (None, end),
                "type": "date",
            }
            if check.date_filter.get("format") is not None:
                window["format"] = check.date_filter["format"]
            group["__date_range__"] = window
        return [(check.table, _filter_key(group))]
    if isinstance(check, CustomSqlCheck) and "{where}" not in sql_code(check.sql):
        return [(check.table, _row_group(check)), (check.table, frozenset())]
    return [(check.table, _row_group(check))]


def _inexact_readers(
    checks: Iterable[DataQualityCheck],
    backend: Backend,
) -> dict[str, tuple[list[DataQualityCheck], set[frozenset]]]:
    """Return each table with a filter of a check that `backend` applies otherwise than DuckDB (`_inexact_filter`).

    With the checks reading it with one (`_direct_row_groups`), and all their filter groups of it. Of a table whose
    scanned rows DuckDB may evaluate wrongly (`SqlDialect.evaluates_scans`, ClickHouse's) or whose extension computes a
    query otherwise (`SqlDialect.computes_scans`, MySQL's and SQL Server's), all checks reading it, but one whose
    source query of every day (e.g. a FreshnessCheck's) is right on them, as it is with a database_accessor, and of the
    latter a count of rows, which would stage all rows of a table without filters (but not of an `each` with
    `value: "*"`, whose values the source would tell apart otherwise).
    """
    readers: dict[str, tuple[list[DataQualityCheck], set[frozenset]]] = {}
    for check in checks:
        groups_by_table: dict[str, list[frozenset]] = {}
        for table, group in _direct_row_groups(check):
            groups_by_table.setdefault(table, []).append(group)
        for table, groups in groups_by_table.items():
            dialect = backend.for_table(table)
            misread = not dialect.evaluates_scans and not (
                isinstance(check, SourceQueryCheck) and dialect.evaluates(check.check_column)
            )
            # A count of rows is right there too, as it reads no column (but an `each` "*"'s values)
            counts_rows = isinstance(check, CountCheck) and check.check_column == "*" and check.each_distinct is None
            misread = misread or not (dialect.computes_scans or isinstance(check, SourceQueryCheck) or counts_rows)
            # A two-table check's columns the source compares as their own type, in the join it's sent
            # (https://github.com/ottogroup/koality/issues/885)
            misread = misread or (
                isinstance(check, TwoTableCheck)
                and backend.compares_otherwise(table, _required_columns(check, fetched=False).get(table, set()))
            )
            if misread or any(_inexact_filter(group, backend, table) for group in groups):
                table_readers, table_groups = readers.setdefault(table, ([], set()))
                table_readers.append(check)
                table_groups.update(groups)
    return readers


def _groups_of(table: str, checks: Iterable[DataQualityCheck]) -> set[frozenset]:
    """Return the filter groups of `checks`' rows of `table` (see `_direct_row_groups`)."""
    return {group for check in checks for source, group in _direct_row_groups(check) if source == table}


def direct_copy_query(
    table: str,
    readers: Iterable[DataQualityCheck],
    groups: Iterable[frozenset],
    backend: Backend,
    *,
    columns_known: bool = True,
) -> str:
    """Return the query a run sends to stage the rows of `table` that `readers` read (see `_inexact_readers`).

    Without `columns_known`, the table's columns aren't looked up (see `_fetched_select`).
    """
    columns = _copied_columns(table, readers, backend, columns_known=columns_known)
    return f"SELECT {columns} FROM {backend.table_ref(table)} {_fetch_where(groups, backend, table)}"  # noqa: S608


def copy_parts(readers: list[DataQualityCheck]) -> list[tuple[str, list[DataQualityCheck]]]:
    """Return the checks reading a table's staged rows (see `_inexact_readers`) by copy, with its index's suffix.

    A source-query check's (e.g. a FreshnessCheck's, of every day up to its) in a copy apart, with only its columns,
    so that the others' columns are copied for their days only (https://github.com/ottogroup/koality/issues/919).
    """
    sources: list[DataQualityCheck] = [check for check in readers if isinstance(check, SourceQueryCheck)]
    others = [check for check in readers if not isinstance(check, SourceQueryCheck)]
    return [("", others), ("_sources", sources)] if sources and others else [("", readers)]


def direct_copy_ref(catalog: str, index: int | str, table: str) -> tuple[str, str]:
    """Return the quoted schema and table of the copy of `table` at the position `index` of `_inexact_readers`.

    In a schema of its own, named as the table, whose name a filter may qualify a column with. The `index` of a copy of
    some of its checks' rows (see `CheckExecutor._own_copy_errors`) has their number too, e.g. `0_1`.
    """
    schema = quote_identifier(f"koality_copy_{index}")
    return schema, f"{quote_identifier(catalog)}.{schema}.{quote_identifier(split_table_name(table)[-1])}"


def _copied_columns(
    table: str,
    readers: Iterable[DataQualityCheck],
    backend: Backend,
    *,
    columns_known: bool = True,
) -> str:
    """Return the select list of the columns of `table` that `readers` read, for its copy (`_stage_direct_copies`).

    As a fetch with a database_accessor selects them (`_required_columns`), but each by its own name, which the checks
    read without one: a struct field's column, an expression's columns (`_fetched_select`); `*` if a check reads all, or
    none reads any (a CountCheck of rows).
    A diagnostics' key column the table lacks isn't selected: it's the check's `keys_error`, not the copy's.
    """
    columns: set[str] = set()
    keys: set[str] = set()
    for check in readers:
        columns.update(_required_columns(check).get(table, set()))
        keys.update(_key_columns(check))
    if "*" in columns:
        return "*"
    if columns_known and (table_columns := _table_columns(table, backend)) is not None:
        columns -= {key for key in keys if _top_level_column(key) not in table_columns}
    return _fetched_select(columns, backend, table, columns_known=columns_known) or "*"


def source_aggregate(check: DataQualityCheck, backend: Backend) -> str | None:
    """Return the check's aggregate in `backend`'s SQL, None if its value isn't computed at the source.

    Not where a filter of the check selects other rows there than in DuckDB (`_inexact_filter`), e.g. a text filter
    where the source compares text by a collation (https://github.com/ottogroup/koality/issues/476), nor where it
    computes aggregates otherwise (`Backend.aggregates_like_duckdb`). As the check's table's database computes it
    (`SqlDialect.for_table`), e.g. by SQL Server's collation (https://github.com/ottogroup/koality/issues/715).
    """
    if not backend.aggregates_like_duckdb or (aggregate := check.source_aggregate(backend)) is None:
        return None
    dialect = backend.for_table(check.table)
    try:
        if dialect is not backend and (aggregate := check.source_aggregate(dialect)) is None:
            return None
    except (duckdb.Error, DatabaseError) as e:
        if _is_interruption(e):
            raise
        # The table can't be read (`DuckDBBackend.type_of`), which its rows' fetch reports
        return None
    return None if _inexact_filter(_row_group(check), backend, check.table) else aggregate


def aggregate_staging(
    checks: Iterable[DataQualityCheck],
    backend: Backend,
) -> dict[str, tuple[Callable[..., str], list[DataQualityCheck]]]:
    """Return a staged table name per table and filters whose checks' values are computed at the source.

    Each name has a function returning the query, in `backend`'s SQL, that computes the aggregates
    (`source_aggregate`) of those checks, one column each (the same aggregate once), and the rows as `koality_rows`,
    and the checks that read it; their `aggregate_table` and `aggregate_column` are set
    (https://github.com/ottogroup/koality/issues/238). The query is written when called: a connected backend looks the
    table up (`table_ref`), which can fail, e.g. on a broken view. Its `aggregates` (column: aggregate) select others.

    Checks whose filters differ only in their identifier filter's value (operator "="), e.g. those of an identifier
    filter's `each`, share one query with a row per value, `koality_segment` (`GROUP BY`): each reads its row
    (`aggregate_segment`, https://github.com/ottogroup/koality/issues/538). Those of an `each` with `value: "*"`
    (`each_distinct`) share one with a row per value of the identifier column, `koality_identifier`, at most the most
    values they take and one more (see `CheckExecutor._expand_each_distinct`); not where the source groups the column's
    values otherwise than DuckDB (`_groups_at_source`).
    """
    groups: dict[tuple[str, frozenset], list[tuple[DataQualityCheck, str]]] = {}
    distinct: dict[tuple[str, frozenset], list[tuple[DataQualityCheck, str]]] = {}
    for check in checks:
        if (aggregate := source_aggregate(check, backend)) is not None:
            if check.each_distinct is not None:
                if _groups_at_source(check, backend):
                    distinct.setdefault((check.table, _row_group(check)), []).append((check, aggregate))
                continue
            # Its own rows, e.g. a rolling window's days
            groups.setdefault((check.table, _row_group(check)), []).append((check, aggregate))
    segmented: dict[tuple[str, frozenset], list[frozenset]] = {}
    for table, filters in groups:
        segmented.setdefault((table, _without_identifier_value(filters)), []).append(filters)
    staging: dict[str, tuple[Callable[..., str], list[DataQualityCheck]]] = {}
    for index, ((table, _), segments) in enumerate(segmented.items()):
        name = f"koality_aggregates_{index}"
        columns: dict[str, str] = {}
        members = []
        for segment, filters in enumerate(segments):
            for check, aggregate in groups[table, filters]:
                check.aggregate_table = name
                check.aggregate_column = columns.setdefault(aggregate, f"koality_value_{len(columns)}")
                check.aggregate_segment = segment if len(segments) > 1 else None
                members.append(check)
        aggregates = {column: aggregate for aggregate, column in columns.items()}
        query = functools.partial(_aggregate_query, table, tuple(segments), backend, aggregates=aggregates)
        staging[name] = (query, members)
    _stage_distinct(distinct, staging, backend)
    return staging


def _stage_distinct(
    distinct: Mapping[tuple[str, frozenset], list[tuple[DataQualityCheck, str]]],
    staging: dict[str, tuple[Callable[..., str], list[DataQualityCheck]]],
    backend: Backend,
) -> None:
    """Add to `staging` (see `aggregate_staging`) the query of the values of each table and filters of `distinct`.

    Its checks are of an `each` with `value: "*"`, with their aggregates (check, aggregate).
    """
    for index, ((table, filters), found) in enumerate(distinct.items(), start=len(staging)):
        name = f"koality_aggregates_{index}"
        columns = {}
        for check, aggregate in found:
            check.aggregate_table = name
            check.aggregate_column = columns.setdefault(aggregate, f"koality_value_{len(columns)}")
            check.aggregate_segment = None
        members = [check for check, _ in found]
        column = _each_column(members[0])
        limit = max(cast("tuple[str, int]", check.each_distinct)[1] for check in members) + 1
        aggregates = {column: aggregate for aggregate, column in columns.items()}
        query = functools.partial(_values_query, table, filters, column, backend, limit=limit, aggregates=aggregates)
        staging[name] = (query, members)


def _each_column(check: DataQualityCheck) -> str:
    """Return the column of the identifier filter of `check`'s `each` with `value: "*"` (`each_distinct`)."""
    name = cast("tuple[str, int]", check.each_distinct)[0]
    return str(check.filters[name]["column"])


def _groups_at_source(check: DataQualityCheck, backend: Backend) -> bool:
    """Return whether `backend` groups the values of the identifier column of `check`'s `each_distinct` as DuckDB.

    As it compares them with "=" exactly (not by a collation, e.g. SQL Server's, nor a Postgres `real` in double
    precision, see `SqlDialect.filter_at_source`), and the check reads one day: a window's (e.g. `window_days`) values
    aren't its day's.
    """
    # A GROUP BY of a source that counts distinct values otherwise (e.g. MySQL's by its collation) merges values
    if _date_window(check) is not None or not backend.counts_distinct_exactly:
        return False
    probe = {"column": _each_column(check), "value": "", "operator": "=", "type": "identifier"}
    return backend.filter_at_source(probe, check.table) == "exact"


def _values_query(
    table: str,
    filter_group: frozenset,
    column: str,
    backend: Backend,
    *,
    limit: int | None = None,
    aggregates: Mapping[str, str] | None = None,
) -> str:
    """Return the query of the values of `column` in `table`'s rows of `filter_group` (see `_row_group`), at `backend`.

    With `aggregates` (column: aggregate, see `aggregate_staging`), a row per value (`koality_identifier`) with its rows
    (`koality_rows`) and aggregates, at most `limit` rows; without, how many values there are (`koality_values`).
    """
    condition, _ = _group_condition(filter_group, backend, table)
    dialect = backend.for_table(table)
    identifier = key = dialect.operand(column)
    if dialect.type_of(identifier) == "VARIANT":
        # One of its equal numbers, whose filter selects them all
        identifier, key = f"MIN({identifier})", distinct_key(identifier)
    where = f"WHERE {condition}" if condition else ""
    if aggregates is None:
        return f"""
            SELECT COUNT(*) AS koality_values
            FROM (SELECT {identifier} AS koality_identifier FROM {backend.table_ref(table)} {where} GROUP BY {key}) koality_found
            """  # noqa: E501, S608
    selected = [
        f"{identifier} AS koality_identifier",
        "COUNT(*) AS koality_rows",
        *(f"{aggregate} AS {name}" for name, aggregate in aggregates.items()),
    ]
    columns = ",\n                ".join(selected)
    return f"""
            SELECT
                {columns}
            FROM {backend.table_ref(table)}
            {where}
            GROUP BY {key}
            {f"LIMIT {limit}" if limit is not None else ""}
            """  # noqa: S608


def _identifier_value_filter(filter_group: frozenset) -> tuple[str, frozenset] | None:
    """Return the identifier filter of `filter_group` (see `_row_group`) that selects one value with "=", if any."""
    for name, cfg_items in filter_group:
        cfg = dict(cfg_items)
        if cfg.get("type") == "identifier" and cfg.get("operator", "=") == "=" and identifier_selects(cfg):
            return name, cfg_items
    return None


def _without_identifier_value(filter_group: frozenset) -> frozenset:
    """Return `filter_group` without its identifier filter's value, if it selects one (`_identifier_value_filter`)."""
    if (found := _identifier_value_filter(filter_group)) is None:
        return filter_group
    name, cfg_items = found
    without = frozenset((key, value) for key, value in cfg_items if key != "value")
    return (filter_group - {found}) | {(name, without)}


def _inexact_filter(filter_group: frozenset, backend: Backend, table: str) -> bool:
    """Return whether a filter of `filter_group` (see `_row_group`) on `table` selects other rows at `backend`.

    Than in DuckDB, or isn't applied there at all (`SqlDialect.filter_at_source`).
    """
    return any(backend.filter_at_source(dict(cfg_items), table) != "exact" for _, cfg_items in filter_group)


def _aggregate_query(
    table: str,
    filter_groups: tuple[frozenset, ...],
    backend: Backend,
    *,
    aggregates: Mapping[str, str],
    segment: int | None = None,
    without_values: bool = False,
) -> str:
    """Return the query of `aggregates` (column: aggregate, see `aggregate_staging`) on the rows of `table`.

    Those of the one filter group in `filter_groups` (or of the one at the position `segment`; `without_values`: of
    the rows of all values, without the identifier filter, for a count), or of several that
    differ only in their identifier filter's value: then a row per group, its position as `koality_segment`, selected
    by its identifier filter's condition, and `koality_matches`, the values its rows match (more than its rows where a
    source takes two values as one, e.g. `1` and `"01"` of a number column, see `_stage_grouped_values`).
    """
    selected = ["COUNT(*) AS koality_rows", *(f"{aggregate} AS {column}" for column, aggregate in aggregates.items())]
    if segment is not None:
        filter_groups = (filter_groups[segment],)
    elif without_values and (identifier := _identifier_value_filter(filter_groups[0])) is not None:
        filter_groups = (filter_groups[0] - {identifier},)
    if len(filter_groups) == 1:
        condition, _ = _group_condition(filter_groups[0], backend, table)
        group_by = ""
    else:
        found = [cast("tuple[str, frozenset]", _identifier_value_filter(filters)) for filters in filter_groups]
        condition, _ = _group_condition(filter_groups[0] - {found[0]}, backend, table)
        values = [_group_condition(frozenset({identifier}), backend, table)[0] for identifier in found]
        grouped = "CASE " + " ".join(f"WHEN {value} THEN {index}" for index, value in enumerate(values)) + " END"
        matches = _balanced([f"CASE WHEN {value} THEN 1 ELSE 0 END" for value in values], "+")
        selected[:0] = [f"{grouped} AS koality_segment", f"SUM({matches}) AS koality_matches"]
        any_value = _values_condition(found, backend, table) or " OR ".join(values)
        condition = f"{condition} AND ({any_value})" if condition else any_value
        group_by = f"\n            GROUP BY {grouped}"
    columns = ",\n                ".join(selected)
    return f"""
            SELECT
                {columns}
            FROM {backend.table_ref(table)}
            {f"WHERE {condition}" if condition else ""}{group_by}
            """  # noqa: S608


def source_query_staging(checks: Iterable[DataQualityCheck]) -> dict[str, SourceQueryCheck]:
    """Return a staged table name per distinct source query the checks read, with a check that reads it.

    That is a FreshnessCheck's latest value or a DateGapCheck's rows per day (a `SourceQueryCheck`'s). Each check's
    `staged_table` is set to its name, and an earlier fetch's `source_error` cleared
    (https://github.com/ottogroup/koality/issues/483); checks with the same query (table, column, filters and day) share
    one. The executor stages `check.source_query` of each, in the backend's SQL (DuckDB's without a database_accessor).
    """
    staging: dict[str, SourceQueryCheck] = {}
    names: dict[str, str] = {}
    for check in checks:
        if isinstance(check, SourceQueryCheck):
            name = names.setdefault(check.source_query(), f"koality_{check.staged_name}_{len(names)}")
            staging.setdefault(name, check)
            check.staged_table = name
            check.source_error = None
    return staging


#: Its name before DateGapCheck's rows per day were staged too, kept so that existing code keeps working
freshness_staging = source_query_staging


def fetches_source_rows(check: SourceQueryCheck, backend: Backend) -> bool:
    """Return whether a run fetches the rows of `check`'s source query from `backend` (see `source_fetch`).

    Also of a check column the source computes otherwise than DuckDB (`SourceQueryCheck.computed_at`, e.g. `items[1]`,
    the second element in BigQuery), which the fetch doesn't filter on (https://github.com/ottogroup/koality/issues/912).
    """
    dialect = backend.for_table(check.table)
    evaluates = dialect.evaluates(backend.column(check.check_column)) and check.computed_at(dialect)
    inexact = not evaluates or _inexact_filter(_filter_key(check.filters), backend, check.table)
    return inexact and check.source_where(backend) is not None


def source_fetch(check: SourceQueryCheck, backend: Backend, *, columns_known: bool = True) -> tuple[str, bool]:
    """Return the query a run sends to the source for `check`'s source query, and whether it fetches rows.

    Its source query, in `backend`'s SQL; but at a source comparing text by a collation (`compares_text_exactly`), e.g.
    SQL Server, whose extension sends a text filter to it as it is and where it may select more rows (e.g. 'OK' for
    'ok'), a check with a text filter fetches the rows it selects there (only the columns it reads), and its source
    query is computed on them in DuckDB, which compares exactly (https://github.com/ottogroup/koality/issues/506). So
    too with another filter the source doesn't apply as DuckDB does (`SqlDialect.filter_at_source`). Without
    `columns_known`, the table's columns aren't looked up (see `_fetched_select`).
    """
    table_ref = backend.table_ref(check.table)
    dialect = backend.for_table(check.table)
    if not fetches_source_rows(check, backend) or (where := check.source_where(dialect)) is None:
        return check.source_query(dialect, table_ref), False
    select = _fetched_select(_staged_check_columns(check), backend, check.table, columns_known=columns_known)
    return f"SELECT {select} FROM {table_ref} {where}", True  # noqa: S608


def _fetched_select(
    columns: Iterable[str],
    backend: Backend,
    table: str | None = None,
    *,
    columns_known: bool = True,
) -> str:
    """Return the select list of the top-level columns of `columns`, each once, for a fetch of rows from `backend`.

    Compared ignoring case, as DuckDB does (`TS` and `ts` are one; the first spelling in sorted order is kept). A name
    configured quoted, or that isn't a plain name (e.g. `my-col`), is quoted (e.g. `"load time"`,
    https://github.com/ottogroup/koality/issues/532); each is written as the backend writes a column. A malformed
    name (e.g. `"my col`, an unbalanced quote) is kept as written, so the fetch fails on it rather than the check's
    query on the fetched rows (https://github.com/ottogroup/koality/issues/575). Of an expression, the columns it
    references, on which DuckDB then computes it: with `table`'s columns (`Backend.columns`), of any one that isn't a
    column of it, e.g. `x * 10` or `orders.x` (the column `x` qualified with its table), while a column named `x * 10`
    is fetched as it is (https://github.com/ottogroup/koality/issues/731); without them, of a call or a cast (e.g. a
    filter's `CAST(x AS DOUBLE)`). Without `columns_known` (e.g. `koality explain` without a connection), they
    aren't looked up, and each name an expression references is taken for a column of the table, as a run of a table
    with that column fetches it (https://github.com/ottogroup/koality/issues/770).
    """
    columns = sorted(columns)
    table_columns: Mapping[str, str] | None = None
    if table is not None and any(_may_be_expression(c, table) for c in columns):
        table_columns = _table_columns(table, backend) if columns_known else {}
    names: dict[str, str] = {}
    malformed: list[str] = []
    for column in columns:
        if table_columns is None:
            # Any other may be a column's name
            referenced = _expression_columns(column) if "(" in column or "::" in column else []
        elif columns_known or _may_be_expression(column, table):
            referenced = _columns_of_expression(column, cast("str", table), table_columns)
        else:
            # A name, also not looked up: as written
            referenced = []
        if referenced:
            for name in referenced:
                names.setdefault(name.lower(), backend.column(_referenced_name(name, column, backend, table_columns)))
            continue
        try:
            name = split_table_name(column)[0]
        except ValueError:
            malformed.append(column)
            continue
        quoted = column.lstrip().startswith('"') or not _PLAIN_NAME.fullmatch(name)
        names.setdefault(name.lower(), backend.column(quote_identifier(name) if quoted else name))
    return ", ".join([*(names[key] for key in sorted(names)), *malformed])


def _referenced_name(name: str, expression: str, backend: Backend, table_columns: Mapping[str, str] | None) -> str:
    """Return the column `name` that `expression` references, as a fetch from `backend` names it.

    One of `table_columns` (as stored) quoted unless the source reads it unquoted so (`_fetched_name`), e.g. Snowflake's
    `"MyCol"`, which it would read as `MYCOL` unquoted; another quoted so too if `expression` quotes it
    (https://github.com/ottogroup/koality/issues/972). Else unquoted if it's a plain name: DuckDB's and BigQuery's
    names are told apart ignoring case.
    """
    stored = table_columns is not None and table_columns.get(name.lower()) == name
    if stored or _written_name(name, expression) != name:
        return _fetched_name(name, backend)
    return name


def _may_be_expression(column: str, table: str | None) -> bool:
    """Return whether `column` may be an expression of `table`'s columns, not one, which only its columns tell.

    Not a name, a quoted one or a struct field's path; but a path starting with a name of `table`'s (e.g. `orders.x`).
    """
    try:
        parts = split_table_name(column)
    except ValueError:
        # E.g. `"Amount" * 10`
        return True
    if len(parts) == 1 and (_PLAIN_NAME.fullmatch(column) or column.lstrip().startswith('"')):
        return False
    if _is_plain_name(column):
        try:
            qualifiers = {part.lower() for part in split_table_name(table or "")}
        except ValueError:
            return False
        return parts[0].lower() in qualifiers
    return True


def _table_columns(table: str | None, backend: Backend) -> dict[str, str] | None:
    """Return `table`'s columns at `backend` by their lower-cased names, None without a table or if they can't be read.

    Then a fetch fails on a column it lacks, as it would anyway.
    """
    if table is None:
        return None
    try:
        return {column.lower(): column for column in backend.columns(table)}
    except (duckdb.Error, DatabaseError) as e:
        if _is_interruption(e):
            raise
        log.debug("Could not look up the columns of %s: %s", table, backend.masked(e))
        return None


def _columns_of_expression(column: str, table: str, table_columns: Mapping[str, str]) -> list[str]:
    """Return the columns of `table` (`table_columns`, see `_table_columns`) that `column`, if not one, references.

    As `table_columns` names them; [] for a column of `table` (also a struct field of one), or one DuckDB can't read.
    A name that isn't a column is kept, so the fetch fails on it.
    """
    try:
        if split_table_name(column)[0].lower() in table_columns:
            return []
    except ValueError:
        pass
    read = _referenced_columns(column)
    if isinstance(read, str) or not read:
        return []
    try:
        qualifiers = tuple(part.lower() for part in split_table_name(table))
    except ValueError:
        qualifiers = ()
    parsed = _parsed_condition(column)
    spelled = {
        name.lower(): name
        for names in (_column_references(parsed, frozenset()) if isinstance(parsed, dict) else [])
        for name in names
    }
    referenced = []
    for path in sorted(read):
        # The part after the table's name (or a suffix of its qualified name) qualifying it, if any
        lengths = [
            length
            for length in range(len(qualifiers) + 1)
            if len(path) > length and path[:length] == qualifiers[len(qualifiers) - length :]
        ]
        found = next((path[length] for length in lengths if path[length] in table_columns), path[lengths[-1]])
        # One the table hasn't (or without its columns) as the expression spells it, e.g. `MyCol` of `"MyCol"`
        referenced.append(table_columns.get(found) or spelled.get(found, found))
    return referenced


def schema_staging(checks: Iterable[DataQualityCheck], backend: Backend | None = None) -> dict[str, SchemaCheck]:
    """Return a staged table name per table whose column types the SchemaChecks read, with a check that reads it.

    Each check's `staged_table` is set to its name; checks of the same table share one. The executor stages the
    table's `Backend.column_types` as rows of (column_name, column_type). Each check's `pseudo_columns` are set to
    `backend`'s (if given), which `column_types` lists but the table doesn't store
    (https://github.com/ottogroup/koality/issues/540).
    """
    staging: dict[str, SchemaCheck] = {}
    names: dict[str, str] = {}
    for check in checks:
        if isinstance(check, SchemaCheck):
            if backend is not None:
                check.pseudo_columns = backend.pseudo_columns
            name = names.setdefault(check.table, f"koality_schema_{len(names)}")
            staging.setdefault(name, check)
            check.staged_table = name
    return staging


def remote_staging(
    checks: Iterable[DataQualityCheck],
) -> list[tuple[TwoTableCheck, Literal["left", "right"], str]]:
    """Return each two-table check's side in another database with the name of what's staged of it.

    The executor stages the side's `remote_query` (e.g. a ReconciliationCheck's aggregate, a RowDiffCheck's rows) under
    that name, and `koality explain` shows the checks reading it (https://github.com/ottogroup/koality/issues/370).
    """
    staging: list[tuple[TwoTableCheck, Literal["left", "right"], str]] = []
    for check in checks:
        if isinstance(check, TwoTableCheck):
            for side in check.remote_sides:
                prefix = "koality_reconciliation" if isinstance(check, ReconciliationCheck) else "koality_remote"
                staging.append((check, side, f"{prefix}_{len(staging)}"))
    return staging


def fetches_remote_rows(check: TwoTableCheck, side: Literal["left", "right"], backend: Backend) -> bool:
    """Return whether a run fetches the rows of a two-table check's side from `backend` (see `remote_fetch`).

    Also at a source that computes aggregates otherwise than DuckDB (`Backend.aggregates_like_duckdb`), and for an
    aggregate (or column) that its scanned rows may give another value (`SqlDialect.evaluates`). And for a
    ReconciliationCheck's aggregate that a source running its own SQL (`Backend.parses_like_duckdb` False, e.g.
    BigQuery) may compute by a collation of the table (`SqlDialect.collates`), e.g. `COUNT(DISTINCT status)` of a
    case-insensitive one, if DuckDB can run it (`is_duckdb_sql`): not e.g. BigQuery's `REGEXP_CONTAINS`, which only the
    source computes (https://github.com/ottogroup/koality/issues/966). DuckDB computes the aggregate on an attached
    catalog's scan, also SQL Server's and MySQL's (https://github.com/ottogroup/koality/issues/531).
    """
    if not backend.aggregates_like_duckdb:
        return True
    filters, table = (
        (check.filters_left, check.left_table) if side == "left" else (check.filters_right, check.right_table)
    )
    dialect = backend.for_table(table)
    expressions = check.remote_expressions(side, dialect)
    return (
        _inexact_filter(_filter_key(filters), backend, table)
        or not all(dialect.evaluates(expression) for expression in expressions)
        or (
            isinstance(check, ReconciliationCheck)
            and not backend.parses_like_duckdb
            and any(dialect.collates(expression) for expression in expressions)
            and all(_reads_alike(expression, dialect) for expression in expressions)
        )
    )


def _reads_alike(expression: str, dialect: SqlDialect) -> bool:
    r"""Return whether DuckDB can run `expression`, SQL of `dialect`'s source, and reads its texts as the source does.

    Not e.g. BigQuery's `REGEXP_CONTAINS` (`is_duckdb_sql`), nor `'a\tb'`, a tab in BigQuery and Snowflake
    (`reads_texts_otherwise`).
    """
    if not is_duckdb_sql(expression):
        return False
    return not (dialect.backslash_escapes and reads_texts_otherwise(expression, dialect.sql_lexer))


def remote_fetch(
    check: TwoTableCheck,
    side: Literal["left", "right"],
    backend: Backend,
    *,
    columns_known: bool = True,
) -> tuple[str, bool]:
    """Return the query a run sends to a two-table check's side in another database, and whether it fetches rows.

    Its `remote_query`, in `backend`'s SQL; but at a source comparing text by a collation (`compares_text_exactly`),
    e.g. SQL Server, a side with a text filter fetches the rows its filters select there (`source_filters`, only the
    columns it reads), and its `remote_query` is computed on them in DuckDB, which filters them again exactly
    (https://github.com/ottogroup/koality/issues/528). So too with another filter the source doesn't apply as DuckDB
    does (`SqlDialect.filter_at_source`). Without `columns_known`, the table's columns aren't looked up (see
    `_fetched_select`).
    """
    table = check.left_table if side == "left" else check.right_table
    table_ref = backend.table_ref(table)
    dialect = backend.for_table(table)
    if not fetches_remote_rows(check, side, backend):
        return check.remote_query(side, dialect, table_ref), False
    filters = check.filters_left if side == "left" else check.filters_right
    columns = [
        *_fetched_side_columns(check, side, backend, columns_known=columns_known),
        *sorted(_filter_columns(filters, fetched=False)),
    ]
    # None at all (e.g. of `COUNT(*)` without filters): all, as a fetch of a table's rows for a CountCheck
    select = "" if "*" in columns else _fetched_select(columns, backend, table, columns_known=columns_known)
    if not select:
        # With a pseudo-column the filters or the aggregate read (e.g. BigQuery's _PARTITIONDATE, also in
        # `DATE(_PARTITIONTIME)`), which `*` leaves out and DuckDB reads on the fetched rows
        read_names: set[str] = set()
        for sql in [*columns, *check.remote_expressions(side, dialect)]:
            read_names |= {sql.lower()} if sql != "*" and _is_plain_name(sql) else referenced_names(sql) or set()
        pseudo = sorted(name for name in backend.pseudo_columns if name.lower() in read_names)
        select = ", ".join(["*", *pseudo])
    where = DataQualityCheck.assemble_where_statement(
        source_filters(filters, backend, table),
        strip_dotted_columns=False,
        dialect=dialect,
    )
    return f"SELECT {select} FROM {table_ref} {where}", True  # noqa: S608


def _fetched_side_columns(
    check: TwoTableCheck,
    side: Literal["left", "right"],
    backend: Backend,
    *,
    columns_known: bool = True,
) -> list[str]:
    """Return the columns a run fetches of a two-table check's side whose rows it fetches from `backend`.

    Its `side_columns`, where `*` stands for all; but of a ReconciliationCheck's side without `columns_left`
    (`columns_right`), the columns its aggregate references (`_aggregate_columns`), all only if they can't be told
    (https://github.com/ottogroup/koality/issues/968); with `["*"]`, all. See `remote_fetch`.
    """
    read = check.side_columns(fetched=True)[0 if side == "left" else 1]
    if (
        isinstance(check, ReconciliationCheck)
        and (check.columns_left if side == "left" else check.columns_right) is None
    ):
        table = check.left_table if side == "left" else check.right_table
        # As DuckDB computes it on the fetched rows (`_stage_on_rows`)
        (aggregate,) = check.remote_expressions(side, DUCKDB_DIALECT)
        referenced = _aggregate_columns(aggregate, table, backend, columns_known=columns_known)
        if referenced is not None:
            read = [*(column for column in read if column != "*"), *referenced]
    return read


def _aggregate_columns(
    aggregate: str,
    table: str,
    backend: Backend,
    *,
    columns_known: bool = True,
) -> list[str] | None:
    """Return the columns of `table` at `backend` that the SQL `aggregate` references; None if they can't be told.

    By DuckDB's parse, each as DuckDB binds it on the fetched rows, named as the table (`_stage_on_rows`): a struct
    field's column (`info` of `info.shop`), the table's column `x` of `orders.x` (else the struct `orders`'s field); not
    a lambda's parameter, nor a name DuckDB reads without a table (e.g. `current_date`) unless the table has such a
    column. Each is one of the table's columns (`Backend.columns`), ignoring case as DuckDB does, written as stored,
    quoted unless the source reads it unquoted so (`Backend.stored_name`, e.g. Snowflake's `"Amount"`). [] of an
    aggregate without columns, e.g. `COUNT(*)`. None of SQL DuckDB can't run as it is (`is_duckdb_sql`, e.g. a macro of
    `database_setup`, whose columns its parse doesn't show), with a subquery, a star (`COLUMNS(*)`) or a position
    (`#2`), or of a reference that isn't one column of the table (e.g. `orders`, the row itself, or of columns told
    apart by case), or if the table's columns can't be looked up. Without `columns_known` (`koality explain` without a
    connection), each as the aggregate writes it.
    """
    parsed = _parsed_value(aggregate) if is_duckdb_sql(aggregate) else None
    if parsed is None or any(
        expression.get("class") in {"SUBQUERY", "STAR", "POSITIONAL_REFERENCE"} for expression in _json_objects(parsed)
    ):
        return None
    alias = _table_qualifiers(table, direct=False)
    # Each with the names it may read: of one qualified with the table's name, its column first, as DuckDB binds it
    references = [
        ([names[1], names[0]] if len(names) > 1 and (names[0].lower(),) == alias else [names[0]])
        for names in _column_references(parsed, frozenset())
    ]
    # Whether DuckDB reads it without a table, unless the table has such a column
    session = [len(names) == 1 and _is_session_value(names, aggregate) for names in references]
    if not columns_known:
        if any(len(names) == 1 and (names[0].lower(),) == alias for names in references):
            return None
        written = (names[0] for names, of_session in zip(references, session, strict=True) if not of_session)
        return sorted({_written_name(name, aggregate) for name in written})
    return _stored_columns(list(zip(references, session, strict=True)), table, backend)


def _stored_columns(references: list[tuple[list[str], bool]], table: str, backend: Backend) -> list[str] | None:
    """Return the column of `table` at `backend` of each of `references`, the first of its names it has.

    Found ignoring case, as DuckDB does, and written as `_fetched_name` writes it; none of one DuckDB reads without a
    table (its second) that the table hasn't. None if another has none or more than one (told apart by case), or if the
    columns can't be looked up, also without references: a filter's expression would be fetched as written.
    """
    try:
        listed = backend.columns(table)
    except (duckdb.Error, DatabaseError) as e:
        if _is_interruption(e):
            raise
        log.debug("Could not look up the columns of %s: %s", table, backend.masked(e))
        return None
    stored: dict[str, list[str]] = {}
    for column in listed:
        stored.setdefault(column.lower(), []).append(column)
    columns = set()
    for names, of_session in references:
        found = next((stored[name.lower()] for name in names if name.lower() in stored), [])
        if not found and of_session:
            continue
        if len(found) != 1:
            return None
        columns.add(_fetched_name(found[0], backend))
    return sorted(columns)


def _written_name(name: str, sql: str) -> str:
    """Return the column `name` as the SQL `sql` writes it: quoted if it isn't a plain name or `sql` quotes it."""
    # At byte offsets
    encoded, quoted = sql.encode(), quote_identifier(name)
    if _PLAIN_NAME.fullmatch(name) and not any(
        encoded.startswith(quoted.encode(), position) for position, _ in duckdb.tokenize(sql)
    ):
        return name
    return quoted


def _fetched_name(name: str, backend: Backend) -> str:
    """Return the column `name`, as `backend`'s source stores it, quoted unless the source reads it unquoted so.

    E.g. Snowflake's `STATUS` unquoted, its `"Amount"` or `"status"` quoted (it folds a plain name to upper case).
    """
    try:
        stored = backend.stored_name(name)
    except ValueError:
        return quote_identifier(name)
    return name if _PLAIN_NAME.fullmatch(name) and stored in (None, (name,)) else quote_identifier(name)


def _group_condition(
    filter_group: frozenset,
    backend: Backend,
    table: str | None = None,
    *,
    fetched: bool = False,
) -> tuple[str, str]:
    """Return the condition of one check's filter group (its filters ANDed) and that of its date filters alone.

    Either is "" without conditions; a group without any selects all rows. With `fetched`, of rows DuckDB filters
    again, without the filters the source doesn't apply to the rows of `table` as DuckDB does (see `source_filters`).
    """
    dialect = backend.for_table(table)
    filters: dict[str, dict[str, Any]] = {}
    ranges = []
    # By name, so that the query doesn't depend on the set's order
    for name, cfg_items in sorted(filter_group, key=lambda item: item[0]):
        # Back to lists, the type filter values have everywhere else (e.g. in a backend's literals)
        cfg = {key: list(value) if isinstance(value, tuple) else value for key, value in cfg_items}
        if name != "__date_range__":
            filters[name] = cfg
            continue
        start, end = cfg["value"]
        column = dialect.operand(str(cfg["column"]), strict=True)
        ranges.append(dialect.day_condition(column, "BETWEEN", (start or None, end), cfg.get("format")))

    def where(selected: dict[str, dict[str, Any]]) -> list[str]:
        # Dotted columns (e.g. "value.shopId") stay as they are, as the source names them
        statement = DataQualityCheck.assemble_where_statement(selected, strip_dotted_columns=False, dialect=dialect)
        return [condition] if (condition := statement.strip().removeprefix("WHERE").strip()) else []

    dates = where({name: cfg for name, cfg in filters.items() if cfg.get("type") == "date"})
    applied = source_filters(filters, backend, table) if fetched else filters
    condition = " AND ".join(f"({condition})" for condition in [*ranges, *where(applied)])
    return condition, " AND ".join(f"({condition})" for condition in [*ranges, *dates])


def _fetch_where(filter_groups: Iterable[frozenset], backend: Backend, table: str | None = None) -> str:
    """Return the WHERE clause of the rows any of the checks' filter groups selects ("" for all rows).

    Each group is one check's rows (its filters, with a rolling window's date range instead of its day), so the
    groups are ORed; a group without conditions (a check without filters) needs all rows. If every group has a date
    condition, their days are ANDed on their own too: a source prunes partitions (or skips row groups) by a date
    condition at the top, but can't by one only inside the ORed groups.
    """
    groups: set[tuple[str, str]] = set()
    for condition, date_condition in _group_conditions(filter_groups, backend, table):
        if not condition:
            return ""
        groups.add((condition, date_condition))
    conditions = sorted({condition for condition, _ in groups})
    if not conditions:
        return ""
    if len(conditions) == 1:
        return f"WHERE {conditions[0]}"
    where = " OR ".join(f"({condition})" for condition in conditions)
    date_conditions = sorted({date_condition for _, date_condition in groups})
    if "" in date_conditions:
        return f"WHERE {where}"
    days = " OR ".join(f"({date_condition})" for date_condition in date_conditions)
    return f"WHERE ({days}) AND ({where})"


def _group_conditions(
    filter_groups: Iterable[frozenset],
    backend: Backend,
    table: str | None = None,
) -> Iterator[tuple[str, str]]:
    """Return the conditions of fetched rows of `filter_groups` (see `_group_condition`), and of their date filters.

    Groups that differ only in their identifier filter's value, e.g. those of an `each`, are one: of their other
    filters and the values' condition (`_values_condition`), not an OR of a group per value
    (https://github.com/ottogroup/koality/issues/894).
    """
    by_others: dict[frozenset, list[tuple[str, frozenset]]] = {}
    for filter_group in filter_groups:
        if (identifier := _identifier_value_filter(filter_group)) is None:
            yield _group_condition(filter_group, backend, table, fetched=True)
        else:
            by_others.setdefault(filter_group - {identifier}, []).append(identifier)
    for others, identifiers in by_others.items():
        values = _values_condition(identifiers, backend, table, fetched=True) if len(identifiers) > 1 else None
        if values is None:
            for identifier in identifiers:
                yield _group_condition(others | {identifier}, backend, table, fetched=True)
            continue
        condition, date_condition = _group_condition(others, backend, table, fetched=True)
        yield (f"{condition} AND ({values})" if condition else f"({values})"), date_condition


def _values_condition(
    identifiers: Sequence[tuple[str, frozenset]],
    backend: Backend,
    table: str | None = None,
    *,
    fetched: bool = False,
) -> str | None:
    """Return the condition that a row has one of the values of `identifiers`, identifier filters selecting one each.

    The values whose filter is that a column (or what's compared with them, `koality.comparison`) equals them
    (`_group_condition`) are `IN` a list of those whose literal is of their type (`_literal_type`), as their common type
    is what each is compared as; the others' conditions ORed: an OR of a condition per
    value nests a level per value, which DuckDB's parser and a SQLite source (into which DuckDB pushes it) refuse from
    about 1,000 values (https://github.com/ottogroup/koality/issues/893, https://github.com/ottogroup/koality/issues/894).
    Lists of at most `_MOST_IN_VALUES` values, as e.g. Oracle takes them. None if there's no list of several values, the
    source doesn't evaluate `IN` as DuckDB does (`SqlDialect.evaluates_scans`), or doesn't filter by a value (with
    `fetched`, see `source_filters`).
    """
    dialect = backend.for_table(table)
    if not dialect.evaluates_scans:
        return None
    lists: dict[tuple[str, str], set[str]] = {}
    others: list[str] = []
    for identifier in identifiers:
        condition, _ = _group_condition(frozenset({identifier}), backend, table, fetched=fetched)
        if not condition:
            return None
        value = dict(identifier[1]).get("value")
        literal = dialect.format_filter_value(value, "=") if (type_ := _literal_type(value)) is not None else None
        suffix = f" = {literal})"
        if literal is not None and condition.startswith("(") and condition.endswith(suffix):
            lists.setdefault((condition[1 : -len(suffix)], str(type_)), set()).add(literal)
        else:
            others.append(condition)
    if all(len(literals) < 2 for literals in lists.values()):  # noqa: PLR2004 - a list of several values
        return None
    terms = [
        # E.g. `x LIKE 'A%' = true`'s operand in parentheses, as IN binds as tightly as LIKE
        f"{compared if all(_PLAIN_NAME.fullmatch(part) for part in compared.split('.')) else f'({compared})'}"
        f" IN ({', '.join(chunk)})"
        for (compared, _), literals in lists.items()
        for chunk in itertools.batched(sorted(literals), _MOST_IN_VALUES)
    ]
    return " OR ".join([*terms, *others])


def _literal_type(value: object) -> str | None:
    """Return the type of `value`'s literal in DuckDB, if it's text or an integer, else None.

    E.g. not of a float, whose literal is a DECIMAL or, with an exponent, a DOUBLE: in one `IN` list, 0.1 would be
    compared as a DOUBLE with a FLOAT column's 0.1, which it isn't.

    Examples:
        >>> (
        ...     _literal_type("a"),
        ...     _literal_type(2**31 - 1),
        ...     _literal_type(-(2**31)),
        ...     _literal_type(2**63),
        ...     _literal_type(0.1),
        ... )
        ('VARCHAR', 'INTEGER', 'BIGINT', None, None)

    """
    if isinstance(value, str):
        return "VARCHAR"
    if isinstance(value, bool):
        return "BOOLEAN"
    if isinstance(value, int) and value.bit_length() <= 63:  # noqa: PLR2004 - a BIGINT's
        return "INTEGER" if value.bit_length() <= 31 else "BIGINT"  # noqa: PLR2004 - an INTEGER's
    return None


def _balanced(terms: Sequence[str], operator: str) -> str:
    """Return `terms` joined by `operator` in parentheses of pairs, nested a level per halving, not per term.

    DuckDB's parser refuses an expression nested 1,000 levels deep, e.g. a sum of 1,000 terms
    (https://github.com/ottogroup/koality/issues/893).

    Examples:
        >>> _balanced(["a", "b", "c"], "+")
        '(a + (b + c))'

    """
    if len(terms) == 1:
        return terms[0]
    middle = len(terms) // 2
    return f"({_balanced(terms[:middle], operator)} {operator} {_balanced(terms[middle:], operator)})"


def _name_key(name: str) -> str:
    """Return the name DuckDB resolves `name` to, unquoted and case-folded: `"x_y"` and `X_y` are both `x_y`."""
    try:
        return "\0".join(split_table_name(name)).lower()
    except ValueError:
        return name.lower()


def _names_in(column: str) -> list[str]:
    """Return every name `column` (e.g. an expression) may read, e.g. `a_b` of `a_b + 0`; also other words of it."""
    return re.findall(r'"(?:[^"]|"")+"|[\w$]+', column)


def fetched_names(columns: Iterable[str], table_columns: Iterable[str] = ()) -> dict[str, str]:
    """Return the name each struct field (`a.b`) of `columns` is fetched under, as `fetch_query` fetches it.

    Its flattened name (`a_b`, see `flat_column`), with a suffix (`a_b_1`) if another fetched column, or with all
    columns fetched (`*`) one of `table_columns`, already has it, compared unquoted and ignoring case as DuckDB does:
    a check then reads its own column, not another of the same name
    (https://github.com/ottogroup/koality/issues/225). Nor does it have a name that an expression among `columns` (e.g.
    `a_b + 0`) reads (https://github.com/ottogroup/koality/issues/829). Other columns keep their names, and the same
    field written twice (`x.y`, `"x".y`) has one.
    """
    columns = sorted(column for column in set(columns) if column != "*")
    taken = {_name_key(column) for column in table_columns} | {
        _name_key(name) for column in columns if "." not in column for name in (column, *_names_in(column))
    }
    names: dict[str, str] = {}
    by_key: dict[str, str] = {}
    for column in columns:
        if "." not in column:
            continue
        if (key := _name_key(column)) in by_key:
            names[column] = by_key[key]
            continue
        base = name = flat_column(column)
        index = 1
        while _name_key(name) in taken:
            # Inside the quotes of a quoted flat name (e.g. `"meta_shop_1"`), so it stays a name
            name = f'{base[:-1]}_{index}"' if base.endswith('"') else f"{base}_{index}"
            index += 1
        taken.add(_name_key(name))
        names[column] = by_key[key] = name
    return names


def _with_expression_columns(columns: Iterable[str]) -> set[str]:
    """Return `columns` with the columns of each expression instead of it, as a fetch selects them.

    A check's query reads a filter (or its own) column as written, e.g. `upper(shop_id)` or `id % 2`, also one named so
    only in quotes, so it computes it on the fetched rows as DuckDB does on the source's
    (https://github.com/ottogroup/koality/issues/758, https://github.com/ottogroup/koality/issues/765,
    https://github.com/ottogroup/koality/issues/860).
    """
    fetched: set[str] = set()
    for column in columns:
        if referenced := _expression_columns(column):
            # As the expression writes it: quoted if it quotes it, e.g. Snowflake's `"MyCol"`, which it would read
            # unquoted as `MYCOL` (https://github.com/ottogroup/koality/issues/972); so is e.g. `current_date`, as a
            # source may read it as the function
            fetched.update(
                name
                if _written_name(name, column) == name and not _is_session_value([name], name)
                else quote_identifier(name)
                for name in referenced
            )
        else:
            fetched.add(column)
    return fetched


def fetched_columns(requirements: Mapping[str, set]) -> set[str]:
    """Return the columns a table's `data_requirements` fetch: the checks' and their diagnostics' key columns."""
    return set(requirements["columns"]) | set(requirements.get("key_columns", ()))


def _not_fetched(key_columns: Iterable[str], requirements: Mapping[str, set]) -> set[str]:
    """Return those of the `key_columns` a table has that a fetch of its `requirements` without them doesn't fetch."""
    columns = fetched_columns(requirements)
    fetched = {_name_key(column) for column in columns}
    return {key for key in key_columns if _name_key(key) not in fetched and ("*" not in columns or "." in key)}


class FetchPart(NamedTuple):
    """The rows of a table that one query fetches, and their columns (see `fetch_parts`)."""

    #: The filter groups whose rows it fetches (see `data_requirements`)
    filters: tuple[frozenset, ...]
    #: The columns it fetches
    columns: frozenset[str]


def _date_key(filter_group: frozenset) -> frozenset:
    """Return the date conditions of a filter group (see `_row_group`): its date filters and rolling window's days."""
    return frozenset(
        (name, cfg_items)
        for name, cfg_items in filter_group
        if name == "__date_range__" or ("type", "date") in cfg_items
    )


def _day_range(filter_group: frozenset) -> tuple[str, dt.date, dt.date] | None:
    """Return the date column and the first and last day a filter group selects, None if not a range of days."""
    dates = _date_key(filter_group)
    if len(dates) != 1:
        return None
    ((name, cfg_items),) = dates
    cfg = dict(cfg_items)
    value = cfg.get("value")
    if name == "__date_range__" and isinstance(value, tuple) and value[0]:
        first, last = value
    elif name != "__date_range__" and cfg.get("operator", "=") == "=" and value is not None:
        first = last = value
    else:
        return None
    try:
        return (
            _name_key(str(cfg.get("column"))),
            dt.date.fromisoformat(str(first)[:10]),
            dt.date.fromisoformat(
                str(last)[:10],
            ),
        )
    except ValueError:
        return None


def _days(filter_groups: Iterable[frozenset]) -> float:
    """Return how many days the filter groups select, infinite if unknown (not ranges of days of one date column)."""
    ranges = [_day_range(group) for group in filter_groups]
    if not ranges or any(found is None for found in ranges) or len({found[0] for found in ranges if found}) != 1:
        return math.inf
    days: set[int] = set()
    for _, first, last in (found for found in ranges if found):
        days.update(range(first.toordinal(), last.toordinal() + 1))
    return len(days)


def _cells(filter_groups: Iterable[frozenset], columns: Collection[str]) -> float:
    """Return a measure of what a part fetches: its days times its columns."""
    return _days(filter_groups) * max(len(columns), 1)


def _more(a: tuple[frozenset, frozenset[str]], b: tuple[frozenset, frozenset[str]]) -> float:
    """Return how much more two parts fetch merged than apart; 0 if either's days aren't known (merged then)."""
    more = _cells(a[0] | b[0], a[1] | b[1]) - _cells(*a) - _cells(*b)
    # Infinite days give an infinite difference (NaN), but of different date columns only infinite merged days
    if math.isnan(more) or (math.isinf(more) and (math.isinf(_cells(*a)) or math.isinf(_cells(*b)))):
        return 0
    return more


def fetch_parts(requirements: Mapping[str, set]) -> list[FetchPart]:
    """Return the parts of a table's fetch (`requirements`, see `data_requirements`), a query and staged table each.

    One part fetches every column of the rows any filter group selects. Groups of other days (e.g. a rolling window's)
    that read other columns are fetched by a part of their own, of their own columns, as long as that fetches fewer
    days times columns than together (https://github.com/ottogroup/koality/issues/669): e.g. 30 columns of a day and
    one column of 31 days, not 30 columns of 31 days. Each check reads the part of its own group, which selects its
    rows as a fetch of its table for that part's checks alone would. Groups of the same days are one part, so a table
    read on one day (the common case) has one part, as do one whose checks read all columns (`*`), one whose days
    aren't a range (e.g. a filter with `>=`, or none), and one with a CustomSqlCheck or a two-table check of the
    table on both sides, whose SQL reads the table once, or a check with `fetch_in_parts: false` (`one_part`).
    """
    filters = tuple(sorted(requirements["filters"], key=_canonical))
    every = fetched_columns(requirements)
    single = [FetchPart(filters, frozenset(every))]
    column_groups = requirements.get("column_groups", set())
    if "*" in every or not column_groups or requirements.get("one_part"):
        return single
    # Key columns not of a check's own group (e.g. a two-table check's) are fetched by every part
    shared = set(requirements.get("key_columns", ())) - set().union(*(columns for _, columns in column_groups))
    by_days: dict[frozenset, tuple[set[frozenset], set[str]]] = {}
    for filter_group, columns in column_groups:
        groups, read = by_days.setdefault(_date_key(filter_group), (set(), set()))
        groups.add(filter_group)
        # Not the diagnostics' key columns the table lacks (see `_with_existing_key_columns`)
        read.update((set(columns) | shared) & every)
    # In an order that doesn't depend on Python's hash seed, which breaks ties between merges
    parts = sorted(
        ((frozenset(groups), frozenset(read)) for groups, read in by_days.values()),
        key=_part_key,
    )
    # Merged while that fetches no more: the same columns (first), or days that overlap
    while len(parts) > 1:
        more, i, j = min(
            (-math.inf if a[1] == b[1] else _more(a, b), i, j)
            for i, a in enumerate(parts)
            for j, b in enumerate(parts)
            if i < j
        )
        if more > 0:
            break
        merged = (parts[i][0] | parts[j][0], parts[i][1] | parts[j][1])
        parts = sorted([*(part for index, part in enumerate(parts) if index not in (i, j)), merged], key=_part_key)
    if len(parts) == 1:
        return single
    # The fewest days first: staged under the table's name
    parts.sort(key=lambda part: (_days(part[0]), sorted(part[1]), sorted(_canonical(group) for group in part[0])))
    return [FetchPart(tuple(sorted(groups, key=_canonical)), columns) for groups, columns in parts]


def _part_key(part: tuple[frozenset, frozenset[str]]) -> tuple:
    """Return a part's (its filter groups' and columns') order, independent of Python's hash seed."""
    groups, columns = part
    return sorted(_canonical(group) for group in groups), sorted(columns)


def _canonical(filter_group: frozenset) -> str:
    """Return a filter group as text that doesn't depend on Python's hash seed, as a frozenset's repr does."""
    return repr(sorted((name, sorted(cfg_items, key=repr)) for name, cfg_items in filter_group))


def staged_parts(requirements: Mapping[str, set]) -> dict[frozenset, int]:
    """Return the part of a table's fetch (see `fetch_parts`) each filter group's rows are staged in, from 1.

    The first part is staged as the table is without parts, a later one under the table's name in a schema of its own
    (see `koality.checks.staged_schema`), so that SQL qualifying columns with the table's name reads it too.
    """
    return {group: index for index, part in enumerate(fetch_parts(requirements), start=1) for group in part.filters}


def check_groups(check: DataQualityCheck) -> dict[str, frozenset]:
    """Return the filter group (see `data_requirements`) of each table whose fetched rows `check` reads."""
    if isinstance(check, TwoTableCheck):
        return {
            table: _filter_key(filters)
            for side, table, filters in (
                ("left", check.left_table, check.filters_left),
                ("right", check.right_table, check.filters_right),
            )
            if side not in check.remote_sides
        }
    return {check.table: _row_group(check)}


def _as_stored(columns: list, table: str, backend: Backend) -> list:
    """Return `columns` with each quoted name the source reads in its case (e.g. Snowflake's `"status"`) as stored.

    If `table` has it in another case only, as one column (e.g. `STATUS`, created unquoted), as `_fetched_name` writes
    it, as DuckDB reads it ignoring case: e.g. an expression's `"status"` or `"order"` (a keyword DuckDB reads only
    quoted), which the fetch keeps quoted (`_with_expression_columns`) for a column created quoted, e.g. `"MyCol"`
    (https://github.com/ottogroup/koality/issues/972). Looked up only for such a name; kept as written if they can't be
    (as a configured quoted name always was), so then an expression's `"status"` of `STATUS` fails the fetch.
    """

    def reads_case(column: object) -> bool:
        if not isinstance(column, str) or not column.startswith('"') or "." in column:
            return False
        name = _top_level_name(column)
        try:
            return _PLAIN_NAME.fullmatch(name) is not None and backend.stored_name(column) != backend.stored_name(name)
        except ValueError:
            return False

    if not any(reads_case(column) for column in columns):
        return columns
    try:
        listed = backend.columns(table)
    except (duckdb.Error, DatabaseError) as e:
        if _is_interruption(e):
            raise
        log.debug("Could not look up the columns of %s: %s", table, backend.masked(e))
        return columns
    stored: dict[str, list[str]] = {}
    for column in listed:
        stored.setdefault(column.lower(), []).append(column)

    def as_stored(column: str) -> str:
        name = _top_level_name(column)
        found = stored.get(name.lower(), [])
        return _fetched_name(found[0], backend) if name not in found and len(found) == 1 else column

    return [as_stored(column) if reads_case(column) else column for column in columns]


def fetch_query(
    table: str,
    requirements: Mapping[str, set],
    backend: Backend,
    table_columns: Iterable[str] = (),
    index: int = 0,
) -> str:
    """Return the SELECT that fetches `table`'s required columns and rows from the source, in `backend`'s SQL.

    `requirements` is the table's entry of `data_requirements`: its filter groups (see `_fetch_where`) are combined
    into one WHERE clause. A struct field (`value.shopId`) is fetched under its name in `fetched_names`, which avoids
    `table_columns` (the table's columns, if all are fetched). Of a fetch in several parts (see `fetch_parts`), the
    query of the part at the position `index` (from 0; the part `index + 1` of `staged_parts`).
    """
    required = fetched_columns(requirements)
    fetch_part = fetch_parts(requirements)[index]
    raw_cols = sorted(fetch_part.columns)
    # All columns (e.g. for a CustomSqlCheck): a column named as well would be fetched twice, except a struct
    # field (fetched flattened) and a pseudo-column, which `*` leaves out (e.g. BigQuery's _PARTITIONTIME)
    # A pseudo-column (e.g. BigQuery's `_PARTITIONTIME`) unquoted, also one an expression quotes (`"_PARTITIONTIME"`)
    raw_cols = _as_stored(
        [
            _top_level_name(col)
            if isinstance(col, str) and "." not in col and _top_level_name(col).upper() in backend.pseudo_columns
            else col
            for col in raw_cols
        ],
        table,
        backend,
    )
    if "*" in raw_cols:
        raw_cols = [
            "*",
            *(
                col
                for col in raw_cols
                if isinstance(col, str) and ("." in col or col.upper() in backend.pseudo_columns)
            ),
        ]
    if not raw_cols:
        columns = "*"
    else:
        # Of all the columns named, as the executor names them for the checks (`*` leaves the others out here)
        names = fetched_names(required, table_columns)
        # The same column named twice, quoted and not (e.g. `x.y` and `"x".y`, `Shop` and `shop`): fetched once
        seen: set[str] = set()
        select_parts: list[str] = []
        for col in raw_cols:
            if col == "*":
                select_parts.append("*")
            elif (key := _name_key(col)) not in seen:
                seen.add(key)
                # A keyword quoted as the source quotes it, e.g. `"order"` (see `SqlDialect.column`)
                alias = f" AS {backend.column(names[col])}" if col in names else ""
                select_parts.append(f"{backend.column(col)}{alias}")
        columns = ", ".join(select_parts)

    where = _fetch_where(fetch_part.filters, backend, table)
    return f"""
            SELECT {columns}
            FROM {backend.table_ref(table)}
            {where}
            """  # noqa: S608


class _OtherThreads(logging.Filter):
    """A logging filter that drops the records of the thread that created it."""

    def __init__(self) -> None:
        super().__init__()
        self.thread = threading.get_ident()

    def filter(self, record: logging.LogRecord) -> bool:
        # Without threads logged (`logging.logThreads`), all of them
        return record.thread is not None and record.thread != self.thread


def _check_settings(config: Config) -> None:
    """Validate the tables the run writes, before connecting."""
    for name in ("result_table", "keys_table", "schema_table"):
        if (table := getattr(config.defaults, name)) is not None:
            validate_table_name(table, name)


class _KeysRows(Sequence[dict[str, Any]]):
    """The `keys_table` rows of checks' failing keys (see `CheckExecutor.write_failing_keys`), made when read.

    So a backend writing them in batches holds a batch's rows, not all of them
    (https://github.com/ottogroup/koality/issues/694).
    """

    def __init__(self, checks: Iterable[DataQualityCheck]) -> None:
        self._checks = [check for check in checks if check.result is not None and check.failing_keys]
        # The index after each check's last row: the rows of the checks up to it
        self._ends = list(itertools.accumulate(len(check.failing_keys) for check in self._checks))

    def __len__(self) -> int:
        return self._ends[-1] if self._ends else 0

    @staticmethod
    def _row(check: DataQualityCheck, keys: dict[str, Any]) -> dict[str, Any]:
        # Imported here: koality.report imports this module
        from koality.report import _plain  # noqa: PLC0415

        result = check.result or {}
        return {
            "DATE": result["DATE"],
            "METRIC_NAME": result["METRIC_NAME"],
            "TABLE": result["TABLE"],
            check.identifier_column: check.identifier,
            "COLUMN": result["COLUMN"],
            # Key columns differ between checks, so a JSON object of each row's; strict JSON, as in the reports
            "KEYS": json.dumps(_plain(keys), ensure_ascii=False),
        }

    def __iter__(self) -> Iterator[dict[str, Any]]:
        return (self._row(check, keys) for check in self._checks for keys in check.failing_keys)

    @overload
    def __getitem__(self, index: int) -> dict[str, Any]: ...
    @overload
    def __getitem__(self, index: slice) -> list[dict[str, Any]]: ...
    def __getitem__(self, index: int | slice) -> dict[str, Any] | list[dict[str, Any]]:
        if isinstance(index, slice):
            return [self[position] for position in range(*index.indices(len(self)))]
        position = index + len(self) if index < 0 else index
        if not 0 <= position < len(self):
            msg = "keys row index out of range"
            raise IndexError(msg)
        number = bisect.bisect_right(self._ends, position)
        check = self._checks[number]
        return self._row(check, check.failing_keys[position - (self._ends[number - 1] if number else 0)])


class CheckExecutor:
    """Provide all the logic to actually run checks.

    Contains methods to execute checks, to create the failed checks log,
    and to export DQM results to a database table.

    Args:
        config: Koality configuration object
        duckdb_client: DuckDB client for interacting with DuckDB (optional).
            If not provided, an in-memory connection will be created, with the config's `extensions` loaded
            and its `database_setup` run; a provided client is used as it is.
        verbose: Whether to log each check's query (default: the config's `defaults.verbose`), at DEBUG level on the
            `koality.executor` logger, which `koality run` shows then; in Python, configure that logger's level.
        send_alerts: Whether a run sends the config's `alerts` (see `koality.alerts`), e.g. False for a trial run.
        selection: The checks to run (`Selection`), all by default. Only they are created, fetched for, run, written,
            reported and alerted. One naming what the config doesn't have (e.g. a misspelled bundle) is refused here
            (`Selection.check`), before connecting (https://github.com/ottogroup/koality/issues/698).
        writes_log: Whether the executor writes the config's `log_path`, also when its `database_setup` fails here:
            False for one that doesn't run the checks (e.g. to call `find_missing_columns()`), so that it doesn't
            replace the run's log file (https://github.com/ottogroup/koality/issues/303), nor alert that it failed.
            The executor's `log_path` attribute (the config's, or None without `writes_log`) is where its runs write;
            set after creating it, it takes another file, or None for none. With it, a `log_path` that can't be
            written is refused when the executor is created (https://github.com/ottogroup/koality/issues/556).
        progress: Whether a run shows a progress bar of its checks on stderr: by default only if stderr is a terminal
            and tqdm's environment variable TQDM_DISABLE isn't set (https://github.com/ottogroup/koality/issues/692).

    An executor that created its connection (without `duckdb_client`) keeps it, and what its `database_setup`
    attached, open for further runs until `close()`; used as a context manager, it's closed at the end of the `with`
    block (https://github.com/ottogroup/koality/issues/691):

    ```python
    from koality import CheckExecutor
    from koality.models import Config

    config = Config.model_validate(
        {
            "name": "shop",
            "database_setup": "CREATE TABLE orders AS SELECT 1 AS amount;",
            "check_bundles": [
                {
                    "name": "orders",
                    "checks": [
                        {"check_type": "CountCheck", "table": "orders", "check_column": "*", "lower_threshold": 1},
                    ],
                },
            ],
        },
    )
    with CheckExecutor(config, send_alerts=False) as executor:
        results = executor.run()
    ```

    Raises:
        DatabaseSetupError: If the config's `database_setup` fails (a `DatabaseError`, and DuckDB's `duckdb.Error` as
            before, with DuckDB's error as its cause).
        DatabaseError: If the `database_accessor` isn't attached.
        KoalityError: If the `log_path` can't be written, or an extension can't be installed or loaded
            (`ExtensionError`).

    """

    def __init__(  # noqa: PLR0915 - the attributes of a run
        self,
        config: Config,
        duckdb_client: duckdb.DuckDBPyConnection | None = None,
        verbose: bool | None = None,  # noqa: FBT001
        *,
        send_alerts: bool = True,
        writes_log: bool = True,
        masked_values: Iterable[str] = (),
        selection: Selection = Selection(),  # noqa: B008 - immutable
        progress: bool | None = None,
    ) -> None:
        """Initialize the check executor with configuration and optional DuckDB client.

        `masked_values` (database_setup's variable values, e.g. from `-dsv`) are masked in the checks' messages and
        diagnostics, which may repeat them in a query's error (https://github.com/ottogroup/koality/issues/434), in
        the problems `find_missing_columns` returns and in what the executor and its backends (`Backend.masked_values`)
        log.
        """
        self.send_alerts = send_alerts
        # An alert with `required` had something to send but couldn't send it, which `koality run` exits with 3 for
        # (https://github.com/ottogroup/koality/issues/869)
        self.alert_failed = False
        self.selection = selection
        self.progress = progress
        # A single value is one, not its characters
        self.masked_values = (masked_values,) if isinstance(masked_values, str) else tuple(masked_values)
        self.verbose = config.defaults.verbose if verbose is None else verbose
        self.config = config
        # The one path the executor writes, also when its setup fails (https://github.com/ottogroup/koality/issues/309)
        self.log_path = config.defaults.log_path if writes_log else None
        # Checked before connecting, since it needs no database
        self.result_table = self.config.defaults.result_table
        self.keys_table = self.config.defaults.keys_table
        #: Where the columns of SchemaChecks with `expected: previous` are kept between runs
        #: (https://github.com/ottogroup/koality/issues/631)
        self.schema_table = self.config.defaults.schema_table
        #: When the latest run persisted its results and keys (their INSERT_TIMESTAMP), None before
        self.insert_timestamp: dt.datetime | None = None
        #: When the latest run started (UTC), how many seconds loading its data and running its checks took, and each
        #: check's (its data-exists query and its own, in the order of `checks`), for the reports
        #: (https://github.com/ottogroup/koality/issues/566); None and empty before
        self.started_at: dt.datetime | None = None
        self.duration_seconds: float | None = None
        self.check_durations: list[float] = []
        #: The INSERT_TIMESTAMP of the rows the latest run wrote into `result_table` or `keys_table`, None if none
        self.written_insert_timestamp: dt.datetime | None = None
        #: Each check's (in the order of `checks`) of a run of several days, whose days each write their own; empty
        #: otherwise, when all have `written_insert_timestamp` (https://github.com/ottogroup/koality/issues/649)
        self.check_insert_timestamps: list[dt.datetime | None] = []
        #: The error (`run_error_text`: its type, or `interrupted`) that stopped the latest run after (some of) its
        #: checks had results: writing them or log_path, or on the day `stopped_on` of a run of several days; None if
        #: none, for the reports (https://github.com/ottogroup/koality/issues/648). Not the error itself, whose
        #: traceback would keep the executor and its connection alive.
        self.run_error: str | None = None
        self._check_selection()
        try:
            _check_settings(config)
            self._check_log_path()
            # A connection created here only lives as long as the executor, so in-memory results would be lost
            self._owns_connection = duckdb_client is None
            self.duckdb_client = (
                duckdb_client if duckdb_client is not None else connect(self.config.extension_directory)
            )
            # What `close()` closes, also if `duckdb_client` is replaced afterwards
            self._created_connection = self.duckdb_client if self._owns_connection else None
            self._closed = False
        except (Exception, KeyboardInterrupt) as e:
            self._report_run_error(e, alert=writes_log)
            raise
        self.database_provider = None
        try:
            if self._owns_connection:
                load_extensions(self.duckdb_client, self.config.extensions)
                with warning_of_created_databases(self.config.database_setup, self.masked_values):
                    self._run_database_setup()
            if self.config.database_accessor:
                self.database_provider = identify_database_provider(self.duckdb_client, self.config.database_accessor)
        except BaseException as e:
            # Before closing, so that a failing close() doesn't leave an earlier run's log file
            if isinstance(e, Exception | KeyboardInterrupt):
                # Also to the alerts, but not from an executor that doesn't run the checks (e.g. validate --connect);
                # DuckDB's error, whose type they name, not its wrapper's; not kept in a local, whose frame its
                # traceback keeps (https://github.com/ottogroup/koality/issues/943)
                self._report_run_error(
                    e.__cause__ if isinstance(e, DatabaseSetupError) and e.__cause__ else e,
                    alert=writes_log,
                )
            # Nobody gets the executor, so its own connection would stay open
            if self._owns_connection:
                self.duckdb_client.close()
            raise
        self._backend: Backend | None = None
        # The error `_stop` raised last, which a staging path's handler of its query's errors passes on (`_is_stop`);
        # weakly, as its traceback keeps the executor (https://github.com/ottogroup/koality/issues/943)
        self._stopped: weakref.ref[DatabaseError] | None = None
        # The staged tables of each table's fetch (see `_fetch_table`), and the one of each filter group
        self._staged_parts: dict[str, int] = {}
        # The tables `_stage_direct_copies` found missing, whose checks report it (and aren't staged again)
        self._missing_copies: set[str] = set()
        self._staged_groups: dict[str, dict[frozenset, int]] = {}
        # Why each of a table's diagnostics' key columns that weren't fetched wasn't (see `_keys_error_of`)
        self._unfetched_keys: dict[str, dict[str, str]] = {}
        # Whether the backends keep the types they looked up, for a run's days after its first (`_execute_days`)
        self._types_kept = False
        # Of each result's key, the first check's (see `_key_conflict`): of the checks created, then of those per value
        # of an `each` with `value: "*"` (https://github.com/ottogroup/koality/issues/538)
        self._seen: _Seen = {}
        # The backends of other attached databases a two-table check reads (see `backend_of`)
        self._accessor_backends: dict[str, Backend] = {}
        self._backend_key: tuple = ()
        self._backend_assigned = False

        self.checks: list[DataQualityCheck] = []
        # The day of `run(days)` that stopped with an error (see `_report_stopped_run`)
        self._stopped_on: dt.date | None = None
        self.check_failed = False
        self.check_errored = False
        # A check with severity: warning crossed its thresholds (WARN), or missing_data: warn found none, which doesn't
        # fail the run
        self.check_warned = False

        self.jobs_: list = []

        self.result_dicts: list[dict] = []
        self.persist_results = self.config.defaults.persist_results
        #: Each check's last RESULT and METRIC_NAME in result_table before the run (by the check's id), if an alert
        #: compares with it
        #: (`koality.alerts.last_results`, https://github.com/ottogroup/koality/issues/630)
        self.last_results: dict[int, tuple[str, str] | None] = {}

        # The rows missing (or None) per dataset, see `_get_dataset_cache_key`
        self._data_existence_cache: dict[tuple, MissingRows | None] = {}
        self._data_check_errors: dict[tuple, duckdb.Error | None] = {}
        # Unique per executor, so it never collides with user catalogs or concurrent executors
        self.staging_catalog = f"koality_stage_{uuid.uuid4().hex}"
        # While `find_missing_columns` binds what a run sends (None otherwise): each check's problems, the accessors
        # whose source can't tell its queries' columns without running them, and those that can't bind a query at all
        self._binding: list[tuple[DataQualityCheck, str]] | None = None
        self._untyped: set[str] = set()
        self._unbindable: set[str] = set()
        self._unbound_checks: set[int] = set()

    def _run_database_setup(self) -> None:
        """Run the config's `database_setup`, raising its error as a DatabaseSetupError, a DatabaseError and DuckDB's.

        So `except KoalityError` and the earlier `except duckdb.Error` both catch it; an interruption stays DuckDB's
        (https://github.com/ottogroup/koality/issues/693).
        """
        try:
            # All its statements run to their end: query() wouldn't run a last SELECT, nor raise its error
            # (https://github.com/ottogroup/koality/issues/728)
            self.duckdb_client.execute(self.config.database_setup)
            self.duckdb_client.complete()
        except duckdb.InterruptException:
            raise
        except duckdb.Error as e:
            raise wrapped_error(DatabaseSetupError, e) from e

    def close(self) -> None:
        """Close the connection the executor created, with what its `database_setup` attached; again does nothing.

        A connection passed as `duckdb_client`, or assigned to it afterwards, stays open: it's the caller's. Called at
        the end of a `with` block of the executor (https://github.com/ottogroup/koality/issues/691).
        """
        if self._created_connection is not None:
            self._created_connection.close()
            self._closed = True

    def __enter__(self) -> Self:
        """Return the executor, which `close()` closes at the end of the `with` block."""
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        """Close the executor (`close()`); a failure to close it is logged, not raised.

        It doesn't replace the error that ended the block, nor fail a block that did its work, e.g. a run whose
        results are written (https://github.com/ottogroup/koality/issues/736); `close()` raises it.
        """
        try:
            self.close()
        except Exception as e:  # noqa: BLE001 - the block's work is done, or its own error is the one raised
            log.warning("Could not close the executor's connection: %s", self._error_text(e))

    def _check_log_path(self) -> None:
        """Raise a KoalityError if `log_path` can't be written (`_log_path_problem`), without writing that to it."""
        if self.log_path and (problem := _log_path_problem(self.log_path, self.config.defaults.log_mode)):
            self.log_path = None
            raise KoalityError(problem)

    def _report_run_error(self, error: BaseException, *, alert: bool = True) -> None:
        """Write to `log_path` that the run stopped with `error` before its checks had results, and alert about it.

        Written first, so that an alert interrupted or hanging doesn't leave an earlier run's log file; not sent for an
        interruption, nor without `alert`.
        """
        self._write_run_error(error)
        if alert and not _is_interruption(error):
            self._send_run_error_alerts(error)

    def _send_run_error_alerts(
        self,
        error: BaseException,
        *,
        checks_ran: bool = False,
        stopped_on: dt.date | None = None,
    ) -> None:
        """Send `error`, its type only, to the alerts with `error` in their `on` (see `send_run_error_alerts`)."""
        if not self.send_alerts:
            return
        # Imported here: koality.alerts uses koality.report, which imports this module
        from koality.alerts import send_run_error_alerts  # noqa: PLC0415
        from koality.report import check_records, run_metadata  # noqa: PLC0415

        records = None
        if checks_ran or stopped_on is not None:
            try:
                records = check_records(self)
            except Exception as e:  # noqa: BLE001 - logged with its traceback
                # Still sent, without the checks' records
                self._log_traceback(logging.ERROR, "Could not collect the checks' records for the error alert", e)
        config = self.config
        if any(self.selection):
            # Not to the destinations of bundles the run left out
            names = {name for name, _ in self.selection.positions(config)}
            config = config.model_copy(
                update={"check_bundles": [bundle for bundle in config.check_bundles if bundle.name in names]},
            )
        try:
            failed = send_run_error_alerts(
                config,
                error,
                checks_ran=checks_ran,
                records=records,
                stopped_on=None if stopped_on is None else str(stopped_on),
                run=run_metadata(self),
            )
        except Exception as e:  # noqa: BLE001 - logged with its traceback
            # An alert never changes the run's result
            self._log_traceback(logging.ERROR, "Could not send the alerts", e)
            failed = self._requires_alerts(config)
        self.alert_failed |= failed

    def _check_selection(self) -> None:
        """Raise `selection`'s KoalityError if it names what the config doesn't have (`Selection.check`).

        Written to `log_path`, so that no earlier run's file stays, but not alerted, as `koality run --bundle` with a
        typo isn't (https://github.com/ottogroup/koality/issues/698).
        """
        try:
            self.selection.check(self.config)
        except KoalityError as e:
            self._write_run_error(e)
            raise

    def _check_open(self) -> None:
        """Raise a KoalityError if the executor is closed (`close()`), for each entry point that uses its connection.

        https://github.com/ottogroup/koality/issues/764
        """
        # Not if a connection of the caller's was assigned since, which close() left open
        if self._closed and self.duckdb_client is self._created_connection:
            msg = "The executor is closed (close(), or the end of its with block): create another one to run again"
            raise KoalityError(msg)

    def _write_run_error(self, error: BaseException) -> None:
        """Write to `log_path`, if any, that the run stopped with `error` before its checks had results."""
        if self.log_path:
            _write_run_error(self.config, self.log_path, error, interrupted=_is_interruption(error))

    @property
    def stopped_on(self) -> dt.date | None:
        """The day of a run of several days that stopped with `run_error`, None if none."""
        return self._stopped_on if self.run_error is not None else None

    @property
    def backend(self) -> Backend:
        """The backend that reads source tables and writes results for the attached database.

        It follows `duckdb_client`, `database_provider` and `config.database_accessor`, so it is rebuilt if any
        of them changes, unless a backend was assigned explicitly.
        """
        backend = self._backend
        if backend is not None and self._backend_assigned:
            return backend
        # Compared with what the backend was built from, not its attributes, which a backend may normalize;
        # the provider is copied, so changing it in place (e.g. its type) also rebuilds the backend
        provider = self.database_provider
        key = (self.duckdb_client, self.config.database_accessor, copy.copy(provider))
        if backend is None or self._backend_key != key:
            backend = backend_for(
                self.duckdb_client,
                self.config.database_accessor,
                provider,
                owns_connection=self._owns_connection,
            )
            # A backend logs some errors itself (https://github.com/ottogroup/koality/issues/465)
            backend.masked_values = self.masked_values
            self._check_time_zone(backend, self.config.database_accessor)
            self._backend = backend
            self._backend_key = key
        return backend

    @backend.setter
    def backend(self, backend: Backend) -> None:
        backend.masked_values = self.masked_values
        self._check_time_zone(backend, self.config.database_accessor)
        self._backend = backend
        self._backend_assigned = True

    def backend_of(self, accessor: str, *, reads_days: bool = True) -> Backend:
        """Return the backend of the attached database `accessor`: `backend` for the config's `database_accessor`.

        For a two-table check's table in another database (https://github.com/ottogroup/koality/issues/370). One that
        `reads_days` of a source (not only writes results) must take the config's `time_zone` (`_check_time_zone`).

        Raises:
            DatabaseError: If no database of that name is attached.

        """
        if accessor.lower() == self.config.database_accessor.lower():
            return self.backend
        backend = self._accessor_backends.get(accessor)
        # Rebuilt for another connection, as `backend` is
        if backend is None or backend.duckdb_client is not self.duckdb_client:
            provider = identify_database_provider(self.duckdb_client, accessor) if accessor else None
            backend = self._accessor_backends[accessor] = backend_for(
                self.duckdb_client,
                accessor,
                provider,
                owns_connection=self._owns_connection,
            )
            backend.masked_values = self.masked_values
        if reads_days:
            self._check_time_zone(backend, accessor)
        return backend

    def _check_time_zone(self, backend: Backend, accessor: str) -> None:
        """Raise a KoalityError if the config has a `time_zone`, whose days `backend`'s SQL doesn't take.

        https://github.com/ottogroup/koality/issues/687
        """
        if self.config.time_zone not in (None, "UTC", "Etc/UTC") and not backend.applies_time_zone:
            msg = (
                f"time_zone isn't supported with {type(backend).__name__} ({accessor}): its source computes a "
                "timestamp's day in its own time zone, not the config's"
            )
            raise KoalityError(msg)

    @property
    def result_backend(self) -> Backend:
        """The backend that writes `result_table` and `keys_table` and reads the history of adaptive thresholds.

        That of the config's `result_accessor` (see `backend_of`), or `backend` without one, so that e.g. a read-only
        BigQuery or Snowflake source keeps its results in a DuckDB file (https://github.com/ottogroup/koality/issues/561).

        Raises:
            DatabaseError: If no database named `result_accessor` is attached.

        """
        accessor = self.config.defaults.result_accessor
        # Writing results computes no day of the source's
        return self.backend if accessor is None else self.backend_of(accessor, reads_days=False)

    def _stage_remote_sides(self) -> None:  # noqa: C901, PLR0912
        """Read what a two-table check reads of a table in another database at that source, and stage it.

        A ReconciliationCheck's aggregate, one row per side, or a RowDiffCheck's rows (`TwoTableCheck.remote_query`, at
        a source comparing text by a collation maybe computed on the rows fetched from it, see `remote_fetch`). A
        missing table stops the run, as when fetching rows; an error of the SQL or the data (`_is_check_error`, e.g. a
        function that source lacks) is the check's own error (https://github.com/ottogroup/koality/issues/370), as is
        a missing table only its query names; another (e.g. a lost connection) stops the run
        (https://github.com/ottogroup/koality/issues/767). An earlier staging's error and staged
        sides are cleared first, so that checks staged again don't keep them
        (https://github.com/ottogroup/koality/issues/507).
        """
        staging = remote_staging(self.checks)
        for check, side, _ in staging:
            check.remote_error = None
            check.remote_staged.pop(side, None)
            check.variant_kinds = {}
        for check, side, name in staging:
            self._attach_staging_catalog()
            check.remote_catalog = self.staging_catalog
            accessor = check.accessors[side]
            table = check.left_table if side == "left" else check.right_table
            try:
                # A database that isn't attached stops the run, as a config error
                backend = self.backend_of(accessor)
            except DatabaseError as e:
                if self._binding is None:
                    raise
                self._binding.append((check, self._problem_text(e)))
                continue
            if self._binding is None:
                check.read_rows = lambda query: self.duckdb_client.execute(query).fetchall()
            try:
                query, of_rows = remote_fetch(check, side, backend)
                if self.verbose:
                    how = " (in DuckDB, on its rows read there)" if of_rows else ""
                    log.debug(
                        "To %s %s at %s%s\nQuery:\n%s",
                        check.remote_action,
                        table,
                        accessor,
                        how,
                        format_sql(query),
                    )
                relation = self._read_source(backend, query)
                if relation is None:
                    continue
                if of_rows:
                    if not self._stage_on_rows(check, side, accessor, name, relation):
                        continue
                else:
                    staged = self._staged_table(name)
                    self.duckdb_client.sql(f"CREATE OR REPLACE TABLE {staged} AS SELECT * FROM relation")  # noqa: S608
                    self._find_text_order(check, side, backend, backend.table_ref(table), staged)
                check.remote_staged[side] = name
            except (duckdb.Error, DatabaseError) as e:
                # An interruption, also one a backend wraps, stops the run, not only this check; so does an error of
                # DuckDB's own step (`_stage_on_rows`)
                if _is_interruption(e) or self._is_stop(e):
                    raise
                # A backend may raise a DatabaseError too, a missing table's then its cause
                # (https://github.com/ottogroup/koality/issues/533)
                # Not a table only the check's query names (https://github.com/ottogroup/koality/issues/667)
                missing_table = _is_missing_table(e) or _is_missing_table(e.__cause__)
                # As another error that isn't the check's own (`_is_check_error`), e.g. a lost connection
                # (https://github.com/ottogroup/koality/issues/767)
                if (missing_table and not self._has_table(backend, table)) or not (
                    missing_table or _is_checks_own(e, backend)
                ):
                    self._stop(f"Failed to {check.remote_action} {table} at {accessor or 'DuckDB'}", e, [check])
                    continue
                self._remote_side_failed(check, table, accessor, e)
            finally:
                check.read_rows = None

    def _find_text_order(
        self,
        check: TwoTableCheck,
        side: Literal["left", "right"],
        backend: Backend | None,
        table_ref: str,
        staged: str = "",
    ) -> None:
        """Keep the error of a ReconciliationCheck's side that reads the MIN or MAX of text as a number, if it does.

        Of its aggregate computed on `table_ref`, a table of `backend`'s, or rows read there (None). DuckDB binds its
        values' types. Those of a source computing it in its own SQL aren't known: of an aggregate that is one MIN or
        MAX, the type of its value (`staged`) tells (https://github.com/ottogroup/koality/issues/837).
        """
        if not isinstance(check, ReconciliationCheck):
            return
        check.text_order_errors.pop(side, None)
        error = None
        (aggregate,) = check.remote_expressions(side, backend or DUCKDB_DIALECT)
        if backend is None or backend.parses_like_duckdb:
            error = check.text_order_error(self.duckdb_client, side, aggregate, table_ref)
        elif extremes := _extremes_read_as_numbers(aggregate, whole=True):
            ((function, value, *_),) = extremes
            type_ = check.column_type(self.duckdb_client, "koality_value", staged)
            table = check.left_table if side == "left" else check.right_table
            if type_ is not None and _is_text_type(type_) and not self._is_number_at_source(backend, table, value):
                error = check.extreme_error(side, function, value, type_)
        if error is not None:
            check.text_order_errors[side] = error

    def _is_number_at_source(self, backend: Backend, table: str, column: str) -> bool:
        """Return whether `table`'s `column` (or a cast) is a number at its source, whose value arrived as text.

        E.g. a BigQuery BIGNUMERIC with the extension's `bq_bignumeric_as_varchar`, whose largest value is right. False
        if its type can't be looked up, as of a struct field or another expression.
        """
        if _CAST_TO_NUMBER.fullmatch(column.strip()):
            return True
        try:
            types = {_name_key(name): type_ for name, type_ in backend.column_types(table).items()}
        except (duckdb.Error, DatabaseError) as e:
            if _is_interruption(e):
                raise
            return False
        return re.match(_NUMBER_TYPE, types.get(_name_key(column), ""), re.IGNORECASE) is not None

    def _stage_on_rows(
        self,
        check: TwoTableCheck,
        side: Literal["left", "right"],
        accessor: str,
        name: str,
        relation: duckdb.DuckDBPyRelation,  # noqa: ARG002 (read by name in the SQL)
    ) -> bool:
        """Stage a side's `remote_query` computed in DuckDB on its rows read at `accessor` (`relation`).

        False if the query failed, the check's error: its table was read, so a table the query names that DuckDB lacks
        isn't the side's table missing (https://github.com/ottogroup/koality/issues/623).
        """
        table = check.left_table if side == "left" else check.right_table
        rows = self._staged_table(f"{name}_rows")
        self.duckdb_client.sql(f"CREATE OR REPLACE TABLE {rows} AS SELECT * FROM relation")  # noqa: S608
        try:
            # Named as the source's table, which an aggregate may qualify a column with
            alias = quote_identifier(split_table_name(table)[-1])
            select_query = check.remote_query(side, self._dialect_of(f"{rows} AS {alias}"), f"{rows} AS {alias}")
            self._find_text_order(check, side, None, f"{rows} AS {alias}")
            if self.verbose:
                log.debug("Then in DuckDB, on those rows:\n%s", format_sql(select_query))
            self.duckdb_client.sql(f"CREATE OR REPLACE TABLE {self._staged_table(name)} AS {select_query}")
        except duckdb.Error as e:
            if _is_interruption(e):
                raise
            # Another error than the check's (`_is_check_error`, of DuckDB's whatever the source), e.g. of memory,
            # stops the run
            if not (_is_missing_table(e) or _is_check_error(e)):
                self._stop(f"Failed to {check.remote_action} {table} at {accessor or 'DuckDB'}", e, [check])
                return False
            # The check's error, also a table only its query names
            self._remote_side_failed(check, table, accessor, e)
            return False
        finally:
            self.duckdb_client.sql(f"DROP TABLE IF EXISTS {rows}")
        return True

    def _dialect_of(self, table_ref: str) -> SqlDialect:
        """Return DuckDB's SQL on `table_ref`, by the types of its columns (`koality.comparison`)."""
        return TypedDialect(functools.partial(bound_type, self.duckdb_client, table_ref=table_ref))

    @staticmethod
    def _has_table(backend: Backend, table: str) -> bool:
        """Return whether `backend` finds `table` (`Backend.columns`)."""
        try:
            backend.columns(table)
        except (duckdb.Error, DatabaseError) as e:
            if _is_interruption(e):
                raise
            return False
        return True

    def _read_source(self, backend: Backend, sql: str) -> duckdb.DuckDBPyRelation | None:
        """Return `backend.query(sql)`; while binding, its result without rows (`Backend.bind`), None if unknown.

        Then the source binds `sql` without reading data; None if it can't tell the result's columns without running
        it, or can't bind `sql` at all, which `find_missing_columns` then looks up by name.
        """
        if self._binding is None:
            return backend.query(sql)
        try:
            relation = backend.bind(sql)
        except NotImplementedError:
            self._unbindable.add(backend.database_accessor.lower())
            relation = None
        if relation is None:
            self._untyped.add(backend.database_accessor.lower())
        return relation

    def _stop(self, msg: str, error: BaseException, checks: Iterable[DataQualityCheck]) -> None:
        """Stop the run with `msg` about `error`; while binding, record it as each of `checks`' problem instead."""
        if self._binding is not None:
            self._binding.extend((check, f"{msg}: {self._problem_text(error)}") for check in checks)
            return
        self._log_fatal(msg, error)
        raise self._stopping(DatabaseError(msg)) from error

    def _stopping(self, error: DatabaseError) -> DatabaseError:
        """Return `error`, which `_stop` raises: the one it raised last (`_is_stop`), not kept in its frame's locals."""
        self._stopped = weakref.ref(error)
        return error

    def _is_stop(self, error: BaseException) -> bool:
        """Return whether `error` is the one `_stop` raised last."""
        return self._stopped is not None and error is self._stopped()

    def _problem_text(self, error: object) -> str:
        """Return `error` (with a DatabaseError's cause) on one line, masked, without DuckDB's quote of the query.

        With its cause's text unless it repeats it, as a message ending in `: <cause>`. Masked before its lines are
        joined, which would hide a value of several lines (https://github.com/ottogroup/koality/issues/790).
        """
        text = without_query_context(error)
        if isinstance(error, DatabaseError) and error.__cause__:
            cause = without_query_context(error.__cause__)
            text += "" if text == cause or text.endswith(f": {cause}") else f": {cause}"
        masked = mask_values(text, self.masked_values)
        return escape_control(" ".join(line.strip() for line in masked.splitlines() if line.strip()))

    def _remote_side_failed(self, check: TwoTableCheck, table: str, accessor: str, error: Exception) -> None:
        """Log that a two-table check's side couldn't be computed at `accessor`, the check's own error."""
        log.warning(
            "Could not %s %s at %s: %s",
            check.remote_action,
            table,
            accessor or "DuckDB",
            self._error_text(error),
        )
        check.remote_error = detached(error)
        if self._binding is not None:
            # As its check's own error says (`TwoTableCheck._check`)
            self._binding.append((check, f"errored: {check.remote_failure}: {self._problem_text(error)}"))

    @staticmethod
    def aggregate_values(value_list: list[str]) -> str:
        """Join a list of values into a comma-separated, sorted, deduplicated string."""
        return ", ".join(sorted(set(value_list)))

    @staticmethod
    def _get_dataset_cache_key(check_instance: DataQualityCheck) -> tuple:
        """Generate a unique cache key for data existence checks.

        The cache key is based on attributes that uniquely identify a dataset:
        - table name
        - database_accessor
        - date from date_filter (if present)
        - filters that affect data existence

        Args:
            check_instance: The check instance to generate a cache key for

        Returns:
            A hashable tuple representing the unique dataset identifier

        """
        # Get the table name
        table = check_instance.table

        # Get database accessor
        database_accessor = check_instance.database_accessor or ""

        # Get date from date_filter
        date_value = None
        if check_instance.date_filter:
            date_value = check_instance.date_filter.get("value")

        # Convert filters dict to a frozenset for hashability
        # We only need filters that affect data existence (all of them)
        filters_items = []
        if check_instance.filters:
            for filter_name, filter_config in sorted(check_instance.filters.items()):
                # Create a hashable representation of each filter
                filter_tuple = (
                    filter_name,
                    filter_config.get("column"),
                    str(filter_config.get("value")),
                    filter_config.get("operator"),
                    filter_config.get("type"),
                    filter_config.get("format"),
                )
                filters_items.append(filter_tuple)

        # A two-table check's table-specific filters are used in the data existence query, so they're part of the key
        if isinstance(check_instance, TwoTableCheck):
            # Add left table filters
            for filter_name, filter_config in sorted(check_instance.filters_left.items()):
                filter_tuple = (
                    f"left_{filter_name}",
                    filter_config.get("column"),
                    str(filter_config.get("value")),
                    filter_config.get("operator"),
                    filter_config.get("type"),
                    filter_config.get("format"),
                )
                filters_items.append(filter_tuple)

            # Add right table filters
            for filter_name, filter_config in sorted(check_instance.filters_right.items()):
                filter_tuple = (
                    f"right_{filter_name}",
                    filter_config.get("column"),
                    str(filter_config.get("value")),
                    filter_config.get("operator"),
                    filter_config.get("type"),
                    filter_config.get("format"),
                )
                filters_items.append(filter_tuple)

        filters_key = frozenset(filters_items)

        # Checks such as IqrOutlierCheck run their own data-exists query, so it must be part of the key
        # A two-table check's tables may be read from other databases, which may have failed to be read
        remote = (
            (tuple(sorted(check_instance.accessors.items())), check_instance.remote_error is not None)
            if isinstance(check_instance, TwoTableCheck)
            else ()
        )
        return (
            table,
            database_accessor,
            date_value,
            filters_key,
            check_instance.assemble_data_exists_query(),
            remote,
        )

    def get_data_requirements(self) -> defaultdict[str, defaultdict[str, set]]:
        """Aggregate the data requirements of all checks (see `data_requirements`)."""
        return data_requirements(self.checks)

    def fetch_data_into_memory(self, data_requirements: defaultdict[str, defaultdict[str, set]]) -> None:
        """Fetch all required data into DuckDB memory before executing checks.

        This method aggregates all data requirements (tables, columns, filters) from the checks,
        constructs efficient bulk-SELECT queries, and executes them to populate in-memory DuckDB tables.
        This avoids executing a separate query for each check.

        Data is written to this executor's own in-memory staging catalog, never to
        the session's default catalog, so source tables are not modified.
        """
        self._check_open()
        self._attach_staging_catalog()
        backend = self.backend
        names_by_table: dict[str, dict[str, str]] = {}
        # Each check's error of its rows' fetch, by its id
        failed: dict[int, str] = {}
        # Of a check whose rows are staged apart from others', its fetched names and part, by its id and the table
        apart: dict[tuple[int, str], tuple[dict[str, str], int]] = {}
        for table, requirements in data_requirements.items():
            names_by_table[table] = self._fetch_or_fail(table, requirements, backend, failed, apart)
        for check in self.checks:
            check.fetch_error = failed.get(id(check))

        self._fetch_source_queries(backend)
        self._stage_column_types(backend)

        for check in self.checks:
            check.staging_catalog = self.staging_catalog
            # The names its struct fields were fetched under (https://github.com/ottogroup/koality/issues/225)
            check.fetched_names = {table: names_by_table.get(table, {}) for table in check.source_tables()}
            check.staged_parts = self._staged_parts_of(check)
            check.keys_error = self._keys_error_of(check, apart=(id(check), check.table) in apart)
            for table in check.source_tables():
                if (staged := apart.get((id(check), table))) is not None:
                    check.fetched_names[table] = staged[0]
                    check.staged_parts = {**check.staged_parts, table: staged[1]}

    def _fetch_or_fail(  # noqa: C901, PLR0912
        self,
        table: str,
        requirements: Mapping[str, set],
        backend: Backend,
        failed: dict[int, str],
        apart: dict[tuple[int, str], tuple[dict[str, str], int]],
    ) -> dict[str, str]:
        """Fetch `table`'s rows (`_fetch_rows`); its checks' errors go into `failed` (by their id) if it fails for one.

        Return the names its struct fields were fetched under (none if it failed). An error of the data is the error of
        the checks whose rows fail to fetch without the others' (`_own_data_errors`), or of all reading the table if
        that can't be told; one of the SQL, of the checks whose own fetch fails (`_own_sql_errors`); another stops the
        run (raised). If no check's rows fail without the others', as one's column can't be read on another's, they
        stay staged as they were fetched apart, which goes into `apart`
        (https://github.com/ottogroup/koality/issues/819).
        """
        readers: list[DataQualityCheck] | None = None
        # Whether the errors of the SQL were already attributed to some checks
        attributed = False
        # The fetches left to tell apart errors of the data
        left = _MOST_FETCHES_APART
        while True:
            try:
                return self._fetch_rows(table, requirements, backend)
            except (duckdb.Error, DatabaseError) as e:
                # A backend may raise a DatabaseError too (https://github.com/ottogroup/koality/issues/595); one of an
                # interruption stops the run as it is, which wrapped once more wouldn't read as one
                if isinstance(e, DatabaseError) and _is_interruption(e):
                    raise
                if self._binding is not None:
                    # An interruption DuckDB raises as it is stops the validation, as a wrapped one does the run
                    if _is_interruption(e):
                        raise
                    return self._fetch_failed(table, e, backend)
                msg = f"Failed to load data for table {table}"
                if readers is None:
                    readers = [check for check in self.checks if table in _fetched_tables(check)]
                # An error of the data (e.g. a date filter's text that isn't a date) is the error of the checks
                # reading the table, as without a database_accessor (`_is_check_error`,
                # https://github.com/ottogroup/koality/issues/683, https://github.com/ottogroup/koality/issues/749);
                # of those it's caused by, if that can be told (https://github.com/ottogroup/koality/issues/804)
                if check_error := _data_error(e):
                    error_text = self._rows_error_text(check_error)
                    # Not kept past the handler: this frame, which its traceback has, would keep it, and the executor
                    # with it (https://github.com/ottogroup/koality/issues/943)
                    del check_error
                    log.warning("%s: %s", msg, error_text)
                    errors, halves, fetches = self._own_data_errors(table, readers, backend, e, left)
                    left -= fetches
                    if halves and not errors:
                        log.warning("The rows of %s its checks read can't be fetched together: fetched apart", table)
                        apart.update({(id(check), table): halves[id(check)] for check in readers})
                        for check in filter(_reads_others_rows, readers):
                            failed.setdefault(id(check), f"the rows of {table} couldn't be fetched: {error_text}")
                        return {}
                    errors = errors or dict.fromkeys(map(id, readers), error_text)
                else:
                    # One of the SQL may be one check's (e.g. its misspelled filter column): then the others' rows are
                    # fetched without its (https://github.com/ottogroup/koality/issues/766)
                    # By DuckDB's types of errors, also at a source whose errors don't tell (`_is_checks_own`): taking
                    # e.g. an outage there for the checks' would bind each of them, and blame those it hits
                    own = (
                        None
                        if attributed or not _is_checks_own(e)
                        else self._own_sql_errors(table, readers, backend, e)
                    )
                    if own is None:
                        self._log_fatal(msg, e)
                        raise DatabaseError(msg) from e
                    errors, attributed = own, True
                for check_id, error_text in errors.items():
                    # A check reading two tables keeps the first table's error
                    failed.setdefault(check_id, f"the rows of {table} couldn't be fetched: {error_text}")
                readers = [check for check in readers if id(check) not in errors]
                if not readers:
                    return {}
                requirements = data_requirements(readers)[table]

    def _own_data_errors(
        self,
        table: str,
        readers: list[DataQualityCheck],
        backend: Backend,
        error: BaseException,
        most: int,
    ) -> tuple[dict[int, str], dict[int, tuple[dict[str, str], int]], int]:
        """Return the error of each of `readers` (by its id) whose rows of `table` fail for one of the data.

        After the fetch for all of them failed with `error`, e.g. of one check's date filter whose `format` the column
        doesn't have, which only reading the rows finds: their rows are fetched apart, at most `most` times
        (`_failing_apart`), as without a database_accessor (https://github.com/ottogroup/koality/issues/804). None have
        one if that can't be told; it isn't at a source whose SQL isn't DuckDB's (`Backend.parses_like_duckdb`, e.g.
        BigQuery), which may bill each fetch.

        Also return, of each of the others, the names its struct fields were fetched under and the part its rows are
        staged in, until the table is fetched again: without the diagnostics' key columns, which may be what fails. And
        the number of fetches.
        """
        if not backend.parses_like_duckdb:
            return {}, {}, 0
        units: dict[tuple[frozenset, frozenset], list[DataQualityCheck]] = {}
        for check in readers:
            requirements = data_requirements([check])[table]
            key = (frozenset(requirements["filters"]), frozenset(requirements["columns"]))
            units.setdefault(key, []).append(check)
        if len(units) == 1:
            return {}, {}, 0
        halves: dict[int, tuple[dict[str, str], int]] = {}
        after = fetches = 0

        def fetch(checks: list[DataQualityCheck]) -> None:
            nonlocal after, fetches
            fetches += 1
            # Without the key columns, which didn't fail it (see `_fetch_rows`)
            requirements = {**data_requirements(checks)[table], "key_columns": set()}
            names = self._fetch_table(table, requirements, backend, after)
            halves.update({id(check): (names, self._staged_parts_of(check)[table]) for check in checks})
            after = self._staged_parts[table]

        errors = {}
        msg = f"Failed to load data for table {table}"
        for failed, own_error in self._failing_apart(list(units.values()), error, fetch, msg, most):
            error_text = self._rows_error_text(_data_error(own_error) or own_error)
            log.warning("%s for %s: %s", msg, ", ".join(dict.fromkeys(check.name for check in failed)), error_text)
            errors.update(dict.fromkeys(map(id, failed), error_text))
        return errors, halves, fetches

    def _failing_apart(
        self,
        units: list[list[DataQualityCheck]],
        error: BaseException,
        fetch: Callable[[list[DataQualityCheck]], None],
        msg: str,
        most: float = math.inf,
    ) -> list[tuple[list[DataQualityCheck], BaseException]]:
        """Return the checks whose rows `fetch` fails for, with the error of their SQL or data, of those of `units`.

        Each unit's checks read the same rows, and `fetch` failed for all of them together with `error`. Those it fails
        for are halved until they're one unit, so that few failing ones of many take few fetches (about twice the
        logarithm of their number each), or until `most` fetches: the checks fetched together then all have the error.
        None if each half is fetched, as one check's column can't be read on another's rows; an error that isn't the
        checks' own (e.g. a lost connection) stops the run with `msg`.
        """
        found = []
        failing = [(units, error)]
        fetches = 0
        while failing:
            group, group_error = failing.pop(0)
            if len(group) == 1 or fetches >= most:
                found.append(([check for unit in group for check in unit], group_error))
                continue
            middle = len(group) // 2
            for half in (group[:middle], group[middle:]):
                fetches += 1
                checks = [check for unit in half for check in unit]
                try:
                    fetch(checks)
                except (duckdb.Error, DatabaseError, ValueError) as e:
                    if _is_interruption(e):
                        raise
                    if not (isinstance(e, ValueError) or _is_checks_own(e)):
                        self._stop(msg, e, checks)
                        continue
                    failing.append((half, detached(e)))
        return found

    def _own_sql_errors(
        self,
        table: str,
        readers: list[DataQualityCheck],
        backend: Backend,
        error: BaseException,
    ) -> dict[int, str] | None:
        """Return the error of each of `readers` (by its id) whose own fetch of `table` fails for one of its SQL.

        After `table`'s fetch for all its checks failed with an error of the SQL (`error`, see `_is_check_error`), e.g.
        of one check's misspelled filter column: the fetches of its checks are bound (`Backend.bind`), and an error of a
        check's SQL is its own error, as without a database_accessor; the other checks' rows are then fetched without it
        (https://github.com/ottogroup/koality/issues/766). Checks of the same fetch are bound as one, and those whose
        fetches fail together are halved until each is one fetch (`_failing_apart`), so that one failing check among
        many takes few binds, each a query at the source, e.g. an EXPLAIN or a dry run
        (https://github.com/ottogroup/koality/issues/895); if the first fetch fails as all together did, each is bound,
        a bind each, each query once. None (the run stops) if the source can't bind a query without
        running it, no check's fetch fails on its own, or all fail at a source whose SQL isn't DuckDB's
        (`Backend.parses_like_duckdb`), which may raise e.g. a denied permission as an error of the SQL; one failing
        otherwise (e.g. a lost connection) stops the run with its error (raised).
        """
        # The fetch's error, which the run's stop by a check's binding wouldn't say
        log.warning("Failed to load data for table %s: %s", table, self._problem_text(error))
        # Looked up once, if any check fetches all columns with a struct field (see `_columns_fetched_with`)
        table_columns = self._columns_fetched_with(table, data_requirements(readers)[table], backend)
        # Checks of the same requirements, without the key columns, which didn't fail it (see `_fetch_rows`): the same
        # fetch
        units: dict[tuple[frozenset, ...], list[DataQualityCheck]] = {}
        for check in readers:
            requirements = data_requirements([check])[table]
            key = tuple(frozenset(requirements[part]) for part in ("columns", "filters", "column_groups", "one_part"))
            units.setdefault(key, []).append(check)

        # Each query's error, None if it binds; emptied after, as the error a run stops with keeps the binder's frame
        bound: dict[str, BaseException | None] = {}
        bind = self._fetch_binder(table, backend, table_columns, bound)
        msg = f"Failed to load data for table {table}"
        groups = list(units.values())
        try:
            # Checks of one fetch: bound once
            failing = self._bind_one(groups[0], bind, msg)
            if len(groups) > 1 and failing and str(failing[0][1]) == str(error):
                # The first fails as all together did, e.g. by a filter of all: each likely does, which halving would
                # take about twice as many binds for as binding each
                failing = [found for group in groups for found in self._bind_one(group, bind, msg)]
            elif len(groups) > 1:
                failing = self._failing_apart(groups, error, bind, msg)
        except NotImplementedError:
            return None
        finally:
            bound.clear()
        errors: dict[int, str] = {}
        for failed, own_error in failing:
            error_text = self._problem_text(own_error)
            log.warning("%s for %s: %s", msg, ", ".join(dict.fromkeys(check.name for check in failed)), error_text)
            errors.update(dict.fromkeys(map(id, failed), error_text))
        if not errors or (len(errors) == len(readers) and not backend.parses_like_duckdb):
            return None
        return errors

    def _bind_one(
        self,
        checks: list[DataQualityCheck],
        bind: Callable[[list[DataQualityCheck]], None],
        msg: str,
    ) -> list[tuple[list[DataQualityCheck], BaseException]]:
        """Return `checks` with the error of their fetch's SQL, bound with `bind`, if it fails; else none.

        An error that isn't the checks' own (e.g. a lost connection) stops the run with `msg`, as in `_failing_apart`.
        """
        try:
            bind(checks)
        except (duckdb.Error, DatabaseError) as e:
            if _is_interruption(e):
                raise
            if not _is_checks_own(e):
                self._stop(msg, e, checks)
            return [(checks, detached(e))]
        return []

    @staticmethod
    def _fetch_binder(
        table: str,
        backend: Backend,
        table_columns: list[str],
        bound: dict[str, BaseException | None],
    ) -> Callable[[list[DataQualityCheck]], None]:
        """Return a function binding the queries fetching `table`'s rows of checks (see `fetch_query`, `Backend.bind`).

        It binds each query once, raising its error (kept in `bound`) again: checks of other fetches may fetch the same
        rows together (e.g. with one of all rows) (https://github.com/ottogroup/koality/issues/895).

        Raises:
            NotImplementedError: If `backend` can't bind a query without running it (the function, when called).

        """

        def bind(checks: list[DataQualityCheck]) -> None:
            # Without the key columns, which didn't fail it (see `_fetch_rows`)
            requirements = {**data_requirements(checks)[table], "key_columns": set()}
            for index in range(len(fetch_parts(requirements))):
                query = fetch_query(table, requirements, backend, table_columns, index)
                if query not in bound:
                    try:
                        backend.bind(query)
                    except (duckdb.Error, DatabaseError) as e:
                        bound[query] = e
                    else:
                        bound[query] = None
                # Not kept in a local: this frame, which its traceback has, would keep it
                if bound[query] is not None:
                    raise cast("BaseException", bound[query])

        return bind

    def _fetch_rows(self, table: str, all_requirements: Mapping[str, set], backend: Backend) -> dict[str, str]:
        """Fetch `table`'s required rows (see `_fetch_table`), without the diagnostics' key columns if they fail it."""
        requirements = self._with_existing_key_columns(table, all_requirements, backend)
        missing = set(all_requirements.get("key_columns", ())) - set(requirements.get("key_columns", ()))
        self._unfetched_keys[table] = dict.fromkeys(missing, f"{table} doesn't have it")
        try:
            return self._fetch_table(table, requirements, backend)
        except (duckdb.Error, DatabaseError) as e:
            # An interruption, also one a backend wraps, isn't a failure to fall back from: the run stops
            # (https://github.com/ottogroup/koality/issues/393)
            if _is_interruption(e) or not requirements.get("key_columns"):
                raise
            # Without them, a missing table (also as a backend's DatabaseError's cause) fails the same way
            # (https://github.com/ottogroup/koality/issues/595)
            if _is_missing_table(e) or _is_missing_table(e.__cause__):
                raise
            # e.g. a struct field `info.nope` of a column `info` the table has: the key columns' failure is their
            # checks' `keys_error`, not the run's (https://github.com/ottogroup/koality/issues/236)
            log.warning(
                "Failed to fetch %s with the diagnostics' key columns, fetching it without: %s",
                table,
                self._error_text(e),
            )
            without = {**requirements, "key_columns": set()}
            self._unfetched_keys[table].update(
                dict.fromkeys(_not_fetched(requirements["key_columns"], without), self._error_text(e)),
            )
            return self._fetch_table(table, without, backend)

    def _keys_error_of(self, check: DataQualityCheck, *, apart: bool = False) -> str | None:
        """Return why one of `check`'s diagnostics' key columns wasn't fetched with its rows; None if they were.

        Its keys aren't queried then: another column fetched may have its name, e.g. the field `info.shop` fetched as
        `info_shop` that of a key `info_shop` (https://github.com/ottogroup/koality/issues/829). An expression (e.g.
        `id || '-' || line`), which isn't fetched, is queried unless it may read such a field. `apart`: as its rows were
        fetched without them (see `_own_data_errors`).
        """
        keys = sorted(_key_columns(check))
        if apart and keys:
            return "the key columns weren't fetched, as the rows of the table's checks can't be fetched together"
        unfetched = self._unfetched_keys.get(check.table, {})
        fields = {_name_key(name) for name in check.fetched_names.get(check.table, {}).values()}
        return next(
            (
                f"the key column {key} wasn't fetched: {unfetched[key]}"
                for key in keys
                if key in unfetched
                and (_is_column_reference(key) or not fields.isdisjoint(_name_key(name) for name in _names_in(key)))
            ),
            None,
        )

    def _diagnose_aggregated(self, results: list[dict]) -> list[dict]:  # noqa: C901
        """Add diagnostics, from their fetched rows, to the checks computed at the source that failed or warned.

        Only their rows are fetched, after all checks ran, so a run whose checks pass fetches none. The value and
        result stay the source's; the rows only give the diagnostics and failing rows' keys, which the message lists
        as without the setting. If the rows can't be fetched, the results stay without diagnostics
        (https://github.com/ottogroup/koality/issues/238).
        """
        positions = [
            position
            for position, check in enumerate(self.checks)
            # A value that crossed its thresholds, not missing data (a WARN with missing_data: warn)
            if check.aggregate_table is not None
            and results[position].get("METRIC_NAME") not in ("data_exists", "table_exists")
            and results[position].get("RESULT") in ("FAIL", "WARN")
            and check.diagnostics_sample_size is not None
            # Rows that explain it (e.g. none for a CountCheck), so rows aren't fetched for nothing
            and (check.diagnostics_query() is not None or check.keys_query() is not None)
        ]
        if not positions:
            return results
        checks = [self.checks[position] for position in positions]
        aggregated = [(check.aggregate_table, check.aggregate_column) for check in checks]
        for check in checks:
            check.aggregate_table, check.aggregate_column = None, ""
        try:
            names = {
                table: self._fetch_rows(table, requirements, self.backend)
                for table, requirements in data_requirements(checks).items()
            }
        except (duckdb.Error, DatabaseError) as e:
            for check, (table, column) in zip(checks, aggregated, strict=True):
                check.aggregate_table, check.aggregate_column = table, column
            # An interruption, also one a backend wraps, isn't a failure to fall back from: the run stops
            # (https://github.com/ottogroup/koality/issues/393)
            if _is_interruption(e):
                raise
            log.warning(
                "Could not fetch rows for the diagnostics of checks computed at the source: %s",
                self._error_text(e),
            )
            return results
        results = list(results)
        for position, check, (table, column) in zip(positions, checks, aggregated, strict=True):
            check.fetched_names = {source: names.get(source, {}) for source in check.source_tables()}
            check.staged_parts = self._staged_parts_of(check)
            check.keys_error = self._keys_error_of(check)
            try:
                with kept_types(self.duckdb_client):
                    check.read_column_types(self.duckdb_client)
                # On the side of the threshold the source's value crossed (`crossed`, set by its check)
                check.diagnostics = check.diagnose(self.duckdb_client)
            except duckdb.Error as e:
                if _is_interruption(e):
                    raise
                log.warning("Could not read the diagnostics of %s: %s", check.name, self._error_text(e))
            check.aggregate_table, check.aggregate_column = table, column
            if check.diagnostics is None:
                continue
            results[position] = {**results[position], "DIAGNOSTICS": check.diagnostics}
            if check.message:
                # The diagnostics go before extra_info, as in a message of a check on fetched rows
                extra = check.extra_info_string
                base = check.message.removesuffix(extra) if extra else check.message
                check.message = f"{base}{check._diagnostics_string()}{extra}"  # noqa: SLF001
        return results

    def _stage_aggregates(self, backend: Backend) -> None:
        """Compute the aggregate checks' values at the source and stage them, a row per table and filters.

        A query that fails other than for a missing table (e.g. a function the source lacks) is split up to find the
        aggregates that fail on their own (`_stage_aggregate_parts`): only their checks' rows are fetched instead, as
        without `aggregate_at_source` (https://github.com/ottogroup/koality/issues/238,
        https://github.com/ottogroup/koality/issues/559).
        """
        self._attach_staging_catalog()
        for staged, (make_query, members) in aggregate_staging(self.checks, backend).items():
            try:
                self._stage_aggregate_query(backend, staged, make_query())
            except (duckdb.Error, DatabaseError) as e:
                # An interruption, also one a backend wraps, isn't a failure to fall back from: the run stops
                # (https://github.com/ottogroup/koality/issues/393)
                if _is_interruption(e):
                    raise
                # A backend may raise a DatabaseError too (see `Backend`); a missing table is then its fetch's error
                if _is_missing_table(e) or _is_missing_table(e.__cause__):
                    self._stop(f"Failed to compute aggregates at the source for {members[0].table}", e, members)
                    continue
                self._stage_aggregate_parts(backend, staged, make_query, members, e)
            if not backend.parses_like_duckdb:
                self._tell_numbers_as_text(backend, members)
            # While binding, the staged aggregates have no rows (or none were staged)
            if self._binding is None:
                self._stage_grouped_values(backend, make_query, staged, members)

    def _tell_numbers_as_text(self, backend: Backend, members: list[DataQualityCheck]) -> None:
        """Set which of `members`, checks that order values, have a number the source computed but gave as text.

        Only looked up where a value is text, so that a check of numbers needs no further query
        (https://github.com/ottogroup/koality/issues/837).
        """
        # Of their one table, looked up once
        numbers: dict[str, bool] = {}
        for check in members:
            check.number_as_text = False
            if not (isinstance(check, ColumnTransformationCheck) and check.orders_values and check.aggregate_table):
                continue
            staged = self._staged_table(check.aggregate_table)
            type_ = check.column_type(self.duckdb_client, check.aggregate_column, staged)
            if type_ is not None and _is_text_type(type_):
                column = check.check_column
                if column not in numbers:
                    numbers[column] = self._is_number_at_source(backend, check.table, column)
                check.number_as_text = numbers[column]

    def _stage_grouped_values(
        self,
        backend: Backend,
        make_query: Callable[..., str],
        staged: str,
        members: list[DataQualityCheck],
    ) -> None:
        """Complete the staged aggregates (`staged`) of `members` that have a row per identifier value.

        A value without rows has no row in a `GROUP BY`: it gets one of no rows (`koality_rows` 0), so that its checks
        have missing data, as with a query of their own, without another query at the source; those that compare their
        value of no rows with their thresholds (`missing_data: pass` and `value_without_rows`, e.g. a count's 0) fetch
        their (no) rows instead, as without `aggregate_at_source`. If a row matched several values (`koality_matches`),
        e.g. `1` and `"01"` of a number column, which the `CASE` gave the first, each value's aggregates are computed in
        a query of its own (https://github.com/ottogroup/koality/issues/538).
        """
        grouped = [
            check for check in members if check.aggregate_table is not None and check.aggregate_segment is not None
        ]
        # Its table, or the parts it was split into (see `_stage_aggregate_parts`)
        found: dict[str, set[int]] = {}
        overlap = False
        for table in dict.fromkeys(cast("str", check.aggregate_table) for check in grouped):
            relation = self._staged_table(table)
            query = f"SELECT BOOL_OR(koality_matches > koality_rows), LIST(koality_segment) FROM {relation}"  # noqa: S608
            ((overlapping, segments),) = self.duckdb_client.execute(query).fetchall()
            overlap, found[table] = overlap or bool(overlapping), set(segments or [])
        if overlap:
            self._stage_values_apart(backend, make_query, staged, grouped, "its rows match several identifier values")
            return
        missing: set[tuple[str, int]] = set()
        for check in grouped:
            table, segment = cast("str", check.aggregate_table), cast("int", check.aggregate_segment)
            if segment not in found[table] and (table, segment) not in missing:
                self.duckdb_client.execute(
                    f"INSERT INTO {self._staged_table(table)} (koality_segment, koality_rows) VALUES (?, 0)",  # noqa: S608
                    [segment],
                )
                missing.add((table, segment))
        for check in grouped:
            if (check.aggregate_table, check.aggregate_segment) in missing and (
                check.missing_data == "pass" and check.value_without_rows
            ):
                check.aggregate_table, check.aggregate_column, check.aggregate_segment = None, "", None

    def _stage_values_apart(
        self,
        backend: Backend,
        make_query: Callable[..., str],
        staged: str,
        grouped: list[DataQualityCheck],
        reason: str,
    ) -> None:
        """Stage the aggregates of `grouped` (checks of the staged `staged`) in a query per identifier value.

        A value's query that fails is split up as one of a table and filters (`_stage_aggregate_parts`). After about
        twice the halvings of the values' number of failing values (e.g. each times out), the others fetch rows. Logged
        as a warning with the `reason`, as it may send many queries instead of one
        (https://github.com/ottogroup/koality/issues/896).
        """
        segments = sorted({cast("int", check.aggregate_segment) for check in grouped})
        log.warning(
            "Computing the aggregates at the source for %s in a query per identifier value, %d queries instead of one, "
            "as %s",
            grouped[0].table,
            len(segments),
            reason,
        )
        failures_left = 2 * len(segments).bit_length()
        skipped: list[DataQualityCheck] = []
        for segment in segments:
            name = f"{staged}_value_{segment}"
            of_value = [check for check in grouped if check.aggregate_segment == segment]
            aggregates = {check.aggregate_column: source_aggregate(check, backend) or "" for check in of_value}
            query = functools.partial(make_query, segment=segment)
            for check in of_value:
                check.aggregate_table, check.aggregate_segment = name, None
            if failures_left <= 0:
                skipped += of_value
                continue
            try:
                self._stage_aggregate_query(backend, name, query(aggregates=aggregates))
            except (duckdb.Error, DatabaseError) as e:
                if _is_interruption(e):
                    raise
                failures_left -= 1
                self._stage_aggregate_parts(backend, name, query, of_value, e)
        if skipped:
            log.warning(
                "Could not compute aggregates at the source for %s for %d identifier values, fetching rows for the "
                "other values' checks without trying them",
                grouped[0].table,
                2 * len(segments).bit_length(),
            )
            for check in skipped:
                check.aggregate_table, check.aggregate_column = None, ""

    def _stage_aggregate_query(self, backend: Backend, staged: str, query: str) -> None:
        """Run `query` (of aggregates, see `aggregate_staging`) at the source and stage its row as `staged`."""
        if self.verbose:
            log.debug("Computing aggregates at the source for %s\nQuery:\n%s", staged, format_sql(query))
        relation = self._read_source(backend, query)
        if relation is None:
            return
        staged_table = self._staged_table(staged)
        self.duckdb_client.sql(f"CREATE OR REPLACE TABLE {staged_table} AS SELECT * FROM relation")  # noqa: S608

    def _stage_aggregate_parts(
        self,
        backend: Backend,
        staged: str,
        make_query: Callable[..., str],
        members: list[DataQualityCheck],
        error: duckdb.Error | DatabaseError,
    ) -> None:
        """Stage the aggregates of `members`, whose query `staged` failed with `error`, in parts that run at the source.

        One misconfigured check (e.g. a SumCheck of a text column) doesn't make the others of its table and filters
        fetch rows (https://github.com/ottogroup/koality/issues/559): if the rows can be counted at all (a query of
        `COUNT(*)` alone; if not, e.g. the source is gone, all fetch rows), the failed query's aggregates are halved
        until each part runs or is one aggregate that fails on its own, a few queries per failing aggregate. At most
        about twice the halvings' number of parts may fail, so that an error of every part (e.g. a timeout) doesn't
        send a query per aggregate: then the rest fetch rows. A failing aggregate's checks fetch their rows.
        """
        log.info(
            "Could not compute the aggregates at the source for %s in one query, running them in parts: %s",
            members[0].table,
            self._error_text(error),
        )
        aggregates: dict[str, str] = {}
        for check in members:
            aggregates.setdefault(check.aggregate_column, source_aggregate(check, backend) or "")
        failed: dict[str, BaseException] = {}
        pending: list[tuple[list[str], BaseException]] = []
        if counting_error := self._stage_aggregate_part(backend, f"{staged}_rows", make_query, {}):
            grouped = [check for check in members if check.aggregate_segment is not None]
            without_values = functools.partial(make_query, without_values=True)
            if grouped and not self._stage_aggregate_part(backend, f"{staged}_all", without_values, {}):
                # Rows of several identifier values that can't be counted, though those of all can (e.g. a value the
                # column can't be compared with): a query per value, so that only a failing value's checks fetch rows
                reason = f"their rows can't be counted in one: {self._error_text(counting_error)}"
                self._stage_values_apart(backend, make_query, staged, grouped, reason)
                return
            failed = dict.fromkeys(aggregates, counting_error)
        else:
            pending.append((list(aggregates), error))
        index = 0
        failures_left = 2 * len(aggregates).bit_length()
        while pending:
            columns, part_error = pending.pop()
            if len(columns) == 1 or failures_left <= 0:
                failed.update(dict.fromkeys(columns, part_error))
                continue
            middle = len(columns) // 2
            for part in (columns[:middle], columns[middle:]):
                name = f"{staged}_{index}"
                index += 1
                selected = {column: aggregates[column] for column in part}
                if part_error := self._stage_aggregate_part(backend, name, make_query, selected):
                    pending.append((part, part_error))
                    failures_left -= 1
                    continue
                for check in members:
                    if check.aggregate_column in part:
                        check.aggregate_table = name
        self._fetch_rows_instead(members, failed)

    def _fetch_rows_instead(self, members: list[DataQualityCheck], failed: Mapping[str, BaseException]) -> None:
        """Let the checks of `members` whose aggregate column failed (`failed`: column: error) fetch their rows."""
        by_error: dict[str, list[DataQualityCheck]] = {}
        for check in members:
            if check.aggregate_column in failed:
                by_error.setdefault(self._error_text(failed[check.aggregate_column]), []).append(check)
        for error_text, failing in by_error.items():
            log.warning(
                "Could not compute aggregates at the source for %s, fetching rows for %s: %s",
                members[0].table,
                ", ".join(dict.fromkeys(check.name for check in failing)),
                error_text,
            )
            for check in failing:
                check.aggregate_table, check.aggregate_column = None, ""

    def _stage_aggregate_part(
        self,
        backend: Backend,
        staged: str,
        make_query: Callable[..., str],
        aggregates: dict[str, str],
    ) -> duckdb.Error | DatabaseError | None:
        """Stage `aggregates` (column: aggregate) of `make_query`'s rows (see `aggregate_staging`) as `staged`."""
        try:
            self._stage_aggregate_query(backend, staged, make_query(aggregates=aggregates))
        except (duckdb.Error, DatabaseError) as e:
            if _is_interruption(e):
                raise
            return detached(e)
        return None

    def _staged_parts_of(self, check: DataQualityCheck) -> dict[str, int]:
        """Return the part of each table's fetch whose rows `check` reads (see `fetch_parts`)."""
        return {
            table: part
            for table, group in check_groups(check).items()
            if (part := self._staged_groups.get(table, {}).get(group)) is not None
        }

    def _staged_table(self, name: str, part: int = 1) -> str:
        """Return the reference of the staged table `name` (its `part`), creating its schema if it has its own."""
        schema = staged_schema(name, part)
        if schema != "main":
            catalog = quote_identifier(self.staging_catalog)
            self.duckdb_client.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{quote_identifier(schema)}")
        return staged_table_ref(self.staging_catalog, name, part)

    def _attach_staging_catalog(self) -> None:
        """Attach this executor's in-memory staging catalog, if it isn't yet."""
        try:
            # READ_WRITE allows staging even when the session itself is read-only
            self.duckdb_client.sql(f"ATTACH IF NOT EXISTS ':memory:' AS \"{self.staging_catalog}\" (READ_WRITE)")
        except duckdb.Error as e:
            msg = f"Could not attach staging catalog {self.staging_catalog}"
            raise DatabaseError(msg) from e

    def _fetch_table(
        self,
        table: str,
        requirements: Mapping[str, set],
        backend: Backend,
        after: int = 0,
    ) -> dict[str, str]:
        """Fetch `table`'s required rows into the staging catalog; return the names its struct fields got there.

        As the parts after the first `after`, which stay staged.
        """
        table_columns = self._columns_fetched_with(table, requirements, backend)
        # Usually one part; rows of other days that read other columns are fetched by parts of their own, staged as
        # tables of their own, each read by the checks of its groups (https://github.com/ottogroup/koality/issues/669)
        parts = fetch_parts(requirements)
        # An earlier fetch's later parts (e.g. before the rows a check computed at the source is diagnosed by)
        for part in range(after + len(parts) + 1, self._staged_parts.get(table, 0) + 1):
            self.duckdb_client.sql(f"DROP TABLE IF EXISTS {self._staged_table(table, part)}")
        self._staged_parts[table] = after + len(parts)
        self._staged_groups[table] = {group: after + part for group, part in staged_parts(requirements).items()}
        staged = False
        for index in range(len(parts)):
            select_query = fetch_query(table, requirements, backend, table_columns, index)
            if self.verbose:
                log.debug(
                    "Fetching data for table %s%s\nQuery:\n%s",
                    table,
                    f" (part {index + 1} of {len(parts)})" if len(parts) > 1 else "",
                    format_sql(select_query),
                )
            # Execute the query to get the data as a DuckDB relation (read by name in the SQL below)
            relation = self._read_source(backend, select_query)
            if relation is not None:
                # Create a table in the staging catalog from the relation
                part_table = self._staged_table(table, after + index + 1)
                self.duckdb_client.sql(f"CREATE OR REPLACE TABLE {part_table} AS SELECT * FROM relation")  # noqa: S608
                staged = True
        if staged:
            log.info("Successfully loaded data for table %s into memory.", table)
        return fetched_names(fetched_columns(requirements), table_columns)

    @staticmethod
    def _with_existing_key_columns(
        table: str,
        requirements: Mapping[str, set],
        backend: Backend,
    ) -> Mapping[str, set]:
        """Return `requirements` with only the key columns `table` has: a missing one is its checks' `keys_error`.

        Not the fetch's error, which would stop the run (https://github.com/ottogroup/koality/issues/236).
        """
        key_columns = requirements.get("key_columns")
        if not key_columns:
            return requirements
        try:
            available = {column.lower() for column in backend.columns(table)}
        except (duckdb.Error, DatabaseError) as e:
            if _is_interruption(e):
                raise
            # Fetched with them, and without if that fails (see `fetch_data_into_memory`)
            return requirements
        existing = {column for column in key_columns if _top_level_column(column) in available}
        if missing := sorted(key_columns - existing):
            log.warning("The diagnostics' key columns %s aren't in %s, so they aren't fetched", missing, table)
        return {**requirements, "key_columns": existing}

    @staticmethod
    def _columns_fetched_with(table: str, requirements: Mapping[str, set], backend: Backend) -> list[str]:
        """Return `table`'s columns if all of them are fetched with a struct field, which mustn't take a name of theirs.

        Empty otherwise, or if they can't be looked up (then a field's name only avoids the other fetched columns).
        """
        columns = fetched_columns(requirements)
        if "*" not in columns or not any("." in column for column in columns if column != "*"):
            return []
        try:
            return backend.columns(table)
        except (duckdb.Error, DatabaseError) as e:
            if _is_interruption(e):
                raise
            log.warning("Could not look up the columns of %s, which a struct field fetched mustn't be named", table)
            return []

    def _fetch_source_queries(self, backend: Backend) -> None:
        """Stage the result of each check's source query, e.g. a latest value, fetched from the source.

        See `source_query_staging`. A fetch that fails for an error of its SQL or data (`_is_check_error`, e.g. a column
        that isn't a date) is the error of the checks that read it, not the run's
        (https://github.com/ottogroup/koality/issues/327); a missing table and other errors (e.g. a lost connection)
        stop the run (https://github.com/ottogroup/koality/issues/767).
        """
        for check in self.checks:
            if isinstance(check, FreshnessCheck):
                # Its latest value is read as the backend cut its rows (also a check sharing another's staged value)
                check.text_as_instant = backend.reads_text_offsets
        for staged, check in source_query_staging(self.checks).items():
            try:
                self._stage_fetched_source_query(check, staged, backend)
            except (duckdb.Error, DatabaseError) as e:
                # Not the checks' error: an interruption, also one a backend wraps, stops the run
                # (https://github.com/ottogroup/koality/issues/393); so does an error of DuckDB's own step
                if _is_interruption(e) or self._is_stop(e):
                    raise
                # A backend may raise a DatabaseError too (see `Backend`), a missing table's then its cause
                # (https://github.com/ottogroup/koality/issues/396)
                # e.g. "the latest value" (a check's "its latest value"); of the check's table, not of the staged one,
                # which differs per value of an identifier filter's `each` (https://github.com/ottogroup/koality/issues/759)
                msg = f"Failed to load the {check.staged_description.removeprefix('its ')} of {check.table}"
                # As other errors that aren't the check's own, e.g. a lost connection (`_is_check_error`,
                # https://github.com/ottogroup/koality/issues/767)
                if _is_missing_table(e) or _is_missing_table(e.__cause__) or not _is_checks_own(e, backend):
                    readers = [other for other in self.checks if getattr(other, "staged_table", None) == staged]
                    self._stop(msg, e, readers)
                    continue
                # With the value of an identifier filter's `each` its query has
                log.warning("%s (%s): %s", msg, check.shown_identifier, self._error_text(e))
                for other in self.checks:
                    if isinstance(other, SourceQueryCheck) and other.staged_table == staged:
                        other.source_error = detached(e)
                        if self._binding is not None:
                            # As its check's own error says (`SourceQueryCheck._check`)
                            problem = f"{other.staged_description} couldn't be fetched: {self._problem_text(e)}"
                            self._binding.append((other, f"errored: {problem}"))

    def _stage_fetched_source_query(self, check: SourceQueryCheck, staged: str, backend: Backend) -> None:
        """Stage `check`'s source query computed at the source, or on the rows fetched from it (see `source_fetch`)."""
        query, of_rows = source_fetch(check, backend)
        if of_rows and check.date_column is None and not check.computed_at(backend.for_table(check.table)):
            log.warning(
                "The %s of %s is computed in DuckDB on all its rows, which a date filter would bound: %s computes it "
                "otherwise (https://github.com/ottogroup/koality/issues/912)",
                check.source_label,
                check.table,
                type(backend).__name__,
            )
        if self.verbose:
            what = f"the rows of {check.source_label}" if of_rows else check.source_label
            log.debug("Fetching %s for %s\nQuery:\n%s", what, staged, format_sql(query))
        relation = self._read_source(backend, query)
        if relation is None:
            return
        if not of_rows:
            self.duckdb_client.sql(f"CREATE OR REPLACE TABLE {self._staged_table(staged)} AS SELECT * FROM relation")  # noqa: S608
            return
        rows = self._staged_table(f"{staged}_rows")
        self.duckdb_client.sql(f"CREATE OR REPLACE TABLE {rows} AS SELECT * FROM relation")  # noqa: S608
        try:
            # Named as the source's table, which a filter may qualify a column with
            alias = quote_identifier(split_table_name(check.table)[-1])
            select_query = check.source_query(self._dialect_of(f"{rows} AS {alias}"), f"{rows} AS {alias}")
            self.duckdb_client.sql(f"CREATE OR REPLACE TABLE {self._staged_table(staged)} AS {select_query}")
        except duckdb.Error as e:
            # In DuckDB, whatever the source: by DuckDB's rule (`_is_check_error`), e.g. memory stops the run
            if self._binding is None and not (_is_interruption(e) or _is_checks_own(e)):
                description = check.staged_description.removeprefix("its ")
                self._stop(f"Failed to load the {description} of {check.table}", e, [check])
            raise
        finally:
            self.duckdb_client.sql(f"DROP TABLE IF EXISTS {rows}")

    def _stage_column_types(self, backend: Backend) -> None:
        """Stage the column types of each table the SchemaChecks read (see `schema_staging`).

        A lookup failing for an error of the SQL or the data (`_is_check_error`, e.g. a view whose query no longer
        binds) is the error of the checks reading it; a missing table and other errors stop the run
        (https://github.com/ottogroup/koality/issues/767).
        """
        for staged, check in schema_staging(self.checks, backend).items():
            try:
                staged_table = self._staged_table(staged)
                types = backend.column_types(check.table)
                self.duckdb_client.execute(
                    f"CREATE OR REPLACE TABLE {staged_table} (column_name VARCHAR, column_type VARCHAR)",
                )
                # executemany rejects an empty list, e.g. a backend's column_types of a table without columns
                if types:
                    self.duckdb_client.executemany(f"INSERT INTO {staged_table} VALUES (?, ?)", list(types.items()))  # noqa: S608
            except (duckdb.Error, DatabaseError) as e:
                # An interruption, also one a backend wraps, stops the run as it is, which wrapped once more wouldn't
                # read as one (https://github.com/ottogroup/koality/issues/618)
                if _is_interruption(e):
                    raise
                readers = [other for other in self.checks if getattr(other, "staged_table", None) == staged]
                msg = f"Failed to load the column types of {check.table}"
                # An error of the SQL or the data is the checks' own, as of their other queries (e.g. a view that no
                # longer binds); a missing table and others (e.g. a lost connection) stop the run (`_is_check_error`,
                # https://github.com/ottogroup/koality/issues/767)
                # Not at a source whose errors don't tell (`_is_checks_own`): no check's SQL looks them up
                if self._binding is not None or not backend.parses_like_duckdb or not _is_checks_own(e):
                    self._stop(msg, e, readers)
                    continue
                problem = self._problem_text(e)
                log.warning("%s: %s", msg, problem)
                for reader in readers:
                    reader.fetch_error = f"the column types of {check.table} couldn't be fetched: {problem}"

    def _stage_source_queries(self) -> None:  # noqa: C901
        """Without a database_accessor, compute each check's source query (e.g. a latest value) once, into staging.

        Its data-exists query, a FreshnessCheck's type lookup and its own query read it, instead of each scanning the
        table's history (https://github.com/ottogroup/koality/issues/223). A query that fails isn't staged: the check's
        own queries report the error, as for other checks without an accessor.
        """
        staging = source_query_staging(self.checks)
        if not staging:
            return
        try:
            self.duckdb_client.sql(f"ATTACH IF NOT EXISTS ':memory:' AS \"{self.staging_catalog}\" (READ_WRITE)")
        except duckdb.Error as e:
            self._log_traceback(logging.WARNING, f"Could not attach staging catalog {self.staging_catalog}", e)
            staging = {}
        staged = set()
        for name, check in staging.items():
            try:
                check.read_column_types(self.duckdb_client)
                select_query = check.source_query(check.in_memory_dialect())
                if self._binding is not None:
                    # Its result's columns without reading rows, see `find_missing_columns`
                    select_query = f"SELECT * FROM ({select_query}\n) LIMIT 0"  # noqa: S608
                if self.verbose:
                    log.debug("Computing %s for %s\nQuery:\n%s", check.source_label, name, format_sql(select_query))
                self.duckdb_client.sql(
                    f"CREATE OR REPLACE TABLE {self._staged_table(name)} AS {select_query}",
                )
                staged.add(name)
            except duckdb.InterruptException:
                # Not a failure to leave to the check's own queries: the run stops
                # (https://github.com/ottogroup/koality/issues/393)
                raise
            except duckdb.Error as e:
                self._log_debug(f"Could not stage the source query for {name}", e)
        for check in self.checks:
            if isinstance(check, SourceQueryCheck):
                if check.staged_table in staged:
                    check.staging_catalog = self.staging_catalog
                else:
                    check.staged_table = None

    def _detach_staging_catalog(self) -> None:
        """Free staged data once checks have run."""
        for check in self.checks:
            check.staging_catalog = None
            check.staged_copies = {}
            if isinstance(check, TwoTableCheck):
                # So that the check, run on its own, refuses its remote sides again, not repeating this run's error; its
                # remote_staged and remote_error stay, which say how this run read them
                check.remote_catalog = None
        self._staged_parts.clear()
        self._staged_groups.clear()
        try:
            self.duckdb_client.sql(f'DETACH DATABASE IF EXISTS "{self.staging_catalog}"')
        except duckdb.Error as e:
            # Must not mask an error raised while fetching or running checks
            self._log_traceback(logging.WARNING, f"Could not detach staging catalog {self.staging_catalog}", e)

    def _instantiate_checks(self) -> list[DataQualityCheck]:
        """Create the selected checks (`selection`), with their merged defaults and the executor's settings."""
        # All of them, also those the selection leaves out: their settings are checked together (e.g. that two checks'
        # metrics can be told apart), as in a run of all of them
        self._seen = {}
        return [
            check
            for check in _checks_of(self.config, self.database_provider, None, self._seen)
            if self.selection.selects(cast("CheckOrigin", check.origin).bundle, configured_check(self.config, check))
        ]

    def find_missing_columns(self) -> list[str]:
        """Return the problems a run of the checks would have with the database, found without reading data.

        `koality validate --connect`'s (https://github.com/ottogroup/koality/issues/650): what a run sends to a source
        is bound there (`Backend.bind`, e.g. DuckDB's binder or BigQuery's dry run): each table's fetch query, each
        query of aggregates computed at the source, each source query and each query of a side in another database.
        Each check's own queries are then bound in DuckDB on empty tables staged with the columns and types those
        queries return (`DataQualityCheck.query_error`). Each problem names the bundle, the check (its index in the
        bundle) and the error, with `masked_values` masked, so all of them can be reported at once.

        Where a source can't bind a query without running it, the tables and columns the checks read there are looked
        up by name (`Backend.columns`); where it can't tell a query's columns (e.g. BigQuery's dry run), the checks
        reading it aren't bound in DuckDB, and their tables at other sources are looked up by name. What only the
        diagnostics read is looked up by name too (the key columns, which a run fetches only if the table has them, and
        without a database_accessor a CustomSqlCheck's `columns`); and so is a filter column whose query binds, but
        reads it otherwise than written (e.g. a line comment hiding the rest of the run's line).

        Raises:
            KoalityError: If the executor is closed (`close()`).

        """
        self._check_open()
        # As a run does (https://github.com/ottogroup/koality/issues/738)
        self._check_selection()
        tables: dict[tuple[str, str], set[str] | str] = {}
        fetched = bool(self.config.database_accessor)
        checks = self._instantiate_checks()
        bound = self._bind(checks)
        problems = []
        for check in checks:
            origin = cast("CheckOrigin", check.origin)
            label = f"bundle '{origin.bundle}', check {origin.index} ({type(check).__name__})"
            problems.extend(f"{label}: {problem}" for problem in bound.get(id(check), []))
            for (accessor, table), columns in self._read_columns(check, fetched=fetched).items():
                problems.extend(self._lookup_problems(label, check, accessor, table, columns, tables, fetched=fetched))
        # Once per check: those of an identifier filter's `each` find the same (https://github.com/ottogroup/koality/issues/538)
        return list(dict.fromkeys([*problems, *self._write_problems(checks)]))

    def _bind(self, checks: list[DataQualityCheck]) -> dict[int, list[str]]:
        """Stage what `checks` read as a run does, binding the sources' queries, and bind each check's own queries.

        Return the problems found per check (by its `id`). See `find_missing_columns`.
        """
        saved = self.checks
        self.checks = checks
        self._binding, self._untyped, self._unbindable = [], set(), set()
        # What it logs is a run's (e.g. "Successfully loaded data"); its problems are reported instead. Only this
        # thread's records, so that another executor's run (e.g. in another thread) still logs
        quiet = _OtherThreads()
        log.addFilter(quiet)
        try:
            self._stage()
            failed = {id(check) for check, _ in self._binding}
            self._unbound_checks = set()
            # Each table's columns' types looked up once, as in a run (`_run_checks`)
            with kept_types(self.duckdb_client):
                for check in checks:
                    # Not a check whose data wasn't staged, which can't bind: one whose source can't tell its query's
                    # columns has its tables of other sources looked up by name instead (`_lookup_problems`)
                    if id(check) in failed:
                        continue
                    if self._accessors(check) & self._untyped:
                        self._unbound_checks.add(id(check))
                        continue
                    if (error := check.query_error(self.duckdb_client)) is not None:
                        how = "errored:" if isinstance(error, CheckError) else "query errored with"
                        self._binding.append((check, f"{how} {self._problem_text(error)}"))
        finally:
            log.removeFilter(quiet)
            self._detach_staging_catalog()
            found, self._binding = self._binding, None
            self.checks = saved
        by_check: dict[int, list[str]] = {}
        for check, problem in found:
            by_check.setdefault(id(check), []).append(problem)
        return by_check

    def _accessors(self, check: DataQualityCheck) -> set[str]:
        """Return the lower-cased accessors of the databases `check` reads."""
        if isinstance(check, TwoTableCheck):
            return {accessor.lower() for accessor in check.accessors.values()}
        return {self.config.database_accessor.lower()}

    def _fetch_failed(self, table: str, error: BaseException, backend: Backend) -> dict[str, str]:
        """While binding, report `table`'s failed fetch (`error`) for the checks whose own rows of it fail to fetch.

        For each check reading its rows if none fails on its own; the others' rows are then fetched (bound) together.
        Return the names their struct fields are fetched under (see `fetch_data_into_memory`).
        """
        msg = f"Failed to load data for table {table}"
        readers = [check for check in self.checks if table in data_requirements([check])]
        failing: dict[int, tuple[DataQualityCheck, BaseException]] = {}
        for check in readers:
            # Without the key columns, which didn't fail it (see `_fetch_rows`), nor are looked up again for each
            requirements = {**data_requirements([check])[table], "key_columns": set()}
            try:
                self._fetch_table(table, requirements, backend)
            except (duckdb.Error, DatabaseError) as e:
                if _is_interruption(e):
                    raise
                failing[id(check)] = (check, detached(e))
        for check, check_error in failing.values() or [(check, error) for check in readers]:
            self._stop(msg, check_error, [check])
        others = [check for check in readers if id(check) not in failing]
        if not failing or not others:
            return {}
        try:
            return self._fetch_rows(table, data_requirements(others)[table], backend)
        except (duckdb.Error, DatabaseError) as e:
            if _is_interruption(e):
                raise
            self._stop(msg, e, others)
            return {}

    def _lookup_problems(
        self,
        label: str,
        check: DataQualityCheck,
        accessor: str,
        table: str,
        columns: set[str],
        tables: dict[tuple[str, str], set[str] | str],
        *,
        fetched: bool,
    ) -> list[str]:
        """Return the problems of `columns` of `table` at `accessor` that `check` reads, looked up by name.

        All of them where the source can't bind a query (see `find_missing_columns`); otherwise only the diagnostics'
        key columns. `tables` caches each table's lower-cased columns, or why it can't be read.
        """
        where = "" if accessor.lower() == self.config.database_accessor.lower() else f" (in '{accessor or 'DuckDB'}')"
        try:
            as_written = self._as_written(check, accessor, fetched=fetched)
        except DatabaseError:
            # A database that isn't attached, which its table's lookup (or binding) reports
            as_written = set()
        # Not where the source can't bind, nor a check not bound in DuckDB as a source of it can't tell its query's
        # columns (e.g. BigQuery's dry run), at its other sources
        bound = accessor.lower() not in self._unbindable and (
            id(check) not in self._unbound_checks or accessor.lower() in self._untyped
        )
        if bound:
            # Read by its diagnostics (key columns, a CustomSqlCheck's `columns` its query needn't read), which a run
            # lists in them without failing; fetched with a database_accessor
            columns = (
                _key_columns(check)
                | (set(check.columns or ()) if isinstance(check, CustomSqlCheck) and not fetched else set())
                if not where and table == check.table
                else set()
            )
            as_written = set()
            if not columns:
                return []
        if (accessor, table) not in tables:
            try:
                found = self.backend_of(accessor).columns(table)
                tables[accessor, table] = {column.lower() for column in found}
            except (duckdb.Error, DatabaseError) as e:
                # An interruption, also one a backend wraps, stops the validation
                if _is_interruption(e):
                    raise
                tables[accessor, table] = self._problem_text(e) or type(e).__name__
        available = tables[accessor, table]
        if isinstance(available, str):
            # Bound, its binding reported it
            return [] if bound else [f"{label}: table '{table}'{where} can't be read: {available}"]
        return self._column_problems(label, table, where, columns, available, as_written=as_written)

    @staticmethod
    def _column_problems(
        label: str,
        table: str,
        where: str,
        columns: Iterable[str],
        available: set[str],
        *,
        as_written: Collection[str],
    ) -> list[str]:
        """Return a problem for each of `columns` that `table` (with the lower-cased `available` columns) lacks.

        Of those DuckDB reads `as_written`, an expression's columns, or that the run can't read it
        (https://github.com/ottogroup/koality/issues/616); of others, each one's top-level name.
        """
        in_table = f"table '{table}'{where}"
        problems = []
        for column in sorted(columns):
            if column == "*":
                continue
            if column not in as_written:
                if _top_level_column(column) not in available:
                    problems.append(f"{label}: column '{column}' not found in {in_table}")
                continue
            read = _referenced_columns(column)
            if isinstance(read, str):
                problems.append(f"{label}: column '{column}' of {in_table} isn't valid SQL here: {read}")
                continue
            qualifiers = _table_qualifiers(table, direct=not where)
            missing = sorted(".".join(path) for path in read if not _has_column(path, qualifiers, available))
            if missing and (_is_plain_name(column) or _is_column_reference(column)):
                problems.append(f"{label}: column '{column}' not found in {in_table}")
            else:
                problems.extend(f"{label}: column '{name}' (in '{column}') not found in {in_table}" for name in missing)
        return problems

    def _as_written(self, check: DataQualityCheck, accessor: str, *, fetched: bool) -> set[str]:
        """Return the filter columns of `check` that DuckDB's SQL reads as written at `accessor`, expressions too.

        Only filter columns: a check column (e.g. in a metric's alias) or a fetched one isn't read as an expression.
        Of a table of database_accessor's if its rows aren't fetched (https://github.com/ottogroup/koality/issues/616);
        of a two-table check's side in another database if its backend's SQL is DuckDB's (`Backend.parses_like_duckdb`)
        and its rows, if fetched, are all of them, not its filter columns fetched as names
        (https://github.com/ottogroup/koality/issues/624).
        """
        if accessor.lower() == self.config.database_accessor.lower():
            if fetched:
                return set()
        elif isinstance(check, TwoTableCheck):
            backend = self.backend_of(accessor)
            if not backend.parses_like_duckdb or any(
                # Fetched with its aggregate's columns (`_fetched_side_columns`) as with all: a filter's expression's
                # columns are fetched too (`_fetched_select`), on which DuckDB reads it as written
                fetches_remote_rows(check, side, backend)
                and "*" not in check.side_columns(fetched=True)[0 if side == "left" else 1]
                for side in check.remote_sides
                if check.accessors[side] == accessor
            ):
                return set()
        else:
            return set()
        filters = [getattr(check, name, None) or {} for name in ("filters", "filters_left", "filters_right")]
        columns = {column for side in filters for column in _filter_columns(side, fetched=False)}
        date_filter: dict[str, Any] | None = getattr(check, "date_filter", None)
        if date_filter and date_filter.get("column"):
            columns.add(str(date_filter["column"]))
        # Not a column the check reads otherwise too, e.g. a DateGapCheck's date filter's as its check column
        others = {getattr(check, name, None) for name in ("check_column", "start_column", "end_column")}
        for name in ("check_columns", "columns", "sql_columns"):
            others.update(getattr(check, name, None) or [])
        if isinstance(check, TwoTableCheck):
            others.update(*check.side_columns(fetched=False))
        return columns - others - _key_columns(check)

    def _write_problems(self, checks: list[DataQualityCheck]) -> list[str]:
        """Return why the run's result_table or keys_table can't be written, before the checks query the source.

        The backend's `write_problem` (e.g. a read-only database, https://github.com/ottogroup/koality/issues/400 and
        https://github.com/ottogroup/koality/issues/552), or an existing table without a column the run writes, e.g. the
        identifier column after `identifier_format` changed (https://github.com/ottogroup/koality/issues/557). A run
        checks it before its checks query the source, `koality validate --connect` reports it.
        """
        identifier_column = checks[0].identifier_column if checks else "IDENTIFIER"
        targets = [
            (name, table, columns_of)
            for name, table, columns_of in (
                ("result_table", self.result_table if self.persist_results else None, result_columns),
                ("keys_table", self.keys_table, keys_columns),
                ("schema_table", self.schema_table if self._previous_schema_checks(checks) else None, keys_columns),
            )
            if table is not None
        ]
        if not targets:
            return []
        try:
            backend = self.result_backend
        except (duckdb.Error, DatabaseError) as e:
            if _is_interruption(e):
                raise
            return [f"result_accessor: {self._problem_text(e)}"]
        problems = []
        for name, table, columns_of in targets:
            written = columns_of(identifier_column, defaultdict(str))
            problem = backend.write_problem(table) or self._missing_columns(backend, table, written, identifier_column)
            if problem:
                problems.append(f"{name} '{table}': {mask_values(problem, self.masked_values)}")
        return problems

    def _missing_columns(
        self,
        backend: Backend,
        table: str,
        written: Iterable[str],
        identifier_column: str,
    ) -> str | None:
        """Return which of the `written` columns the existing `table` of `backend` lacks, None if it has them or none.

        Compared case-insensitively, as the databases koality writes to compare names (Snowflake's quoted ones aside),
        and a dot as an underscore: BigQuery writes a struct field's identifier column `META.SHOP` as `META_SHOP`
        (https://github.com/ottogroup/koality/issues/472).
        """

        def name(column: str) -> str:
            return column.lower().replace(".", "_")

        try:
            existing = {name(column) for column in backend.write_target_columns(table)}
        except Exception as e:
            if _is_interruption(e):
                raise
            # Doesn't exist (yet), which the run creates, or can't be looked up, which the write may still do
            return None
        if not existing:
            return None
        missing = [column for column in written if name(column) not in existing]
        if not missing:
            return None
        problem = f"has no column {', '.join(quote_identifier(column) for column in missing)}, which the run writes"
        if identifier_column in missing:
            problem += (
                f" ({identifier_column} is the identifier's column under identifier_format: "
                f"{self.config.defaults.identifier_format}); it was likely written with another identifier_format or "
                "identifier filter: point the setting at another table, or add the column"
            )
        return problem

    def _read_columns(self, check: DataQualityCheck, *, fetched: bool) -> dict[tuple[str, str], set[str]]:
        """Return the columns `check` reads per (accessor, table), also of a table in another database.

        A two-table check's side in another database (https://github.com/ottogroup/koality/issues/370) reads its
        filters' columns and its own (e.g. a ReconciliationCheck's aggregate's `{column:...}` columns) there.
        """
        accessor = self.config.database_accessor
        read = {
            # Of an expression, the columns fetched for it (`data_requirements`)
            (accessor, table): _with_expression_columns(columns) if fetched else columns
            for table, columns in _required_columns(check, fetched=fetched).items()
        }
        if isinstance(check, TwoTableCheck):
            for side in check.remote_sides:
                table = check.left_table if side == "left" else check.right_table
                filters = check.filters_left if side == "left" else check.filters_right
                side_columns = check.side_columns(fetched=False)[0 if side == "left" else 1]
                columns = _filter_columns(filters, fetched=False) | set(side_columns)
                read.setdefault((check.accessors[side], table), set()).update(columns)
        return read

    def execute_checks(self) -> None:
        """Instantiate and execute all checks.

        When walking through the different checks, parameters are updated using global
        defaults, check defaults of bundles, and a check's parameters. Check results
        are stored in a results dict for further processing.

        Each run starts afresh, so an executor can run again: its checks, results and data-existence answers are
        this run's only (https://github.com/ottogroup/koality/issues/212). Until its checks have run, `check_errored`
        and `check_failed` are True, so a run that raises doesn't read as a clean one
        (https://github.com/ottogroup/koality/issues/322).

        With the config's `time_zone`, the DuckDB session is in it while the checks are instantiated and run, then back
        in its zone before (see `_session_time_zone`).

        Raises:
            KoalityError: If the executor is closed (`close()`), or as `run()`.

        """
        # Not a clean run's state while it raises (see `_execute_checks`)
        self.check_failed = self.check_errored = True
        self._check_open()
        with self._session_time_zone():
            self._execute_checks()

    @contextlib.contextmanager
    def _session_time_zone(self) -> Generator[None]:
        """Set the DuckDB session's TimeZone to the config's `time_zone` within, then back to its own, also on an error.

        Set as each run starts, also on a connection passed in, whose other executors (or database_setup) may have set
        another, and set back so that it doesn't stay for a later executor or the caller's own queries
        (https://github.com/ottogroup/koality/issues/687). Without a `time_zone`, the session is left as it is.
        """
        if not self.config.time_zone:
            yield
            return
        previous = self.duckdb_client.execute("SELECT current_setting('TimeZone')").fetchall()[0][0]
        self.duckdb_client.execute(f"SET TimeZone = {sql_literal(self.config.time_zone)}")
        try:
            yield
        finally:
            try:
                self.duckdb_client.execute(f"SET TimeZone = {sql_literal(previous)}")
            except duckdb.Error as e:
                log.warning("Could not set the DuckDB session's time zone back to %s: %s", previous, e)

    def _execute_checks(self) -> None:
        """Instantiate and execute all checks, for `execute_checks`."""
        self.started_at, started = dt.datetime.now(tz=dt.UTC), time.perf_counter()
        self.duration_seconds, self.check_durations, self.written_insert_timestamp = None, [], None
        self.check_insert_timestamps, self.run_error = [], None
        self.checks = []
        self.result_dicts = []
        self.check_failed = self.check_errored = True
        self.check_warned = False
        # Also when it's called on its own, without run()
        self._check_selection()
        self._data_existence_cache = {}
        self._data_check_errors = {}
        self.checks = self._instantiate_checks()
        # Before the checks query the source, e.g. a result_table in a read-only Athena catalog
        # (https://github.com/ottogroup/koality/issues/400)
        if problems := self._write_problems(self.checks):
            raise DatabaseError("; ".join(problems))
        if self.keys_table is not None:
            for check in self.checks:
                check.keys_limit = self.config.defaults.keys_limit
        self._read_previous_schemas()

        # Now, fetch all data into memory if using a database accessor
        # this is required so that we can run all checks against the in-memory data and rely solely on
        # DuckDB functionality like regexp_matches and others
        try:
            self._stage()
            if self.result_table is not None:
                # Once the checks are staged: of an `each` with `value: "*"`, a check per value it found, each with
                # its own history (https://github.com/ottogroup/koality/issues/538)
                apply_adaptive_thresholds(self.checks, self.result_backend, self.result_table)
                self._read_last_results()
            # Then, execute the checks against the in-memory data
            results = self._run_checks()
            if self.config.database_accessor and self.config.defaults.aggregate_at_source:
                results = self._diagnose_aggregated(results)
        finally:
            self._detach_staging_catalog()

        if self.masked_values:
            self._mask_checks(results)
        self.check_errored = any(check.status == "ERROR" for check in self.checks)
        self.check_failed = self.check_errored or any(check.status == "FAIL" for check in self.checks)
        self.check_warned = any(check.status == "WARN" for check in self.checks)

        self.result_dicts = results
        self.duration_seconds = time.perf_counter() - started

    @staticmethod
    def _previous_schema_checks(checks: Iterable[DataQualityCheck]) -> list[SchemaCheck]:
        """Return the SchemaChecks with `expected: previous` (https://github.com/ottogroup/koality/issues/631)."""
        return [check for check in checks if isinstance(check, SchemaCheck) and check.compares_previous]

    def _read_previous_schemas(self) -> None:
        """Set the `previous` columns of SchemaChecks with `expected: previous` from schema_table, before they run.

        Each check's latest row there (same METRIC_NAME, TABLE, COLUMN and identifier), of any date. One that can't be
        read stops the run, as adaptive thresholds' history does, rather than run the checks without it.
        """
        checks = self._previous_schema_checks(self.checks)
        if not checks or self.schema_table is None:
            return
        rows = self.result_backend.read_latest(
            self.schema_table,
            self._identifier_column(),
            sorted({check.name for check in checks}),
            sorted({check.table for check in checks}),
            columns=("KEYS",),
        )
        found = {(row["METRIC_NAME"], row["TABLE"], row["COLUMN"], row["IDENTIFIER"]): row["KEYS"] for row in rows}
        for check in checks:
            columns = found.get((check.name, check.table, check.check_column, check.identifier))
            try:
                # Before the check runs, so that its query (e.g. in the log) is the one it runs
                check.previous = None if columns is None else dict(json.loads(columns))
            except (TypeError, ValueError) as e:
                msg = f"schema_table {self.schema_table} has no columns as JSON for {check.table}: {columns!r}"
                raise DatabaseError(msg) from e

    def _schema_rows(self) -> list[dict]:
        """Return the rows to append to schema_table: the columns each SchemaCheck with `expected: previous` found."""
        return [
            {
                "DATE": check.result_date,
                "METRIC_NAME": check.name,
                "TABLE": check.table,
                check.identifier_column: check.identifier,
                "COLUMN": check.check_column,
                "KEYS": json.dumps(check.current_columns, ensure_ascii=False),
            }
            for check in self._previous_schema_checks(self.checks)
            if check.current_columns is not None
        ]

    def _read_last_results(self) -> None:
        """Read the checks' last results from result_table if an alert compares with them, before they're written.

        One that can't be read is logged: the alerts then take each result as changed, as without `changes`.
        """
        if not self.send_alerts or self.result_table is None:
            return
        # Imported here: koality.alerts imports this module
        from koality.alerts import last_results, reads_history  # noqa: PLC0415

        if not reads_history(self.config):
            return
        try:
            found = last_results(self.checks, self.result_backend, self.result_table, self._identifier_column())
        except Exception as e:
            if _is_interruption(e):
                raise
            log.warning(
                "Could not read the checks' last results from result_table, so the alerts take each result as "
                "changed: %s",
                _masked(str(e), self.masked_values),
            )
            found = {}
        # Every check's, also None, replacing that of an earlier check of the same id
        self.last_results.update({id(check): found.get(id(check)) for check in self.checks})

    def _stage(self) -> None:
        """Stage what the checks read, as a run does before running them.

        Each two-table check's side in another database; with a database_accessor, the aggregates computed at the
        source, and the rows, source queries' results and column types fetched; without, the source queries' results.
        Then a check of an `each` with `value: "*"` is replaced with a check per value (`_expand_each_distinct`): one
        computed at the source before the rows are fetched, so that one that finds no values fetches its rows.
        """
        if not self._types_kept:
            self._forget_types()
        self._stage_remote_sides()
        if self.config.database_accessor:
            if self.config.defaults.aggregate_at_source:
                self._stage_aggregates(self.backend)
                self._expand_each_distinct()
            self.fetch_data_into_memory(self.get_data_requirements())
        else:
            self._stage_direct_copies()
            self._stage_source_queries()
        self._expand_each_distinct()
        if not self.config.database_accessor:
            # A value's filter its source applies otherwise (e.g. a text with a backslash at MySQL): its rows too
            self._stage_direct_copies(again=True)

    def _forget_types(self) -> None:
        """Let the backends look up the types of their tables' columns again, which may change between runs."""
        for backend in (self._backend, *self._accessor_backends.values()):
            if isinstance(backend, DuckDBBackend):
                backend.forget_types()

    def _expand_each_distinct(self) -> None:
        """Replace each check of an `each` with `value: "*"` (`each_distinct`) with a check per value it finds.

        Its values are those of its rows on its day (`_each_values`), NULL included, each as if listed; a check per
        value reads the check's staged rows (or aggregates). A check finding no values (its day
        has no rows, so it has missing data), or more than `max_identifiers` (then its `ERROR`), or whose values
        couldn't be read, stays as it is. While binding, its query of the values is bound instead
        (https://github.com/ottogroup/koality/issues/538).
        """
        expanded: list[DataQualityCheck] = []
        for check in self.checks:
            values = self._each_values(check) if check.each_distinct is not None else None
            if values is None:
                expanded.append(check)
                continue
            for position, value in enumerate(values):
                segment = self._segment(check, value)
                if check.aggregate_table is not None:
                    segment.aggregate_table, segment.aggregate_column = check.aggregate_table, check.aggregate_column
                    segment.aggregate_segment = position
                expanded.append(segment)
        self.checks = expanded

    def _each_values(self, check: DataQualityCheck) -> list[Any] | None:
        """Return the values `check`'s `each_distinct` finds in its staged rows or aggregates, None to keep `check`.

        That is if it has none, more than `max_identifiers` or values of a type that can't each give a result (its
        error, then, see `_each_problem`), or they couldn't be read: its own error, or a missing table, which its run
        reports. Not of a check computed at the source if `check` reads fetched rows, nor before they're fetched.
        """
        aggregated = check.aggregate_table is not None
        if not aggregated and check.staging_catalog is None and self.config.database_accessor:
            # Its rows aren't fetched yet
            return None
        check.each_checked = True
        if check.fetch_error is not None or check.each_error is not None:
            return None
        if self._binding is not None:
            # Of aggregates computed at the source, that query (with the values) was bound there
            if not aggregated:
                self._bind_each_values(check)
            return None
        values = self._found_values(check)
        if values is None or check.each_error is not None:
            return None
        check.each_empty = not values
        if not values and aggregated:
            # No rows on its day: computed without them instead (e.g. a count of 0 with `missing_data: pass`)
            check.aggregate_table, check.aggregate_column = None, ""
        return values or None

    def _found_values(self, check: DataQualityCheck) -> list[Any] | None:
        """Return the values of `check`'s `each_distinct` (see `_each_values`), setting its error if they can't be read.

        None if they couldn't be: a missing table is reported as the check's run reports it (`table_exists`).
        """
        name = cast("tuple[str, int]", check.each_distinct)[0]
        try:
            values = self._read_each_values(check)
        except CheckError as e:
            check.each_error = (
                f"its identifier filter {name!r} (each) {e}, which can't each give a result: list the values, or set "
                "each: false"
            )
            return None
        except (duckdb.Error, DatabaseError) as e:
            if _is_interruption(e):
                raise
            if not (_is_missing_table(e) or _is_missing_table(e.__cause__)):
                check.each_error = (
                    f"its identifier filter {name!r} (each) couldn't read its values: {self._error_text(e)}"
                )
            return None
        check.each_error = self._each_problem(check, values)
        return values

    def _bind_each_values(self, check: DataQualityCheck) -> None:
        """While binding, bind the query of `check`'s values of its `each_distinct`, unless its rows' fetch failed."""
        # Nor where the source can't tell its rows' columns (e.g. BigQuery's dry run), so none were staged to bind on
        if self._accessors(check) & (self._untyped | self._unbindable) or any(
            found is check for found, _ in cast("list[tuple[DataQualityCheck, str]]", self._binding)
        ):
            return
        bound = f"SELECT * FROM ({check.identifier_values_query()}\n) LIMIT 0"  # noqa: S608
        error = DataQualityCheck._check(check, self.duckdb_client, bound)[1]  # noqa: SLF001
        # A missing table is the check's own query's problem, as a run reports it
        if error is not None and not (isinstance(error, duckdb.Error) and _is_missing_table(error)):
            name = cast("tuple[str, int]", check.each_distinct)[0]
            problem = f"its identifier filter {name!r} (each) can't read its values: {self._problem_text(error)}"
            cast("list[tuple[DataQualityCheck, str]]", self._binding).append((check, problem))

    def _each_problem(self, check: DataQualityCheck, values: list[Any]) -> str | None:
        """Return why the `values` of `check`'s `each_distinct` can't each give a result, None if they can.

        More than `max_identifiers` (counted), or a value of a type whose text isn't a literal of it to select its rows
        by (e.g. a BLOB's or INTERVAL's).
        """
        name, most = cast("tuple[str, int]", check.each_distinct)
        if len(values) > most:
            return (
                f"its identifier filter {name!r} (each) has {self._value_count(check)} values on {check.result_date}, "
                f"more than max_identifiers ({most}), each of which would be a result: raise max_identifiers, or list "
                "the values"
            )
        if other := [value for value in values if value is not None and not isinstance(value, _EACH_VALUE_TYPES)]:
            return (
                f"its identifier filter {name!r} (each) has values of type {type(other[0]).__name__} (e.g. "
                f"{other[0]!r}), which can't each give a result: list the values, or set each: false"
            )
        return None

    def _read_each_values(self, check: DataQualityCheck) -> list[Any]:
        """Return up to one more than the most values of `check`'s `each_distinct`, of its aggregates or staged rows.

        Raises:
            CheckError: If their type can't give a result each (`_EACH_REFUSED_TYPES`), read without the values.

        """
        if check.aggregate_table is not None:
            query = self._staged_values(check.aggregate_table)
        else:
            check.read_column_types(self.duckdb_client)
            query = check.identifier_values_query(cast("tuple[str, int]", check.each_distinct)[1] + 1)
        relation = self.duckdb_client.sql(query)
        if (type_ := relation.types[0]).id in _EACH_REFUSED_TYPES:
            msg = f"has values of type {type_}"
            raise CheckError(msg)
        if type_.id in _INFINITE_TYPES:
            # Python's value of `infinity` is the last day (or time), which selects other rows (or none)
            infinite = f"SELECT COALESCE(BOOL_OR(isinf(koality_identifier)), FALSE) FROM ({query})"  # noqa: S608
            if self.duckdb_client.execute(infinite).fetchall()[0][0]:
                msg = "has an infinite value (e.g. 'infinity')"
                raise CheckError(msg)
        values = [row[0] for row in relation.fetchall()]
        # As its values are told apart, so that each row is of one value's check
        return [told_apart(value) for value in values] if type_.id == "variant" else values

    def _staged_values(self, table: str) -> str:
        """Return the query of the identifier values of the staged aggregates `table` of an `each` with `value: "*"`.

        Numbered as they're ordered (`koality_segment`), NULL last, which each value's check reads its row by; the same
        in the parts of a split query (see `_stage_aggregate_parts`), which have the same values.
        """
        staged = self._staged_table(table)
        columns = self.duckdb_client.sql(f"SELECT * FROM {staged} LIMIT 0").columns  # noqa: S608
        if "koality_segment" not in columns:
            self.duckdb_client.execute(
                f"CREATE OR REPLACE TABLE {staged} AS SELECT "  # noqa: S608
                "CAST(ROW_NUMBER() OVER (ORDER BY koality_identifier NULLS LAST) - 1 AS INTEGER) AS koality_segment, * "
                f"FROM {staged}",
            )
        return f"SELECT koality_identifier FROM {staged} ORDER BY koality_segment"  # noqa: S608

    def _value_count(self, check: DataQualityCheck) -> int | str:
        """Return how many values `check`'s `each_distinct` finds, or "more" if they can't be counted."""
        try:
            if check.aggregate_table is None:
                query = f"SELECT COUNT(*) FROM ({check.identifier_values_query()})"  # noqa: S608
                return self.duckdb_client.execute(query).fetchall()[0][0]
            query = _values_query(check.table, _row_group(check), _each_column(check), self.backend)
            relation = self._read_source(self.backend, query)
            return relation.fetchall()[0][0] if relation is not None else "more"
        except (duckdb.Error, DatabaseError) as e:
            if _is_interruption(e):
                raise
            return "more"

    def _segment(self, check: DataQualityCheck, value: Any) -> DataQualityCheck:  # noqa: ANN401
        """Return the check of `check`'s `each_distinct` for one value, `value`, staged as `check` is.

        Made of its config with that value, as a value it lists would be, on its day; NULL selects IS NULL, named
        `=NULL`. One whose result can't be told apart from another check's (`_key_conflict`, e.g. a text "NULL" and
        NULL) has that error.
        """
        name = cast("tuple[str, int]", check.each_distinct)[0]
        origin = cast("CheckOrigin", check.origin)
        # A value of a type a filter takes: a DECIMAL's as a number where that keeps it, which a source compares with
        # its column (BigQuery doesn't a NUMERIC with text), else as its text (e.g. a UUID's), which DuckDB compares
        if isinstance(value, decimal.Decimal) and value.is_finite():
            if value == value.to_integral_value():
                value = int(value)
            elif decimal.Decimal(repr(float(value))) == value:
                value = float(value)
        if value is not None and not isinstance(value, str | bool | int | float | dt.date):
            value = str(value)
        segment_config = _with_value(configured_check(self.config, check), name, value)
        with fixed_time_zone(self.config.time_zone), fixed_run_day(check.run_day):
            segment = _create_check(
                self.config,
                self.database_provider,
                origin,
                segment_config,
                null_filter=name if value is None else None,
            )
        segment.number_as_text = check.number_as_text
        segment.staging_catalog, segment.fetched_names = check.staging_catalog, check.fetched_names
        segment.staged_parts, segment.keys_limit = check.staged_parts, check.keys_limit
        segment.staged_copies, segment.keys_error = check.staged_copies, check.keys_error
        key = (segment.name, segment.table, segment.check_column, segment.identifier, str(segment.result_date))
        if isinstance(value, str) and value == "*":
            # A filter of "*" names every value and selects none: its check is this error, not one of every row
            segment.each_error = (
                f"its identifier filter {name!r} (each) found the value '*', which names every value, not one: "
                "list the values, or set each: false"
            )
        elif (first := self._seen.get(key)) is not None and first[:2] == (origin.bundle, origin.index):
            segment.each_error = (
                f"two values of its identifier filter {name!r} (each), e.g. a text 'NULL' and NULL, would both be "
                f"named {segment.identifier!r}: their results couldn't be told apart"
            )
        elif conflict := _key_conflict(self._seen, origin, segment_config, segment):
            segment.each_error = conflict
        return segment

    def _stage_direct_copies(self, *, again: bool = False) -> None:  # noqa: C901, PLR0912
        """Without a database_accessor, stage the rows of a table whose source applies a check's filter otherwise.

        DuckDB pushes a check's filters into its scan of a table of an attached database, also through a view, whose
        extension may apply one otherwise than DuckDB (`SqlDialect.filter_at_source`), e.g. MySQL reads a backslash in a
        value as an escape. So the rows of such a table that the checks with such a filter select by their other
        filters are staged, all their columns, and those checks read them (`DataQualityCheck.staged_copies`), applying
        all their filters in DuckDB (https://github.com/ottogroup/koality/issues/713). An error of the SQL or the data
        is the error of the checks whose own rows fail with it (`_own_copy_errors`), or of all if that can't be told;
        rows that fail only together stay in copies apart (https://github.com/ottogroup/koality/issues/819); of a
        missing table, no rows are staged: the checks read the table as it is, and report its error. So too the rows of
        a table whose source computes a query otherwise (`SqlDialect.computes_scans`), for all its checks
        (https://github.com/ottogroup/koality/issues/891).

        `again`, after the checks of an `each` with `value: "*"` were made: only the rows of the checks without a copy
        yet (whose value's filter needs one), in copies of their own.
        """
        backend = self.backend
        if not again:
            self._missing_copies = set()
            for check in self.checks:
                check.staged_copies, check.fetch_error = {}, None
        copies = [
            (f"{position}{part}" if part else position, table, part_readers)
            for position, (table, (table_readers, _)) in enumerate(_inexact_readers(self.checks, backend).items())
            for part, part_readers in copy_parts(table_readers)
        ]
        for copy_index, table, part_readers in copies:
            index: int | str = copy_index
            readers = part_readers
            if again:
                readers = [c for c in readers if table not in c.staged_copies and c.fetch_error is None]
                if not readers or table in self._missing_copies:
                    continue
                index = f"{copy_index}_again"
            # Whether an error of the SQL was already attributed to some checks
            attributed = False
            # The further copies left to tell apart errors of the data
            left = _MOST_FETCHES_APART
            while readers:
                try:
                    staged = self._stage_copy(index, table, readers, backend)
                except (duckdb.Error, DatabaseError, ValueError) as e:
                    # An interruption isn't a failure to read the table as it is after: the run stops
                    if _is_interruption(e):
                        raise
                    # A missing table is its checks' own error; one of the SQL or the data is that of the checks reading
                    # the copy, which mustn't read the table with their filter pushed into its scan instead; another
                    # (e.g. a lost connection) stops the run (`_is_check_error`,
                    # https://github.com/ottogroup/koality/issues/767)
                    if _is_missing_table(e) or _is_missing_table(e.__cause__):
                        self._missing_copies.add(table)
                        break
                    if not (isinstance(e, ValueError) or _is_checks_own(e)):
                        self._stop(f"Failed to stage the rows of {table} for its checks' filters", e, readers)
                        break
                    error_text = self._rows_error_text(e)
                    log.warning("Could not stage the rows of %s for its checks' filters: %s", table, error_text)
                    # Of the checks it's caused by, if that can be told
                    # (https://github.com/ottogroup/koality/issues/799)
                    of_data = _data_error(e) is not None
                    errors: dict[int, str] = {}
                    copies: dict[int, str] = {}
                    if of_data or not attributed:
                        errors, copies, fetches = self._own_copy_errors(index, table, readers, backend, e, left)
                        left -= fetches
                        attributed = attributed or not of_data
                    if not errors and all(id(check) in copies for check in readers):
                        log.warning("The rows of %s its checks read can't be staged together: staged apart", table)
                        for check in readers:
                            check.staged_copies = {**check.staged_copies, table: copies[id(check)]}
                            if _reads_others_rows(check):
                                check.fetch_error = (
                                    f"the rows of {table} couldn't be staged for its filters: {error_text}"
                                )
                        break
                    # Before all the others' rows are staged together
                    for copy in set(copies.values()):
                        self.duckdb_client.sql(f"DROP TABLE IF EXISTS {copy}")
                    errors = errors or dict.fromkeys(map(id, readers), error_text)
                    for check in readers:
                        if id(check) in errors:
                            check.fetch_error = (
                                f"the rows of {table} couldn't be staged for its filters: {errors[id(check)]}"
                            )
                    readers = [check for check in readers if id(check) not in errors]
                else:
                    for check in readers:
                        check.staged_copies = {**check.staged_copies, table: staged}
                    break

    def _stage_copy(self, index: int | str, table: str, readers: list[DataQualityCheck], backend: Backend) -> str:
        """Stage the rows of `table` that `readers` read, and return the copy (at `index`, see `direct_copy_ref`)."""
        select = direct_copy_query(table, readers, _groups_of(table, readers), backend)
        if self._binding is not None:
            # Its columns without reading rows, see `find_missing_columns`
            select = f"SELECT * FROM ({select}\n) LIMIT 0"  # noqa: S608
        if self.verbose:
            log.debug("Staging the rows of %s, filtered again in DuckDB\nQuery:\n%s", table, format_sql(select))
        self._attach_staging_catalog()
        schema, staged = direct_copy_ref(self.staging_catalog, index, table)
        self.duckdb_client.sql(f"CREATE SCHEMA IF NOT EXISTS {quote_identifier(self.staging_catalog)}.{schema}")
        self.duckdb_client.sql(f"CREATE OR REPLACE TABLE {staged} AS {select}")
        backend.retype_copy(table, staged)
        return staged

    def _own_copy_errors(
        self,
        index: int | str,
        table: str,
        readers: list[DataQualityCheck],
        backend: Backend,
        error: BaseException,
        most: int,
    ) -> tuple[dict[int, str], dict[int, str], int]:
        """Return the error of each of `readers` (by its id) whose own rows of `table` fail to be staged.

        After staging the copy for all of them failed with `error`: one of the SQL is found by binding their queries
        (https://github.com/ottogroup/koality/issues/799), one of the data only by staging their rows, at most
        `most` times (see `_failing_apart`). None have one if that can't be told. Also return the copy of the
        rows of each of the others, if they were staged, and how many times.
        """
        units: dict[tuple[frozenset, frozenset], list[DataQualityCheck]] = {}
        for check in readers:
            key = (frozenset(_groups_of(table, [check])), frozenset(_required_columns(check).get(table, set())))
            units.setdefault(key, []).append(check)
        of_data = _data_error(error) is not None
        copies: dict[int, str] = {}
        fetches = 0

        def stage(checks: list[DataQualityCheck]) -> None:
            nonlocal fetches
            if of_data:
                fetches += 1
                copy = self._stage_copy(f"{index}_{fetches}", table, checks, backend)
                copies.update(dict.fromkeys(map(id, checks), copy))
            else:
                backend.bind(direct_copy_query(table, checks, _groups_of(table, checks), backend))

        msg = f"Failed to stage the rows of {table} for its checks' filters"
        try:
            found = self._failing_apart(list(units.values()), error, stage, msg, most if of_data else math.inf)
        except NotImplementedError:
            # A backend that can't bind a query without running it
            return {}, {}, 0
        errors = {id(check): self._rows_error_text(own_error) for checks, own_error in found for check in checks}
        return errors, copies, fetches

    def _mask_checks(self, results: list[dict]) -> None:
        """Mask `masked_values` in the errored checks' messages and diagnostics and in `results`' DIAGNOSTICS.

        Only an error, which may repeat a value from the data or the SQL; other messages would be garbled by a common
        value (e.g. a variable `data` in "No data in ...").
        """

        def masked(value: Any) -> Any:  # noqa: ANN401
            return _masked(value, self.masked_values)

        for check in self.checks:
            if check.status == "ERROR":
                if check.message:
                    check.message = mask_values(check.message, self.masked_values)
                if check.diagnostics is not None:
                    check.diagnostics = masked(check.diagnostics)
            elif check.diagnostics is not None:
                # A failed check's diagnostics may hold their own query's error
                check.diagnostics = _masked_errors(check.diagnostics, self.masked_values)
        for result in results:
            if (diagnostics := result.get("DIAGNOSTICS")) is not None:
                result["DIAGNOSTICS"] = (
                    masked(diagnostics)
                    if result.get("RESULT") == "ERROR"
                    else _masked_errors(diagnostics, self.masked_values)
                )

    def _log_fatal(self, msg: str, error: BaseException) -> None:
        """Log `msg` about `error`, which stops the run, with its traceback, masked_values masked.

        At debug level (`koality run -v`): the error raised for it says it, and a user's mistake such as a misspelled
        column doesn't need koality's traceback (https://github.com/ottogroup/koality/issues/655).
        """
        self._log_traceback(logging.DEBUG, msg, error)

    def _log_traceback(self, level: int, msg: str, error: BaseException) -> None:
        """Log `msg` about `error` at `level`, with its traceback, masked_values masked.

        With `exc_info`, unless that would repeat them (https://github.com/ottogroup/koality/issues/501): then as text,
        its messages' control characters escaped (https://github.com/ottogroup/koality/issues/739). A handler's
        formatter escapes `exc_info`'s (the CLI's: `koality.utils.EscapingFormatter`).
        """
        if self.masked_values:
            text = mask_values(escaped_traceback(error), self.masked_values).rstrip("\n")
            log.log(level, "%s\n%s", msg, text)
        else:
            log.log(level, msg, exc_info=error)

    def _log_debug(self, msg: str, error: BaseException) -> None:
        """Log `msg` about `error` at debug level, with its traceback, unless that may repeat masked_values."""
        if self.masked_values:
            log.debug("%s: %s", msg, self._error_text(error))
        else:
            log.debug(msg, exc_info=error)

    def _rows_error_text(self, error: BaseException) -> str:
        """Return the error of fetching or staging a check's rows, for its message: without the query's quote.

        On one line, with its line breaks escaped, as a value of the data it quotes may have some
        (https://github.com/ottogroup/koality/issues/791).
        """
        return escape_control(mask_values(without_query_context(error), self.masked_values))

    def _error_text(self, error: BaseException) -> str:
        """Return `error`'s text with `masked_values` masked, for the log: a query's error may repeat them.

        Its control characters escaped: it may quote the data (https://github.com/ottogroup/koality/issues/739).
        """
        return escaped_error(mask_values(str(error), self.masked_values))

    def _run_checks(self) -> list[dict]:
        """Run all instantiated checks against the in-memory data and return their results."""
        # The staged tables don't change while the checks run: each check's look-ups of its columns' types (before
        # its data-exists query and its own) describe each table once (https://github.com/ottogroup/koality/issues/892)
        with kept_types(self.duckdb_client):
            return self._run_each_check()

    def _run_each_check(self) -> list[dict]:
        """Run the checks as `_run_checks` does."""
        results = []
        for check_instance in tqdm(self.checks, desc="Executing checks", unit="check", **self._progress_options()):
            started = time.perf_counter()
            # From now on, we query the in-memory DB, so we don't need the accessor
            cache_key = self._get_dataset_cache_key(check_instance)
            errored = check_instance.fetch_error is not None or check_instance.each_error is not None
            if errored or check_instance.each_empty:
                # Its own error (e.g. of its `each`), or its `each`'s day without values, which isn't its data's
                # answer for another check of the same data (e.g. of a window, which has rows)
                try:
                    missing = check_instance.find_empty_table(self.duckdb_client)
                except DatabaseError as e:
                    self._note_missing_accessor(e, check_instance.table)
                    raise
            else:
                if cache_key not in self._data_existence_cache:
                    try:
                        self._data_existence_cache[cache_key] = check_instance.find_empty_table(self.duckdb_client)
                    except DatabaseError as e:
                        self._note_missing_accessor(e, check_instance.table)
                        raise
                    self._data_check_errors[cache_key] = check_instance.data_check_error
                else:
                    # Its filters' or column's error too, which its own query may not read
                    check_instance.data_check_error = self._data_check_errors.get(cache_key)
                missing = self._data_existence_cache[cache_key]
            # Each check's own: its missing_data decides what no rows give
            data_check_result = check_instance.missing_data_result(missing)

            if data_check_result:
                results.append(data_check_result)
            else:
                if self.verbose:
                    logged = time.perf_counter()
                    log.debug("Check: %s\nQuery:\n%s", check_instance, format_sql(check_instance.query))
                    # Formatting its query for the log isn't the check's time
                    started += time.perf_counter() - logged
                results.append(check_instance.check(self.duckdb_client))
            self.check_durations.append(time.perf_counter() - started)
        return results

    def _progress_options(self) -> dict[str, bool | None]:
        """Return tqdm's `disable` by `progress`: by default None, only on a terminal, not into a CI or scheduler log.

        Without `progress`, tqdm's own TQDM_DISABLE (e.g. 1) still turns it off (https://github.com/ottogroup/koality/issues/692).
        """
        if self.progress is not None:
            return {"disable": not self.progress}
        # Any value but an empty one, which tqdm would read as showing it anyway
        return {"disable": True if os.environ.get("TQDM_DISABLE") else None}

    def _aggregate_checks_msgs(self, msg_list: list[str]) -> list[str]:
        """Aggregate a list of (failure) check messages.

        If data tables to be checked do not contain any data (or do not exist), a specific failure
        will be created. As a larger number of such failures can be created (for
        different checks or for different shop IDs), we aggregate missing data
        failures, grouping them by table (and date) and joining all distinct shop
        IDs to a comma-separated list.

        Args:
            msg_list: A list of failure messages.

        Returns:
            A list of failure messages with aggregated missing data messages.

        """
        # Missing data messages (also of a missing table) to be aggregated; other messages to be left untouched
        grouped_data: dict[str, list[str]] = defaultdict(list)
        msgs_other = []
        for msg in msg_list:
            # A check's failure (`<identifier>: Metric ...`) isn't, whatever its identifier or extra_info
            match = None if ": Metric " in msg else _MISSING_DATA_MESSAGE.fullmatch(msg)
            if match:
                grouped_data[match[1]].append(match[2].strip())
            else:
                msgs_other.append(msg)

        msgs_no_data = [
            f"{subject} for: {self.aggregate_values(identifiers)}" for subject, identifiers in grouped_data.items()
        ]

        return msgs_no_data + msgs_other

    def _aggregate_result_dicts(self, result_dicts: list[dict]) -> list[dict]:
        """Aggregate a list of check result dicts.

        If data tables to be checked do not contain any data, a specific failure
        will be created. As a larger number of such failures can be created (for
        different checks or for different identifiers), we aggregate missing data
        failures, grouping them by table and date and joining all distinct identifiers
        to a comma-separated list.

        Args:
            result_dicts: A list of check result dicts.

        Returns:
            A list of check result dicts with aggregated missing data results.

        """
        # Other results to be left untouched
        result_other = [
            result for result in result_dicts if result["METRIC_NAME"] not in ("data_exists", "table_exists")
        ]

        # Missing data results to be aggregated (includes table_exists)
        result_no_data = [result for result in result_dicts if result["METRIC_NAME"] in ("data_exists", "table_exists")]

        # Group and aggregate messages
        if not result_no_data:
            return result_other

        # Get identifier column name from the first result
        identifier_column = self.checks[0].identifier_column if self.checks else "IDENTIFIER"

        grouped_data: dict[tuple, dict[str, Any]] = {}
        for result in result_no_data:
            # Missing data is a FAIL (without RESULT), or a WARN with missing_data: warn
            outcome = result.get("RESULT") or "FAIL"
            key = (result["DATE"], result["METRIC_NAME"], result["TABLE"], outcome)
            if key not in grouped_data:
                grouped_data[key] = {
                    "DATE": result["DATE"],
                    "METRIC_NAME": result["METRIC_NAME"],
                    "TABLE": result["TABLE"],
                    "RESULT": outcome,
                    "_identifier_values": [],
                }
            grouped_data[key]["_identifier_values"].append(result[identifier_column])

        result_no_data = [
            {
                "DATE": value["DATE"],
                "METRIC_NAME": value["METRIC_NAME"],
                "TABLE": value["TABLE"],
                identifier_column: self.aggregate_values(value["_identifier_values"]),
                "COLUMN": None,
                "VALUE": None,
                "LOWER_THRESHOLD": None,
                "UPPER_THRESHOLD": None,
                "RESULT": value["RESULT"],
            }
            for value in grouped_data.values()
        ]

        return result_no_data + result_other

    def get_failed_checks_msg(self) -> str:
        """Get an aggregated message for all failed checks.

        Uses the message attribute of all checks and aggregates it.

        Returns:
            Aggregated, sorted, newline separated messages of failed checks.

        """
        failed_checks_msgs = [check.message for check in self.checks if check.message]
        failed_checks_msgs = self._aggregate_checks_msgs(failed_checks_msgs)
        failed_checks_msgs.sort()

        return "\n".join(failed_checks_msgs)

    def load_to_database(self) -> None:
        """Append koality's DQM results to `result_table`.

        The backend of the attached database (`result_backend`: `result_accessor`'s, or `database_accessor`'s) writes
        them (see `koality.backends`): for DuckDB-attached databases, `result_table` is created if needed and resolved
        like a check's `table`; for BigQuery, it is written through BigQuery itself. A run with `keys_table` doesn't
        call this, but writes the results with its keys (`_persist`).
        """
        self._check_open()
        results = self._results_to_write()
        if results is None:
            return
        result_table, rows = results
        # The run's: keys_table's rows get the same INSERT_TIMESTAMP, so they can be joined to their results
        now = self.insert_timestamp or insert_timestamp()
        target = self.result_backend.write_results(result_table, rows, self._identifier_column(), now)
        self.written_insert_timestamp = now
        log.info("%d entries were persisted to %s", len(rows), target)

    def _results_to_write(self) -> tuple[str, list[dict]] | None:
        """Return `result_table` and the rows `load_to_database` appends to it, or None if there are none (logged)."""
        result_table = self.result_table
        if result_table is None:
            log.info("result_table is None. Results were not persisted.")
            return None
        if len(self.result_dicts) == 0:
            log.info("No entries in results from checks, so no results were persisted.")
            return None
        return result_table, self._aggregate_result_dicts(self.result_dicts)

    def _identifier_column(self) -> str:
        """Return the name of the identifier column, the same for all checks."""
        return self.checks[0].identifier_column if self.checks else "IDENTIFIER"

    def write_failing_keys(self) -> None:
        """Append the keys of the failed checks' failing rows to `keys_table`, a row each (see `keys_columns`).

        Those of the checks with `diagnostics.key_columns`, up to `keys_limit` each, collected when they ran
        (https://github.com/ottogroup/koality/issues/368). A run doesn't call this, but writes them with its results
        (`_persist`).
        """
        self._check_open()
        if self.keys_table is None:
            return
        rows = self._keys_to_write()
        if rows is None:
            return
        now = self.insert_timestamp or insert_timestamp()
        target = self.result_backend.write_keys(self.keys_table, rows, self._identifier_column(), now)
        self.written_insert_timestamp = now
        log.info("%d failing rows' keys were persisted to %s", len(rows), target)

    def _keys_to_write(self) -> Sequence[dict] | None:
        """Return the rows `write_failing_keys` appends to `keys_table`, or None if there are none, saying why.

        Made when read (`_KeysRows`) for a built-in backend, which writes them in batches; a list for a third party's
        backend (also a subclass of koality's), which may take them as a list, as before.
        """
        rows = _KeysRows(self.checks)
        if rows:
            return rows if type(self.result_backend).__module__.startswith("koality.") else list(rows)
        # A RowDiffCheck's keys are its join columns
        if not any(
            check.diagnostics_key_columns
            or (isinstance(check, RowDiffCheck) and check.diagnostics_sample_size is not None)
            for check in self.checks
        ):
            log.warning("keys_table is set, but no check has diagnostics.key_columns, so it gets no keys")
        else:
            log.info("No failing rows' keys, so none were written to %s", self.keys_table)
        return None

    def __call__(self) -> list[dict]:
        """Run the checks: the same as `run()`, which reads better; kept so that existing code keeps working."""
        return self.run()

    def _log_config_warnings(self) -> None:
        """Log what the config uses that is likely not meant (`Config.warnings`)."""
        for warning in self.config.warnings():
            log.warning("%s", escape_control(warning))

    def run(self, days: Sequence[dt.date] = ()) -> list[dict]:
        """Execute all checks, persist the results, write the log and send the config's alerts; return the results.

        The alerts go last, so that one interrupted (e.g. by a SIGTERM while a webhook answers slowly) doesn't lose the
        results (https://github.com/ottogroup/koality/issues/647); a run interrupted before them sends none.

        With `days` (`koality run --from/--to`), the checks run once per day, oldest first, the config moved to it
        (`day_configs`). A day's results and keys are persisted before the next day's checks run, so that the next
        days' adaptive thresholds read them; `checks` and `result_dicts` are all days', which one alert, report and
        `log_path` block cover. A day that stops with an error stops the run, the earlier days' results persisted
        (https://github.com/ottogroup/koality/issues/539).

        Examples:
            >>> with CheckExecutor(config) as executor:  # doctest: +SKIP
            ...     results = executor.run()

        Raises:
            DatabaseError: If a table's data can't be loaded, or the results can't be written (with the database's
                error as its cause). A check that fails or errors is a result (`FAIL`, `ERROR`), not an exception.
            KoalityError: If the executor is closed (`close()`), or the checks' settings don't work together (see
                `create_checks`).

        """
        # Not a clean run's state while it raises before its checks ran, as in `execute_checks`
        self.checks, self.result_dicts = [], []
        self.check_failed = self.check_errored = True
        self.check_warned = self.alert_failed = False
        self._check_open()
        self._log_config_warnings()
        # Also one set after creating the executor
        self._check_selection()
        if not any(bundle.checks for bundle in self.config.check_bundles):
            # Its run is green, which reads as "all checks passed" (https://github.com/ottogroup/koality/issues/635)
            log.warning("The configuration has no checks, so the run checks nothing")
        self._stopped_on = None
        self.run_error = None
        self.last_results = {}
        try:
            if days:
                self._execute_days(days)
            else:
                self.execute_checks()
        except (Exception, KeyboardInterrupt) as e:
            self._report_stopped_run(e)
            raise
        log.info("Ran %d checks", len(self.checks))
        if self.check_failed or self.check_warned:
            log.info(self.get_failed_checks_msg())

        # One INSERT_TIMESTAMP for the run's results and keys; each day's was set as it was written
        if not days:
            self.insert_timestamp = insert_timestamp()
        try:
            # The days' results were persisted as they ran
            self._persist_and_write_log(persist=not days)
        except (Exception, KeyboardInterrupt) as e:
            self.run_error = run_error_text(e)
            # The checks' alert still goes out, then the error's: the run fails
            # (https://github.com/ottogroup/koality/issues/217); an interruption isn't an error to alert about
            if not _is_interruption(e):
                self._send_checks_alerts()
                self._send_run_error_alerts(e, checks_ran=True)
            raise
        # After the results are persisted and log_path is written, so that an alert interrupted (e.g. by a SIGTERM
        # while waiting for a webhook) doesn't lose them (https://github.com/ottogroup/koality/issues/647)
        self._send_checks_alerts()

        return self.result_dicts

    def _note_missing_accessor(self, error: DatabaseError, table: str) -> None:
        """Add a note to `error` of reading `table` naming the attached databases, if it's missing from DuckDB's own.

        Without a database_accessor, a table without a catalog is read from the current database (DuckDB's own, unless
        database_setup has a `USE`), though database_setup may attach the one that has it (https://github.com/ottogroup/koality/issues/659).
        """
        if self.config.database_accessor or len(split_table_name(table)) > 1 or not _is_missing_table(error.__cause__):
            return
        try:
            ((current,),) = self.duckdb_client.execute("SELECT current_database()").fetchall()
            attached = [name for name in attached_databases(self.duckdb_client) if name != current]
        except duckdb.Error:
            return
        if attached:
            error.add_note(
                f"Without a database_accessor, the tables are read from the current database ({current}); attached "
                f"databases: {', '.join(attached)}. Set e.g. `database_accessor: {attached[0]}` to read the tables "
                "there.",
            )

    def _send_checks_alerts(self) -> None:
        """Send the config's alerts about the checks' results (`koality.alerts.send_alerts`), if `send_alerts`.

        A failure to send is logged: an alert never changes the run's result, one with `required` sets `alert_failed`.
        """
        if not self.send_alerts:
            return
        # Imported here: koality.alerts uses koality.report, which imports this module
        from koality.alerts import send_alerts  # noqa: PLC0415

        try:
            failed = send_alerts(self)
        except Exception as e:  # noqa: BLE001 - logged with its traceback
            self._log_traceback(logging.ERROR, "Could not send the alerts", e)
            failed = self._requires_alerts(self.config)
        self.alert_failed |= failed

    @staticmethod
    def _requires_alerts(config: Config) -> bool:
        """Return whether an alert of `config` has `required`."""
        # Imported here: koality.alerts uses koality.report, which imports this module
        from koality.alerts import destinations  # noqa: PLC0415

        return any(alert.required for alert, _ in destinations(config))

    def _report_stopped_run(self, error: BaseException) -> None:
        """Report `error`, which stopped the run, to `log_path` and the alerts.

        A day of `run(days)` after checks had results (`_stopped_on`): `run_error` for the report, a `log_path` block
        that says the run failed (or was interrupted) on that day, with their failures, then, unless interrupted, the
        checks' alert of their results and the error's. An error or interruption before any results as any such
        (`_report_run_error`).
        """
        if self._stopped_on is None or not self.result_dicts:
            self._report_run_error(error)
            return
        # First, so that the report says it also if an alert is interrupted
        self.run_error = run_error_text(error)
        if self.log_path:
            try:
                self._write_log_file(self.log_path, stopped=(error, self._stopped_on))
            except OSError:
                log.exception("Could not write the log file %s", self.log_path)
        if _is_interruption(error):
            # Not alerted, as any interruption
            return
        self._send_checks_alerts()
        self._send_run_error_alerts(error, stopped_on=self._stopped_on)

    def _execute_days(self, days: Sequence[dt.date]) -> None:
        """Execute the checks once per day of `days` and persist each day's results, for `run(days)`.

        If a day stops with an error, it is `_stopped_on`, and `checks` and `result_dicts` are those that had results:
        the earlier days', and the day's if writing them failed. `started_at` is the first day's start, and
        `duration_seconds` and `check_durations` are all days' (loading the data and running the checks, as a day's), so
        that the reports' run covers the range; `written_insert_timestamp` is the latest day's that wrote rows, and
        `check_insert_timestamps` each check's day's.
        """
        self._stopped_on = None
        plan = day_configs(self.config, days, self.selection)
        config = self.config
        checks_: list[DataQualityCheck] = []
        results: list[dict] = []
        started_at: dt.datetime | None = None
        duration = 0.0
        durations: list[float] = []
        written: dt.datetime | None = None
        timestamps: list[dt.datetime | None] = []
        # A table's columns' types don't change within the run: looked up once, not each day
        # (https://github.com/ottogroup/koality/issues/892)
        self._forget_types()
        self._types_kept = True
        try:
            for day, (day_config, run_day_) in zip(sorted(set(days)), plan, strict=True):
                self._stopped_on = day
                self.config = day_config
                try:
                    with fixed_run_day(run_day_):
                        self.execute_checks()
                finally:
                    started_at = started_at or self.started_at
                    duration += self.duration_seconds or 0.0
                checks_ += self.checks
                results += self.result_dicts
                durations += self.check_durations
                # With the checks, so that the lists stay alike, then the day's once written
                day_checks = len(self.checks)
                timestamps += [None] * day_checks
                self.insert_timestamp = insert_timestamp()
                try:
                    self._persist()
                finally:
                    written = self.written_insert_timestamp or written
                    timestamps[len(timestamps) - day_checks :] = [self.written_insert_timestamp] * day_checks
            self._stopped_on = None
        finally:
            self._types_kept = False
            self.config = config
            self.checks, self.result_dicts = checks_, results
            self.started_at, self.duration_seconds, self.check_durations = started_at, duration, durations
            self.written_insert_timestamp, self.check_insert_timestamps = written, timestamps
        self.check_errored = any(check.status == "ERROR" for check in self.checks)
        self.check_failed = self.check_errored or any(check.status == "FAIL" for check in self.checks)
        self.check_warned = any(check.status == "WARN" for check in self.checks)

    def _persist(self) -> None:
        """Append the results to `result_table` and the failing rows' keys to `keys_table`, if set.

        Both together (`Backend.write_run`): in one transaction where the backend can, so that a run whose keys can't be
        written leaves no results behind, which a run again would append a second time; elsewhere the keys first
        (https://github.com/ottogroup/koality/issues/679).
        """
        self._persist_results_and_keys()
        # After them, so that a change whose result couldn't be written isn't taken as the columns to compare with
        if self.schema_table is not None and (schema_rows := self._schema_rows()):
            now = self.insert_timestamp or insert_timestamp()
            try:
                target = self.result_backend.write_keys(self.schema_table, schema_rows, self._identifier_column(), now)
            except DatabaseError as e:
                # Logged, not raised: the results are written, and a run again would append them a second time; the
                # next run compares with the columns before, finding the change again
                log.error(  # noqa: TRY400 - the error, without its traceback
                    "Could not write the tables' columns to schema_table %s, so the next run compares with the "
                    "columns before: %s",
                    self.schema_table,
                    _masked(str(e), self.masked_values),
                )
            else:
                log.info("The columns of %d tables were persisted to %s", len(schema_rows), target)

    def _persist_results_and_keys(self) -> None:
        """Append the results and keys, for `_persist`."""
        if self.keys_table is None:
            if self.persist_results:
                self.load_to_database()
            return
        results = self._results_to_write() if self.persist_results else None
        keys = self._keys_to_write()
        if results is None and keys is None:
            return
        # The run's, both tables': the keys can be joined to their results
        now = self.insert_timestamp or insert_timestamp()
        results_target, keys_target = self.result_backend.write_run(
            results,
            None if keys is None else (self.keys_table, keys),
            self._identifier_column(),
            now,
        )
        self.written_insert_timestamp = now
        if keys is not None:
            log.info("%d failing rows' keys were persisted to %s", len(keys), keys_target)
        if results is not None:
            log.info("%d entries were persisted to %s", len(results[1]), results_target)

    def _persist_and_write_log(self, *, persist: bool = True) -> None:
        """Persist the results and keys, then write `log_path`: also if persisting fails, whose error is then raised.

        Written also then, so that an earlier run's file doesn't report its failures as this run's; if persisting was
        interrupted, its header says so, not the checks' result of a run that went through.
        """
        try:
            if persist:
                self._persist()
        except BaseException as e:
            if self.log_path:
                self._write_log(self.log_path, raises=False, stopped=(e, None) if _is_interruption(e) else None)
            raise
        if self.log_path:
            self._write_log(self.log_path)

    def _write_log(
        self,
        log_path: str,
        *,
        raises: bool = True,
        stopped: tuple[BaseException, dt.date | None] | None = None,
    ) -> None:
        """Write the run's block to `log_path` (`_write_log_file`), or raise a KoalityError that says it couldn't.

        A KoalityError, which the CLI reports without a traceback (https://github.com/ottogroup/koality/issues/556);
        only logged without `raises`, e.g. after persisting the results failed, whose error the run raises.
        """
        try:
            self._write_log_file(log_path, stopped=stopped)
        except OSError as e:
            msg = f"Could not write the log file '{log_path}'"
            if not raises:
                log.error("%s: %s", msg, e)  # noqa: TRY400 - the error, not this frame's traceback
                return
            raise KoalityError(msg) from e

    def _write_log_file(self, log_path: str, stopped: tuple[BaseException, dt.date | None] | None = None) -> None:
        """Write the run's block to `log_path`: a header line with its result, then the failure messages.

        Overwritten (`log_mode: overwrite`), the file holds the latest run's failures, and is removed after a run
        without, so that it never reports an earlier run's (https://github.com/ottogroup/koality/issues/198); appended
        (`log_mode: append`), every run adds its block. With `stopped`, the error that stopped a run of several days
        on a day, after the checks had results: the header says so (`_report_stopped_run`); with no day, an interruption
        while writing the results (`_persist_and_write_log`).
        """
        # As koality.report's check_records
        results = [
            (result.get("RESULT") or "FAIL")
            if result.get("METRIC_NAME") in ("data_exists", "table_exists")
            else result.get("RESULT", status)
            for status, result in zip((check.status for check in self.checks), self.result_dicts, strict=False)
        ]
        failed, errored, warned = results.count("FAIL"), results.count("ERROR"), results.count("WARN")
        failed_checks_msg = self.get_failed_checks_msg()
        path = Path(log_path)
        if not failed_checks_msg and self.config.defaults.log_mode == "overwrite" and stopped is None:
            if path.is_file():
                path.unlink(missing_ok=True)
                log.info("No failed checks, so the earlier run's log file %s was removed.", log_path)
            else:
                log.info("No failed checks, so no log file was written.")
            return
        status = "ERROR" if errored else "FAIL" if failed else "WARN" if warned else "PASS"
        counts = f"{len(results)} checks" + (f", {failed} failed, {errored} errored" if failed or errored else "")
        counts += f", {warned} warned" if warned else ""
        # Not splitlines(), which also splits a message at e.g. a \r or \u2028 in a value
        messages = failed_checks_msg.split("\n") if failed_checks_msg else []
        header = f"{status} ({counts})"
        if stopped is not None:
            error, day = stopped
            if not _is_interruption(error):
                # Without a day, as a run that went through: writing its results failed, which the run's log says
                if day is not None:
                    header = (
                        f"ERROR: the run failed with {type(error).__name__} on {day}, after {len(results)} checks had "
                        "results (see the run's log)"
                    )
            elif day is None:
                header = f"INTERRUPTED: the run was interrupted after {len(results)} checks had results, writing them"
            else:
                header = f"INTERRUPTED: the run was interrupted on {day}, after {len(results)} checks had results"
        lines = [_log_header(self.config, header), *messages]
        _write_log_block(self.config, log_path, "".join(f"{line}\n" for line in lines))
        log.info("DQM outputs were written to %s", log_path)
