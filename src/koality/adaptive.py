# Copyright (c) 2026 koality maintainers
"""Adaptive thresholds: a check's thresholds from its own history in `result_table`.

A check with `adaptive_thresholds` (see `koality.models.AdaptiveThresholdsConfig`) learns its thresholds from the
values its earlier runs wrote to `result_table`, instead of rescanning the source's data as `IqrOutlierCheck` does:

```yaml
- check_type: NullRatioCheck
  check_column: email
  adaptive_thresholds:
    method: iqr        # iqr | zscore | pct_change
    window_days: 28
    min_history: 7     # warm-up: until then, only lower_threshold and upper_threshold apply
    # period: 7        # only the same weekday, for data with a weekly pattern
```

`CheckExecutor` reads the history of all such checks in one query before they run (`apply_adaptive_thresholds`), then
each check runs as usual, against the thresholds set from its history; they're in its result and `result_table`.
"""

import datetime as dt
import inspect
import logging
import math
import statistics
from collections import Counter
from collections.abc import Iterable
from decimal import ROUND_CEILING, ROUND_FLOOR, ROUND_HALF_EVEN, Decimal

from koality.backends import Backend
from koality.checks import (
    DataQualityCheck,
    DriftCheck,
    FreshnessCheck,
    MatchRateCheck,
    NullRatioCheck,
    RelCountChangeCheck,
)
from koality.exceptions import KoalityError
from koality.models import AdaptiveThresholdsConfig

log = logging.getLogger(__name__)

# Significant digits of a threshold from history, e.g. 0.0123457 rather than 0.012345678912
_SIGNIFICANT_DIGITS = 6
# Significant digits a computed bound is rounded to first if that moves it by floating-point error only
_EXACT_DIGITS = 12
# The units in the last place a bound's floating-point error is at most
_FLOAT_ERROR_ULPS = 16
# The decimals koality 1 rounded a check's value to before writing it to result_table
# (https://github.com/ottogroup/koality/issues/862)
_KOALITY_1_DECIMALS: dict[type[DataQualityCheck], int] = {
    NullRatioCheck: 3,
    MatchRateCheck: 3,
    RelCountChangeCheck: 3,
    FreshnessCheck: 3,
    DriftCheck: 4,
}
# What's left of a whole millisecond's microseconds: nothing, or in a SQL Server DATETIME, which keeps 1/300 seconds
_WHOLE_MILLISECONDS = frozenset({0, 333, 666, 667})


def adaptive_bounds(
    values: list[float],
    config: AdaptiveThresholdsConfig,
    rounding_error: float = 0.0,
) -> tuple[float, float]:
    """Return the lower and upper threshold that `config`'s method sets from the history `values` (two or more).

    Both lie `rounding_error` further out: how far the values may be from those that were measured, if they were
    rounded.

    Examples:
        >>> from koality.models import AdaptiveThresholdsConfig
        >>> adaptive_bounds([10, 12, 11, 13, 12], AdaptiveThresholdsConfig(method="iqr", min_history=2))
        (9.5, 13.5)
        >>> adaptive_bounds([100, 120], AdaptiveThresholdsConfig(method="pct_change", factor=0.1, min_history=2))
        (99.0, 121.0)
        >>> adaptive_bounds([0.002, 0.002], AdaptiveThresholdsConfig(min_history=2), rounding_error=0.0005)
        (0.0015, 0.0025)

    """
    factor = config.multiplier
    if config.method == "iqr":
        q1, _, q3 = statistics.quantiles(values, n=4, method="inclusive")
        lower, upper = q1 - factor * (q3 - q1), q3 + factor * (q3 - q1)
    elif config.method == "zscore":
        mean, deviation = statistics.fmean(values), statistics.stdev(values)
        lower, upper = mean - factor * deviation, mean + factor * deviation
    else:
        mean = statistics.fmean(values)
        lower, upper = mean - factor * abs(mean), mean + factor * abs(mean)
    lower, upper = lower - rounding_error, upper + rounding_error
    if config.how == "upper":
        lower = -math.inf
    elif config.how == "lower":
        upper = math.inf
    return _round(lower, ROUND_FLOOR, values), _round(upper, ROUND_CEILING, values)


def check_date(check: DataQualityCheck) -> dt.date:
    """Return the date a check runs for, which its result's DATE has: its date filter's value, or its `run_day`."""
    # A date filter without a value (e.g. `operator: "!="`) gives no date either
    if not check.date_filter or check.date_filter.get("value") is None:
        return check.run_day
    value = check.date_filter["value"]
    try:
        return dt.date.fromisoformat(str(value)[:10])
    except ValueError as e:
        msg = f"Adaptive thresholds need the date filter's value as a date, found {value!r}"
        raise KoalityError(msg) from e


def apply_adaptive_thresholds(checks: Iterable[DataQualityCheck], backend: Backend, result_table: str) -> None:
    """Set the thresholds of the checks with `adaptive_thresholds` from their history in `result_table`.

    A check's history are the values of its earlier results (same METRIC_NAME, TABLE, COLUMN and identifier) of the
    `window_days` days before its date (with `period`, of every `period`th day only), the last one per day, without
    errors (and, with `exclude_failed`, without the days whose last result failed or warned). With at least
    `min_history` values, its thresholds become those of `adaptive_bounds`, within its configured `lower_threshold`
    and `upper_threshold`; with fewer, they stay as configured. Values that koality 1 rounded widen them by the
    rounding (`_rounding_error`) until the last one has left the window.
    """
    checks = list(checks)
    adaptive = [check for check in checks if check.adaptive_thresholds is not None]
    if not adaptive:
        return
    # Checks with the same result key and date (e.g. two RegexMatchChecks of a column with different patterns) write
    # their values to the same history, which then mixes them: such a check keeps its configured thresholds
    keys = Counter((_key(check), check_date(check)) for check in checks)
    for check in [check for check in adaptive if keys[_key(check), check_date(check)] > 1]:
        log.warning(
            "%s: another check of the run has the same metric, table, column and identifier, so their history in "
            "result_table can't be told apart; only its configured thresholds apply",
            _describe(check),
        )
        adaptive.remove(check)
    if not adaptive:
        return
    windows = {id(check): _window(check) for check in adaptive}
    arguments = (
        result_table,
        # As `CheckExecutor.load_to_database` writes it
        checks[0].identifier_column,
        sorted({check.name for check in adaptive}),
        (min(start for start, _ in windows.values()), max(end for _, end in windows.values())),
    )
    # Only these checks' rows, not those of every table and identifier with the metric
    # (https://github.com/ottogroup/koality/issues/671); a third party's backend may not take them
    if _takes_result_keys(backend):
        rows = backend.read_results(*arguments, result_keys=list(dict.fromkeys(_key(check) for check in adaptive)))
    else:
        rows = backend.read_results(*arguments)
    excluding = any(
        check.adaptive_thresholds is not None and check.adaptive_thresholds.exclude_failed for check in adaptive
    )
    if rows and excluding and all(row.get("RESULT") is None for row in rows):
        log.warning(
            "%s doesn't read the history's RESULT, so exclude_failed can't leave failed days out",
            type(backend).__name__,
        )
    # The last value per check (metric, table, column, identifier) and day, e.g. of a run that was repeated
    latest: dict[tuple, dict[dt.date, tuple]] = {}
    for row in rows:
        value = row["VALUE"]
        if value is None or not math.isfinite(float(value)):
            continue
        key = (row["METRIC_NAME"], row["TABLE"], row["COLUMN"], row["IDENTIFIER"])
        date = _as_date(row["DATE"])
        inserted = row["INSERT_TIMESTAMP"]
        previous = latest.setdefault(key, {}).get(date)
        if previous is None or (inserted is not None and (previous[0] is None or inserted >= previous[0])):
            # A backend of a third party may not read RESULT
            latest[key][date] = (inserted, float(value), row.get("RESULT"))
    for check in adaptive:
        _apply(check, latest.get(_key(check), {}), windows[id(check)])


def _apply(check: DataQualityCheck, history: dict[dt.date, tuple], window: tuple[dt.date, dt.date]) -> None:
    config = check.adaptive_thresholds
    if config is None:
        return
    start, end = window
    # With exclude_failed, a day whose last result failed or warned (e.g. an anomaly) doesn't widen the thresholds
    # (https://github.com/ottogroup/koality/issues/558)
    excluded = ("FAIL", "WARN") if config.exclude_failed else ()
    # With period, only the days a multiple of it before the check's date (https://github.com/ottogroup/koality/issues/629)
    window_history = [
        (value, result, inserted)
        for date, (inserted, value, result) in sorted(history.items())
        if start <= date < end and (end - date).days % config.period == 0
    ]
    used = [(value, inserted) for value, result, inserted in window_history if result not in excluded]
    values = [value for value, _ in used]
    if len(values) < config.min_history <= len(window_history):
        # Not a warm-up: the left-out days took the history below min_history (one does if it's all the window's days)
        log.warning(
            "%s: %d of its %d values are of days that failed or warned, which exclude_failed leaves out; fewer than "
            "the %d its adaptive thresholds need are left, so only its configured thresholds apply",
            _describe(check),
            len(window_history) - len(values),
            len(window_history),
            config.min_history,
        )
        return
    if len(values) < config.min_history:
        log.info(
            "%s: %d of the %d values its adaptive thresholds need%s, so only its configured thresholds apply",
            _describe(check),
            len(values),
            config.min_history,
            f" (of every {config.period}th day before)" if config.period > 1 else "",
        )
        return
    learned_lower, learned_upper = adaptive_bounds(values, config)
    if max(check.lower_threshold, learned_lower) > min(check.upper_threshold, learned_upper):
        log.warning(
            "%s: the thresholds from its history (%s to %s) lie outside its configured ones, which apply",
            _describe(check),
            learned_lower,
            learned_upper,
        )
        return
    # Only now: thresholds that lie outside the configured ones don't touch them by being widened
    if rounding_error := _rounding_error(check, used):
        learned_lower, learned_upper = adaptive_bounds(values, config, rounding_error)
    # Within the configured thresholds, which stay hard limits
    check.lower_threshold = max(check.lower_threshold, learned_lower)
    check.upper_threshold = min(check.upper_threshold, learned_upper)
    log.debug(
        "%s: thresholds %s to %s from %d values",
        _describe(check),
        check.lower_threshold,
        check.upper_threshold,
        len(values),
    )


def _rounding_error(check: DataQualityCheck, history: Iterable[tuple[float, object]]) -> float:
    """Return how far the history's values (each with its INSERT_TIMESTAMP) may be from the measured ones.

    koality 1 rounded the values of `_KOALITY_1_DECIMALS`' checks before writing them, and compared a rounded value
    with the thresholds; koality 2 does neither. A value that koality 1 passes is at most half a unit of the last
    decimal outside the thresholds of its history, which are thus widened by that much, so that unchanged data doesn't
    fail (https://github.com/ottogroup/koality/issues/862). But only while the history has a value of koality 1, which
    isn't seen by the value alone (a ratio that is always 0.0 has the same history from both), but by its
    INSERT_TIMESTAMP: koality 1 wrote microseconds, koality 2 writes whole milliseconds (`executor.insert_timestamp`).
    """
    decimals = _KOALITY_1_DECIMALS.get(type(check))
    if decimals is None:
        return 0.0
    rounded = any(
        isinstance(inserted, dt.datetime)
        and inserted.microsecond % 1000 not in _WHOLE_MILLISECONDS
        # Also as a 32-bit float, which a table made by the user may have
        and math.isclose(round(value, decimals), value, rel_tol=1e-6)
        for value, inserted in history
    )
    return 0.5 * 10**-decimals if rounded else 0.0


def _takes_result_keys(backend: Backend) -> bool:
    """Return whether the backend's `read_results` takes `result_keys`, which a third party's may predate."""
    try:
        parameters = inspect.signature(backend.read_results).parameters.values()
    except (TypeError, ValueError):
        return False
    # Named: one taking **kwargs may pass them on to something that doesn't take it
    return any(
        parameter.name == "result_keys" and parameter.kind is not inspect.Parameter.POSITIONAL_ONLY
        for parameter in parameters
    )


def _window(check: DataQualityCheck) -> tuple[dt.date, dt.date]:
    """Return the first day of a check's history and the day after its last (the check's own date)."""
    config = check.adaptive_thresholds
    end = check_date(check)
    days = config.window_days if config is not None else 0
    # From 0001-01-01 at the earliest (https://github.com/ottogroup/koality/issues/699)
    return end - dt.timedelta(days=min(days, (end - dt.date.min).days)), end


def _key(check: DataQualityCheck) -> tuple:
    # As in the check's result: see `DataQualityCheck.check`
    return (check.name, check.table, check.check_column, check.identifier)


def _as_date(value: object) -> dt.date:
    if isinstance(value, dt.datetime):
        return value.date()
    if isinstance(value, dt.date):
        return value
    return dt.date.fromisoformat(str(value)[:10])


def _describe(check: DataQualityCheck) -> str:
    return f"{check.shown_identifier}: {check.name} on {check.table}"


def _round(value: float, rounding: str, values: Iterable[float] = ()) -> float:
    """Return `value` rounded to `_SIGNIFICANT_DIGITS` significant digits by `rounding` (outwards: floor or ceiling).

    Outwards, so rounding never excludes a value the bounds include; but not a bound's floating-point error, which
    would move it by a whole last digit, e.g. 0.10500000000000001 to 0.105001: a bound within a few units in the last
    place of a number of 12 significant digits is that number (https://github.com/ottogroup/koality/issues/646),
    unless that excludes one of the history's `values` the bound includes (e.g. a constant 0.30000000000000004).

    >>> _round(0.10500000000000001, ROUND_CEILING), _round(0.17999999999999997, ROUND_FLOOR)
    (0.105, 0.18)
    >>> _round(0.1050001, ROUND_CEILING), _round(-0.0350001, ROUND_FLOOR)
    (0.105001, -0.0350001)
    >>> _round(10000000.000001, ROUND_CEILING)
    10000100.0
    """
    if not math.isfinite(value) or value == 0:
        return value

    def significant(number: Decimal, digits: int, how: str) -> Decimal:
        return number.quantize(Decimal(1).scaleb(number.adjusted() - digits + 1), rounding=how)

    exact = Decimal(value)
    snapped = significant(exact, _EXACT_DIGITS, ROUND_HALF_EVEN)
    if abs(float(snapped) - value) <= _FLOAT_ERROR_ULPS * math.ulp(value):
        rounded = float(significant(snapped, _SIGNIFICANT_DIGITS, rounding))
        upper = rounding == ROUND_CEILING
        if not any(rounded < v <= value if upper else value <= v < rounded for v in values):
            return rounded
    return float(significant(exact, _SIGNIFICANT_DIGITS, rounding))
