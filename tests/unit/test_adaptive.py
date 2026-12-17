# Copyright (c) 2026 koality maintainers
"""Unit tests for adaptive thresholds' configuration and bounds (`koality.adaptive`)."""

import datetime as dt
import logging
import math

import duckdb
import pytest
from pydantic import ValidationError

from koality.adaptive import adaptive_bounds, apply_adaptive_thresholds, check_date
from koality.backends import DuckDBBackend
from koality.backends.base import result_key_conditions
from koality.checks import CountCheck, DataQualityCheck, DriftCheck, FreshnessCheck, NullRatioCheck, RelCountChangeCheck
from koality.models import AdaptiveThresholdsConfig

pytestmark = pytest.mark.unit

HISTORY = [96.0, 97.0, 98.0, 99.0, 100.0, 100.0, 101.0, 102.0, 103.0, 104.0]


@pytest.mark.parametrize(
    ("method", "factor", "expected"),
    [
        # Quartiles 98.25 and 101.75
        ("iqr", None, (93.0, 107.0)),
        ("iqr", 3.0, (87.75, 112.25)),
        # Mean 100, sample standard deviation 2.58199
        ("zscore", None, (92.254, 107.746)),
        ("zscore", 1.0, (97.418, 102.582)),
        ("pct_change", None, (50.0, 150.0)),
        ("pct_change", 0.1, (90.0, 110.0)),
    ],
)
def test_bounds_per_method(method: str, factor: float | None, expected: tuple[float, float]) -> None:
    """Each method's bounds from the history, with its default or a given factor."""
    config = AdaptiveThresholdsConfig.model_validate({"method": method, "factor": factor})

    assert adaptive_bounds(HISTORY, config) == pytest.approx(expected, abs=1e-3)


def test_how_keeps_the_other_side_open() -> None:
    """`how: upper` sets only the upper bound, `how: lower` only the lower one."""
    upper = AdaptiveThresholdsConfig(how="upper")
    lower = AdaptiveThresholdsConfig(how="lower")

    assert adaptive_bounds(HISTORY, upper) == (-math.inf, 107.0)
    assert adaptive_bounds(HISTORY, lower) == (93.0, math.inf)


def test_pct_change_of_a_negative_mean_keeps_lower_below_upper() -> None:
    """The change is relative to the mean's absolute value."""
    config = AdaptiveThresholdsConfig(method="pct_change", factor=0.1, min_history=2)

    assert adaptive_bounds([-100.0, -100.0], config) == (-110.0, -90.0)


def test_bounds_are_rounded_outwards_to_six_significant_digits() -> None:
    """A threshold reads 0.0123457 in results and messages, not 0.012345678912; rounding never narrows the bounds."""
    config = AdaptiveThresholdsConfig(method="pct_change", factor=0.5, min_history=2)

    lower, upper = adaptive_bounds([0.012345678912, 0.012345678912], config)

    assert (lower, upper) == (0.00617283, 0.0185186)


@pytest.mark.parametrize(
    ("values", "config", "expected"),
    [
        # Quartiles 0.0175 and 0.0525: -0.035 and 0.105, computed with an error in the 17th digit
        ([0.0, 0.01, 0.02, 0.03, 0.04, 0.05, 0.06, 0.07], {"method": "iqr"}, (-0.035, 0.105)),
        # A mean of 0.2 (0.20000000000000004) ± 10%
        ([0.1, 0.2, 0.3], {"method": "pct_change", "factor": 0.1}, (0.18, 0.22)),
    ],
)
def test_a_bound_s_floating_point_error_isn_t_rounded_outwards(
    values: list[float],
    config: dict,
    expected: tuple[float, float],
) -> None:
    """0.105, not 0.105001; 0.18, not 0.179999 (https://github.com/ottogroup/koality/issues/646)."""
    assert adaptive_bounds(values, AdaptiveThresholdsConfig(min_history=2, **config)) == expected


def test_a_bound_s_own_digits_are_still_rounded_outwards() -> None:
    """A bound beyond a number of 12 significant digits by more than floating-point error isn't that number.

    https://github.com/ottogroup/koality/issues/646
    """
    config = AdaptiveThresholdsConfig(method="pct_change", factor=0.000001, min_history=2)

    # A mean of 10000000.000001 ± 10.000000000001: 9999990.000001 and 10000010.000001
    assert adaptive_bounds([10000000.000001, 10000000.000001], config) == (9999990.0, 10000100.0)


@pytest.mark.parametrize("value", [1 / 3, 12345678.0, -2 / 3, 0.1 + 0.2, -(0.1 + 0.2)])
def test_a_constant_history_keeps_its_value_within_the_rounded_bounds(value: float) -> None:
    """The value a constant history repeats still passes, though its bounds are rounded."""
    lower, upper = adaptive_bounds([value] * 7, AdaptiveThresholdsConfig())

    assert lower <= value <= upper


def test_a_constant_history_gives_its_value_as_both_thresholds() -> None:
    """IQR and standard deviation of identical values are 0: any change fails (pct_change allows some)."""
    assert adaptive_bounds([0.0] * 7, AdaptiveThresholdsConfig()) == (0.0, 0.0)
    assert adaptive_bounds([5.0] * 7, AdaptiveThresholdsConfig(method="zscore")) == (5.0, 5.0)


def test_config_defaults_and_validation() -> None:
    """IQR over 28 days, 7 values needed; min_history can't exceed window_days, factor must be positive."""
    config = AdaptiveThresholdsConfig()
    assert (config.method, config.window_days, config.multiplier, config.how, config.min_history) == (
        "iqr",
        28,
        1.5,
        "both",
        7,
    )
    assert AdaptiveThresholdsConfig(window_days=5).min_history == 5
    assert AdaptiveThresholdsConfig.model_validate({"window_days": 5}).min_history == 5
    with pytest.raises(ValidationError, match="can't be more than window_days"):
        AdaptiveThresholdsConfig(window_days=5, min_history=6)
    with pytest.raises(ValidationError):
        AdaptiveThresholdsConfig(factor=0)
    with pytest.raises(ValidationError):
        AdaptiveThresholdsConfig.model_validate({"method": "mad"})
    with pytest.raises(ValidationError):
        AdaptiveThresholdsConfig.model_validate({"window": 7})


def test_period_validation_and_min_history_default() -> None:
    """min_history counts the window's days of the period: by default at most window_days // period.

    https://github.com/ottogroup/koality/issues/629
    """
    # 28 days of the period by default, so a missing day still leaves min_history's 7
    assert (AdaptiveThresholdsConfig(period=7).window_days, AdaptiveThresholdsConfig(period=7).min_history) == (196, 7)
    assert AdaptiveThresholdsConfig(period=7).model_dump(exclude_unset=True) == {"period": 7}
    assert AdaptiveThresholdsConfig(period=200).window_days == 3660
    assert AdaptiveThresholdsConfig(period=7, window_days=28).min_history == 4
    assert AdaptiveThresholdsConfig(period=7, window_days=56).min_history == 7
    assert AdaptiveThresholdsConfig(period=7, window_days=56).model_dump(exclude_unset=True) == {
        "period": 7,
        "window_days": 56,
    }
    assert AdaptiveThresholdsConfig(period=7, window_days=28, min_history=4).min_history == 4
    with pytest.raises(ValidationError, match="the 4 days of period 7 that window_days"):
        AdaptiveThresholdsConfig(period=7, window_days=28, min_history=5)
    with pytest.raises(ValidationError, match="fewer than two days of period 7"):
        AdaptiveThresholdsConfig(period=7, window_days=13)
    with pytest.raises(ValidationError, match="more than half of the longest window_days"):
        AdaptiveThresholdsConfig(period=2000)
    with pytest.raises(ValidationError):
        AdaptiveThresholdsConfig(period=0)


def test_a_min_history_from_window_days_stays_unset() -> None:
    """Defaults built in code merge key by key: their derived min_history doesn't pass on to another window_days."""
    config = AdaptiveThresholdsConfig(window_days=5)

    assert config.min_history == 5
    assert config.model_dump(exclude_unset=True) == {"window_days": 5}


def test_a_date_filter_without_a_value_gives_today() -> None:
    """A check whose date filter has no value (e.g. `!=` NULL) doesn't stop the run, as its result has no DATE."""
    check = NullRatioCheck(
        database_accessor="",
        database_provider=None,
        table="orders",
        check_column="x",
        filters={"d": {"column": "d", "type": "date", "operator": "!=", "value": None}},
    )

    before = dt.datetime.now(tz=dt.UTC).date()
    day = check_date(check)
    after = dt.datetime.now(tz=dt.UTC).date()

    # Either day, if the call crossed midnight UTC (https://github.com/ottogroup/koality/issues/382)
    assert day in {before, after}


class _History(DuckDBBackend):
    """A backend whose history is `rows` (see `Backend.read_results`), a day each before DAY."""

    def __init__(self, rows: list[dict]) -> None:
        self.rows = rows

    def read_results(self, *_: object) -> list[dict]:
        return self.rows


DAY = dt.date(2024, 1, 20)


def _rows(values: list[float], results: list[str | None]) -> list[dict]:
    rows = []
    for offset, (value, result) in enumerate(zip(values, results, strict=True), start=1):
        row = {
            "DATE": DAY - dt.timedelta(days=offset),
            "METRIC_NAME": "row_count",
            "TABLE": "orders",
            "COLUMN": "*",
            "IDENTIFIER": "ALL",
            "VALUE": value,
            "INSERT_TIMESTAMP": None,
        }
        if result is not None:
            row["RESULT"] = result
        rows.append(row)
    return rows


def _check(**adaptive: object) -> CountCheck:
    return CountCheck(
        database_accessor="",
        database_provider=None,
        table="orders",
        check_column="*",
        filters={"d": {"column": "d", "type": "date", "value": DAY.isoformat()}},
        adaptive_thresholds={"method": "zscore", "window_days": 14, "min_history": 5, **adaptive},
    )


@pytest.mark.parametrize("exclude_failed", [False, True])
def test_exclude_failed_leaves_out_failed_and_warned_days_only(*, exclude_failed: bool) -> None:
    """FAIL and WARN days are left out with exclude_failed; MONITOR_ONLY and SUCCESS days stay."""
    values = [*HISTORY[:6], 1000.0, 900.0, 5000.0]
    results = ["SUCCESS"] * 5 + ["MONITOR_ONLY", "FAIL", "WARN", "FAIL"]
    check = _check(exclude_failed=exclude_failed)

    apply_adaptive_thresholds([check], _History(_rows(values, results)), "results")

    kept = HISTORY[:6] if exclude_failed else values
    config = AdaptiveThresholdsConfig(method="zscore", min_history=2)
    assert (check.lower_threshold, check.upper_threshold) == adaptive_bounds(kept, config)


def test_left_out_days_below_min_history_warn(caplog: pytest.LogCaptureFixture) -> None:
    """Days left out that take the history below min_history aren't a silent warm-up."""
    check = _check(exclude_failed=True, min_history=5)
    rows = _rows([*HISTORY[:4], 1000.0], ["SUCCESS"] * 4 + ["FAIL"])

    with caplog.at_level(logging.INFO, logger="koality.adaptive"):
        apply_adaptive_thresholds([check], _History(rows), "results")

    assert (check.lower_threshold, check.upper_threshold) == (-math.inf, math.inf)
    assert "1 of its 5 values are of days that failed or warned" in caplog.text


def test_a_history_without_result_warns_that_nothing_is_left_out(caplog: pytest.LogCaptureFixture) -> None:
    """A third party's backend that doesn't read RESULT: every value counts, with a warning."""
    check = _check(exclude_failed=True)
    values = [*HISTORY[:6], 1000.0]

    apply_adaptive_thresholds([check], _History(_rows(values, [None] * 7)), "results")

    config = AdaptiveThresholdsConfig(method="zscore", min_history=2)
    assert (check.lower_threshold, check.upper_threshold) == adaptive_bounds(values, config)
    assert "doesn't read the history's RESULT" in caplog.text


class _KeyedHistory(_History):
    """A backend that takes `result_keys`, recording them."""

    def read_results(self, *_: object, result_keys: list | None = None) -> list[dict]:
        self.result_keys = result_keys
        return self.rows


def test_the_history_is_read_for_the_checks_keys() -> None:
    """A backend gets the checks' (metric, table, column, identifier) to read only their rows.

    https://github.com/ottogroup/koality/issues/671
    """
    check = _check()
    backend = _KeyedHistory(_rows(HISTORY, ["SUCCESS"] * len(HISTORY)))

    apply_adaptive_thresholds([check], backend, "results")

    assert backend.result_keys == [("row_count", "orders", "*", "ALL")]
    assert check.lower_threshold > -math.inf


def test_a_backend_without_result_keys_reads_every_key() -> None:
    """A third party's `read_results` that predates `result_keys` is called without them, as before."""
    check = _check()

    # `_History.read_results` takes positional arguments only
    apply_adaptive_thresholds([check], _History(_rows(HISTORY, ["SUCCESS"] * len(HISTORY))), "results")

    assert check.lower_threshold > -math.inf


def test_a_key_part_of_many_values_isnt_filtered() -> None:
    """Thousands of identifiers would make a query longer than a source takes: their rows are matched in Python."""
    keys = [("m", "orders", "*", f"shop={index}") for index in range(3)]
    columns = {"TABLE": "t", "COLUMN": "c", "IDENTIFIER": "i"}

    conditions = result_key_conditions(keys, columns, lambda value: f"'{value}'", max_values=2)

    assert conditions == " AND t IN ('orders') AND c IN ('*')"
    assert result_key_conditions([], columns, str) == " AND 1 = 0"
    assert result_key_conditions(None, columns, str) == ""


def test_a_backend_passing_on_its_keyword_arguments_gets_no_result_keys() -> None:
    """`**kwargs` may go on to something that doesn't take `result_keys`: only a named parameter gets them."""

    class _Forwarding(_History):
        def read_results(self, *_: object, **kwargs: object) -> list[dict]:
            assert not kwargs
            return self.rows

    check = _check()

    apply_adaptive_thresholds([check], _Forwarding(_rows(HISTORY, ["SUCCESS"] * len(HISTORY))), "results")

    assert check.lower_threshold > -math.inf


class _RecordingConnection:
    """A DuckDB connection recording the statements it executes."""

    def __init__(self, connection: duckdb.DuckDBPyConnection) -> None:
        self.connection = connection
        self.statements: list[str] = []

    def execute(self, sql: str, parameters: object = None) -> duckdb.DuckDBPyConnection:
        self.statements.append(sql)
        return self.connection.execute(sql, parameters)

    def __getattr__(self, name: str) -> object:
        return getattr(self.connection, name)


@pytest.mark.parametrize("catalog_type", ["duckdb", "mysql", "postgres"])
def test_a_history_key_with_a_backslash_isn_t_sent_to_a_source_reading_it_as_an_escape(
    catalog_type: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Its key part is selected by `koality.adaptive` instead (https://github.com/ottogroup/koality/issues/737).

    DuckDB would push the condition into the mysql or postgres extension's scan, which writes the backslash unescaped.
    """
    connection = duckdb.connect()
    connection.execute("ATTACH ':memory:' AS res")
    connection.execute(
        'CREATE TABLE res.results ("DATE" DATE, METRIC_NAME VARCHAR, "TABLE" VARCHAR, "COLUMN" VARCHAR, '
        'IDENTIFIER VARCHAR, "VALUE" DOUBLE, "RESULT" VARCHAR, INSERT_TIMESTAMP TIMESTAMP)',
    )
    connection.execute(
        "INSERT INTO res.results VALUES (DATE '2024-01-09', 'row_count', 'orders', '*', 'shop=A\\', 1, 'SUCCESS', "
        "TIMESTAMP '2024-01-10 00:00:00'), (DATE '2024-01-09', 'row_count', 'orders', '*', 'shop=B', 2, 'SUCCESS', "
        "TIMESTAMP '2024-01-10 00:00:00')",
    )
    backend = DuckDBBackend(connection, "res", None)
    monkeypatch.setattr(backend, "_database_of", lambda _table: (None, catalog_type))
    recording = _RecordingConnection(connection)
    backend.duckdb_client = recording  # ty: ignore[invalid-assignment]

    rows = backend.read_results(
        "results",
        "IDENTIFIER",
        ["row_count"],
        (dt.date(2024, 1, 1), dt.date(2024, 1, 10)),
        result_keys=[("row_count", "orders", "*", "shop=A\\")],
    )

    (read,) = [sql for sql in recording.statements if "METRIC_NAME" in sql]
    escapes = catalog_type != "duckdb"
    assert ('"IDENTIFIER" IN' not in read) is escapes
    assert '"TABLE" IN' in read
    # The other identifier's row too where its condition isn't sent
    assert sorted(row["IDENTIFIER"] for row in rows) == (["shop=A\\", "shop=B"] if escapes else ["shop=A\\"])


def test_period_keeps_the_days_a_multiple_of_it_before_the_check_s_date() -> None:
    """With period 7, only the same weekday counts: a weekly pattern's other days don't widen (or fail) thresholds.

    https://github.com/ottogroup/koality/issues/629
    """
    # Days 1 to 28 before DAY: 100 on each 7th (the same weekday), 10 on the others (e.g. weekends)
    values = [100.0 + offset if offset % 7 == 0 else 10.0 for offset in range(1, 29)]
    check = _check(method="iqr", window_days=28, period=7, min_history=4)

    apply_adaptive_thresholds([check], _History(_rows(values, ["SUCCESS"] * 28)), "results")

    expected = adaptive_bounds([107.0, 114.0, 121.0, 128.0], AdaptiveThresholdsConfig(min_history=2))
    assert (check.lower_threshold, check.upper_threshold) == expected


def test_period_s_min_history_counts_its_days_only(caplog: pytest.LogCaptureFixture) -> None:
    """Fewer of the period's days than min_history is a warm-up, however many other days have a value."""
    check = _check(window_days=28, period=7, min_history=4)
    # Days 1 to 20 before DAY: the 7th and 14th only of the period's
    rows = _rows(HISTORY * 2, ["SUCCESS"] * 20)

    with caplog.at_level(logging.INFO, logger="koality.adaptive"):
        apply_adaptive_thresholds([check], _History(rows), "results")

    assert (check.lower_threshold, check.upper_threshold) == (-math.inf, math.inf)
    assert "2 of the 4 values its adaptive thresholds need (of every 7th day before)" in caplog.text


# INSERT_TIMESTAMPs (naive UTC, as in result_table): koality 1's have microseconds, koality 2's whole milliseconds
KOALITY_1 = dt.datetime(2026, 1, 5, 6, 0, 0, 123456)  # noqa: DTZ001
KOALITY_2 = dt.datetime(2026, 3, 5, 6, 0, 0, 123000)  # noqa: DTZ001


def _learned(check: DataQualityCheck, history: list[tuple[float, dt.datetime]]) -> tuple[float, float]:
    """Return the thresholds `check` learns from `history`: a value and its INSERT_TIMESTAMP per day before DAY."""
    rows = [
        {
            "DATE": DAY - dt.timedelta(days=offset),
            "METRIC_NAME": check.name,
            "TABLE": check.table,
            "COLUMN": check.check_column,
            "IDENTIFIER": "ALL",
            "VALUE": value,
            "RESULT": "SUCCESS",
            "INSERT_TIMESTAMP": inserted,
        }
        for offset, (value, inserted) in enumerate(history, start=1)
    ]
    apply_adaptive_thresholds([check], _History(rows), "results")
    return check.lower_threshold, check.upper_threshold


def _common(**adaptive: object) -> dict:
    return {
        "database_accessor": "",
        "database_provider": None,
        "table": "orders",
        "check_column": "x",
        "filters": {"d": {"column": "d", "type": "date", "value": DAY.isoformat()}},
        "adaptive_thresholds": {"min_history": 5, **adaptive},
    }


@pytest.mark.parametrize(
    ("history", "expected"),
    [
        # Any ratio below 0.0005 passed, and still does
        ([(0.0, KOALITY_1)] * 7, (-0.0005, 0.0005)),
        ([(0.894, KOALITY_1)] * 7, (0.8935, 0.8945)),
        # Until the last of koality 1's values has left the window
        ([(0.0, KOALITY_2)] * 27 + [(0.0, KOALITY_1)], (-0.0005, 0.0005)),
        ([(0.0, KOALITY_2)] * 28 + [(0.0, KOALITY_1)], (0.0, 0.0)),
        # Only koality 2's: a column that never had a NULL fails with the first one
        ([(0.0, KOALITY_2)] * 7, (0.0, 0.0)),
        # koality 2's milliseconds in a SQL Server DATETIME, which keeps 1/300 seconds
        ([(0.0, KOALITY_2.replace(microsecond=us)) for us in (123333, 126666, 126667, 130000)] * 2, (0.0, 0.0)),
        # 0.893 as a 32-bit float
        ([(0.8930000066757202, KOALITY_1)] * 7, (0.8925, 0.893501)),
        # Not rounded, so not koality 1's
        ([(0.8939, KOALITY_1)] * 7, (0.8939, 0.8939)),
    ],
)
def test_koality_1_s_rounded_values_widen_the_thresholds(
    history: list[tuple[float, dt.datetime]],
    expected: tuple[float, float],
) -> None:
    """By half a unit of their last decimal (https://github.com/ottogroup/koality/issues/862)."""
    assert _learned(NullRatioCheck(**_common()), history) == expected


def test_widened_thresholds_don_t_touch_configured_ones_the_history_lies_outside_of() -> None:
    """The configured ones apply then, as without the widening: not 0.0005 to 0.0005, which fails 0 NULLs."""
    check = NullRatioCheck(upper_threshold=0.0005, **_common())

    assert _learned(check, [(0.001, KOALITY_1)] * 7) == (-math.inf, 0.0005)


@pytest.mark.parametrize("method", ["iqr", "zscore", "pct_change"])
def test_every_method_s_thresholds_are_widened_on_the_learned_side(method: str) -> None:
    """The side that isn't learned stays open."""
    history = [(0.0, KOALITY_1)] * 7

    assert _learned(NullRatioCheck(**_common(method=method)), history) == (-0.0005, 0.0005)
    assert _learned(NullRatioCheck(**_common(method=method, how="upper")), history) == (-math.inf, 0.0005)
    assert _learned(NullRatioCheck(**_common(method=method, how="lower")), history) == (-0.0005, math.inf)


def test_the_widening_is_that_of_the_check_s_decimals() -> None:
    """Koality 1 kept 4 decimals of a DriftCheck's value, 3 of others', and all of a CountCheck's."""
    history = [(1.0, KOALITY_1)] * 7

    assert _learned(DriftCheck(method="psi", reference_days=3, **_common()), history) == (0.99995, 1.00005)
    assert _learned(FreshnessCheck(unit="hours", **_common()), history) == (0.9995, 1.0005)
    assert _learned(RelCountChangeCheck(rolling_days=3, **_common()), history) == (0.9995, 1.0005)
    assert _learned(CountCheck(**_common()), history) == (1.0, 1.0)
