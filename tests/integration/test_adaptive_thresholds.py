# Copyright (c) 2026 koality maintainers
"""Adaptive thresholds: checks learn their thresholds from their own history in `result_table`."""

import datetime as dt
import logging
import math
from typing import Any

import duckdb
import pytest
from pydantic import ValidationError

from koality.adaptive import adaptive_bounds
from koality.backends import BigQueryBackend, DuckDBBackend
from koality.executor import CheckExecutor
from koality.models import AdaptiveThresholdsConfig, Config

pytestmark = pytest.mark.integration

DAY = dt.date(2024, 1, 20)
# Rows per day of the history (10 days before DAY), then DAY itself
DAILY_ROWS = [100, 104, 98, 101, 99, 103, 97, 102, 100, 96]
# INSERT_TIMESTAMPs before and after any run of the tests (naive UTC, as in result_table)
EARLIER = dt.datetime(2000, 1, 1)  # noqa: DTZ001
LATER = dt.datetime(2100, 1, 1)  # noqa: DTZ001


@pytest.fixture
def conn() -> duckdb.DuckDBPyConnection:
    """Return a database with `orders`: DAILY_ROWS rows on each of the 10 days before DAY, 300 rows on DAY."""
    connection = duckdb.connect(":memory:")
    connection.execute("CREATE TABLE orders (d DATE, shop VARCHAR)")
    for offset, rows in enumerate(DAILY_ROWS):
        day = DAY - dt.timedelta(days=len(DAILY_ROWS) - offset)
        connection.execute(f"INSERT INTO orders SELECT DATE '{day}', 'S1' FROM range({rows})")  # noqa: S608
    connection.execute(f"INSERT INTO orders SELECT DATE '{DAY}', 'S1' FROM range(300)")  # noqa: S608
    return connection


def _config(day: dt.date, adaptive: dict[str, Any] | None, **check: object) -> Config:
    return Config.model_validate(
        {
            "name": "adaptive",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {
                "result_table": "dqm_results",
                "filters": {"day": {"column": "d", "value": day.isoformat(), "type": "date"}},
            },
            "check_bundles": [
                {
                    "name": "orders",
                    "checks": [
                        {
                            "check_type": "CountCheck",
                            "table": "orders",
                            "check_column": "*",
                            **({"adaptive_thresholds": adaptive} if adaptive is not None else {}),
                            **check,
                        },
                    ],
                },
            ],
        },
    )


def _run(conn: duckdb.DuckDBPyConnection, day: dt.date, adaptive: dict[str, Any] | None, **check: object) -> dict:
    executor = CheckExecutor(_config(day, adaptive, **check), duckdb_client=conn, send_alerts=False)
    (result,) = executor.run()
    return result


def _history(conn: duckdb.DuckDBPyConnection, days: int) -> None:
    """Run the plain check (any count passes) for the `days` days before DAY, writing their results to dqm_results."""
    for offset in range(days, 0, -1):
        _run(conn, DAY - dt.timedelta(days=offset), None, lower_threshold=0)


def test_thresholds_from_history_fail_an_outlier(conn: duckdb.DuckDBPyConnection) -> None:
    """With enough history, the IQR of the earlier counts sets the thresholds: 300 rows fail, and they're persisted."""
    _history(conn, 10)

    result = _run(conn, DAY, {"method": "iqr", "window_days": 14})

    # Quartiles 98.25 and 101.75 of the 10 earlier counts, ± 1.5 times their difference
    assert (result["LOWER_THRESHOLD"], result["UPPER_THRESHOLD"]) == (93.0, 107.0)
    assert result["RESULT"] == "FAIL"
    persisted = conn.execute(
        "SELECT LOWER_THRESHOLD, UPPER_THRESHOLD, RESULT FROM dqm_results WHERE DATE = ?",
        [DAY],
    ).fetchall()
    assert persisted == [(93.0, 107.0, "FAIL")]


def test_a_value_within_the_learned_thresholds_passes(conn: duckdb.DuckDBPyConnection) -> None:
    """The day before DAY (96 rows) passes against the thresholds from the 9 days before it."""
    _history(conn, 10)

    result = _run(conn, DAY - dt.timedelta(days=1), {"method": "zscore", "window_days": 14})

    assert result["RESULT"] == "SUCCESS"
    assert result["LOWER_THRESHOLD"] < 96 < result["UPPER_THRESHOLD"]


def test_warm_up_keeps_the_configured_thresholds(conn: duckdb.DuckDBPyConnection) -> None:
    """With fewer values than min_history (here none: no result_table yet, then 3), the fixed thresholds apply."""
    first = _run(conn, DAY, {"min_history": 7}, upper_threshold=1000)
    assert (first["LOWER_THRESHOLD"], first["UPPER_THRESHOLD"], first["RESULT"]) == (-float("inf"), 1000, "SUCCESS")

    _history(conn, 3)
    second = _run(conn, DAY, {"min_history": 7}, upper_threshold=1000)
    assert (second["LOWER_THRESHOLD"], second["UPPER_THRESHOLD"]) == (-float("inf"), 1000)


def test_configured_thresholds_stay_hard_limits_and_how_picks_a_side(conn: duckdb.DuckDBPyConnection) -> None:
    """Thresholds from history lie within the configured ones; `how: upper` leaves the lower one as configured."""
    _history(conn, 10)

    result = _run(conn, DAY, {"how": "upper", "window_days": 14}, lower_threshold=50, upper_threshold=105)

    assert (result["LOWER_THRESHOLD"], result["UPPER_THRESHOLD"]) == (50, 105)


def test_thresholds_from_history_outside_the_configured_ones_leave_those(conn: duckdb.DuckDBPyConnection) -> None:
    """A history entirely below the configured lower threshold doesn't make the thresholds impossible to meet."""
    _history(conn, 10)

    result = _run(conn, DAY, {"window_days": 14}, lower_threshold=200)

    assert (result["LOWER_THRESHOLD"], result["UPPER_THRESHOLD"], result["RESULT"]) == (200, float("inf"), "SUCCESS")


def test_history_is_the_last_value_per_day_of_the_same_check_without_errors(conn: duckdb.DuckDBPyConnection) -> None:
    """A day's earlier run, errored results, other identifiers and days outside the window don't count."""
    _history(conn, 10)
    noise = [
        # An earlier run of a history day, replaced by the run after it
        (DAY - dt.timedelta(days=2), "row_count", "orders", "ALL", "*", 5000.0, "SUCCESS", EARLIER),
        (DAY - dt.timedelta(days=3), "row_count", "orders", "ALL", "*", 9000.0, "ERROR", LATER),
        (DAY - dt.timedelta(days=4), "row_count", "orders", "shop=S2", "*", 9000.0, "SUCCESS", LATER),
        (DAY - dt.timedelta(days=4), "row_count", "other", "ALL", "*", 9000.0, "SUCCESS", LATER),
        (DAY - dt.timedelta(days=30), "row_count", "orders", "ALL", "*", 9000.0, "SUCCESS", LATER),
        (DAY, "row_count", "orders", "ALL", "*", 9000.0, "SUCCESS", LATER),
    ]
    conn.executemany(
        'INSERT INTO dqm_results (DATE, METRIC_NAME, "TABLE", IDENTIFIER, "COLUMN", VALUE, RESULT, INSERT_TIMESTAMP) '
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        noise,
    )

    result = _run(conn, DAY, {"method": "iqr", "window_days": 14})

    assert (result["LOWER_THRESHOLD"], result["UPPER_THRESHOLD"]) == (93.0, 107.0)


@pytest.mark.parametrize("exclude_failed", [False, True])
def test_exclude_failed_leaves_the_days_that_failed_or_warned_out_of_the_history(
    conn: duckdb.DuckDBPyConnection,
    *,
    exclude_failed: bool,
) -> None:
    """An anomaly that failed (or warned) widens zscore thresholds until later anomalies pass, unless it's left out.

    A day without a value as far as min_history goes; a monitor-only result has crossed no threshold, so it stays
    (https://github.com/ottogroup/koality/issues/558).
    """
    _history(conn, 10)
    anomalies = [
        (DAY - dt.timedelta(days=2), 1000.0, "FAIL"),
        (DAY - dt.timedelta(days=3), 900.0, "WARN"),
        (DAY - dt.timedelta(days=4), 99.0, "MONITOR_ONLY"),
    ]
    conn.executemany(
        'INSERT INTO dqm_results (DATE, METRIC_NAME, "TABLE", IDENTIFIER, "COLUMN", VALUE, RESULT, INSERT_TIMESTAMP) '
        "VALUES (?, 'row_count', 'orders', 'ALL', '*', ?, ?, ?)",
        [(day, value, result, LATER) for day, value, result in anomalies],
    )
    adaptive = {"method": "zscore", "window_days": 14, "exclude_failed": exclude_failed}

    result = _run(conn, DAY, adaptive)

    # The 10 days' counts (DAY - 4 had 99 rows), but those of DAY - 2 and DAY - 3 replaced by the anomalies' values
    history = [*DAILY_ROWS[:6], 99, 900, 1000, DAILY_ROWS[9]]
    kept = [*DAILY_ROWS[:6], 99, DAILY_ROWS[9]] if exclude_failed else history
    expected = adaptive_bounds(kept, AdaptiveThresholdsConfig(method="zscore", min_history=2))
    assert (result["LOWER_THRESHOLD"], result["UPPER_THRESHOLD"]) == expected
    # 300 rows on DAY: three times the usual count passes against thresholds widened by the anomalies
    assert result["RESULT"] == ("FAIL" if exclude_failed else "SUCCESS")
    # Days left out count as missing towards min_history: 8 values are fewer than 9
    adaptive["min_history"] = 9
    warm_up = _run(conn, DAY, adaptive)
    assert (warm_up["LOWER_THRESHOLD"], warm_up["UPPER_THRESHOLD"]) == (
        (-math.inf, math.inf) if exclude_failed else expected
    )


def test_history_is_read_from_text_dates(conn: duckdb.DuckDBPyConnection) -> None:
    """A catalog without DATE or TIMESTAMP stores them as text, e.g. SQLite.

    https://github.com/ottogroup/koality/issues/545
    """
    _history(conn, 10)
    conn.execute('ALTER TABLE dqm_results ALTER "DATE" TYPE VARCHAR')
    conn.execute("ALTER TABLE dqm_results ALTER INSERT_TIMESTAMP TYPE VARCHAR")
    # Text that isn't a date, e.g. written by another tool: skipped
    conn.execute(
        """INSERT INTO dqm_results ("DATE", METRIC_NAME, VALUE, RESULT) VALUES ('yesterday', 'row_count', 1, 'OK')""",
    )
    backend = DuckDBBackend(conn, "", None)

    rows = backend.read_results("dqm_results", "IDENTIFIER", ["row_count"], (DAY - dt.timedelta(days=3), DAY))

    assert [(row["DATE"], type(row["INSERT_TIMESTAMP"])) for row in rows] == [
        (DAY - dt.timedelta(days=days), dt.datetime) for days in (3, 2, 1)
    ]
    assert _run(conn, DAY, {"method": "iqr", "window_days": 14})["RESULT"] == "FAIL"


def test_adaptive_thresholds_need_a_result_table() -> None:
    """Without result_table there's no history: a configuration error, not a silent warm-up forever."""
    config = _config(DAY, {}).model_dump(exclude={"defaults": {"persist_results"}})
    config["defaults"]["result_table"] = None

    with pytest.raises(ValidationError, match=r"set defaults\.result_table"):
        Config.model_validate(config)


def test_iqr_outlier_check_takes_none_but_a_default_skips_it() -> None:
    """IqrOutlierCheck computes its thresholds itself: set on it, adaptive_thresholds is an error; as a default, not."""
    iqr = {
        "check_type": "IqrOutlierCheck",
        "table": "orders",
        "check_column": "shop",
        "interval_days": 7,
        "how": "both",
    }
    base = {
        "name": "adaptive",
        "database_setup": "",
        "database_accessor": "",
        "defaults": {
            "result_table": "dqm_results",
            "filters": {"day": {"column": "d", "value": "2024-01-20", "type": "date"}},
        },
    }

    with pytest.raises(ValidationError, match="computes its thresholds itself"):
        Config.model_validate(
            {
                **base,
                "check_bundles": [
                    {"name": "b", "checks": [{**iqr, "iqr_factor": 1.5, "min_history": 1, "adaptive_thresholds": {}}]},
                ],
            },
        )
    config = Config.model_validate(
        {
            **base,
            "check_bundles": [
                {
                    "name": "b",
                    "defaults": {"adaptive_thresholds": {"method": "zscore"}},
                    "checks": [
                        {**iqr, "iqr_factor": 1.5, "min_history": 1},
                        {"check_type": "CountCheck", "table": "t", "check_column": "*"},
                    ],
                },
            ],
        },
    )
    iqr_check, count_check = config.check_bundles[0].checks
    assert iqr_check.adaptive_thresholds is None
    assert count_check.adaptive_thresholds is not None
    assert count_check.adaptive_thresholds.method == "zscore"


def test_checks_sharing_a_history_keep_their_configured_thresholds(
    conn: duckdb.DuckDBPyConnection,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Two checks of the same metric, table, column and identifier share their rows in result_table.

    Checks measuring the same value (here: once monitor_only) may; ones measuring different values under the same
    metric are rejected (https://github.com/ottogroup/koality/issues/240).
    """
    _history(conn, 10)
    adaptive = {"method": "iqr", "window_days": 14}
    config = _config(DAY, adaptive).model_dump(exclude={"defaults": {"persist_results"}})
    checks = config["check_bundles"][0]["checks"]
    # The same count, monitor_only: its result has the same key
    checks.append({**checks[0], "monitor_only": True})
    executor = CheckExecutor(Config.model_validate(config), duckdb_client=conn, send_alerts=False)

    with caplog.at_level(logging.WARNING, logger="koality.adaptive"):
        results = executor.run()

    assert [(result["LOWER_THRESHOLD"], result["UPPER_THRESHOLD"]) for result in results] == [
        (-math.inf, math.inf),
        (-math.inf, math.inf),
    ]
    assert "can't be told apart" in caplog.text


def test_a_checks_adaptive_thresholds_are_merged_with_the_defaults_key_by_key() -> None:
    """A check's `how` keeps the `method` and `window_days` of its defaults, as filters are merged."""
    config = _config(DAY, {"how": "upper"}).model_dump(exclude={"defaults": {"persist_results"}})
    config["defaults"]["adaptive_thresholds"] = {"method": "zscore", "window_days": 14, "min_history": 3}
    config["check_bundles"][0]["defaults"] = {"adaptive_thresholds": {"window_days": 21}}
    config["check_bundles"][0]["checks"][0]["adaptive_thresholds"] = {"how": "upper"}

    (check,) = Config.model_validate(config).check_bundles[0].checks

    assert check.adaptive_thresholds is not None
    assert check.adaptive_thresholds.model_dump() == {
        "method": "zscore",
        "window_days": 21,
        "period": 1,
        "factor": None,
        "how": "upper",
        "min_history": 3,
        "exclude_failed": False,
    }


def test_bigquery_reads_the_history_through_bigquery(monkeypatch: pytest.MonkeyPatch) -> None:
    """BigQuery's history query selects the identifier column as IDENTIFIER, with escaped literals."""
    queries: list[str] = []

    class _Rows:
        def fetchall(self) -> list[tuple]:
            return [(DAY, "row_count", "orders", "*", "ALL", 100.0, "SUCCESS", EARLIER)]

    def query(_backend: BigQueryBackend, sql: str) -> _Rows:
        queries.append(sql)
        return _Rows()

    monkeypatch.setattr(BigQueryBackend, "query", query)
    backend = BigQueryBackend(duckdb.connect(":memory:"), "bq", None)

    rows = backend.read_results("dqm.results", "SHOP_ID", ["row_count", "it's"], (DAY - dt.timedelta(days=7), DAY))

    (sql,) = queries
    assert sql.startswith("SELECT `DATE`, `METRIC_NAME`, `TABLE`, `COLUMN`, `SHOP_ID` AS IDENTIFIER, `VALUE`, ")
    assert "FROM `dqm.results` " in sql
    assert "`DATE` >= DATE '2024-01-13' AND `DATE` < DATE '2024-01-20'" in sql
    assert r"`METRIC_NAME` IN ('row_count', 'it\'s')" in sql
    assert "`TABLE`" not in sql.split("WHERE")[1]
    assert rows == [
        {
            "DATE": DAY,
            "METRIC_NAME": "row_count",
            "TABLE": "orders",
            "COLUMN": "*",
            "IDENTIFIER": "ALL",
            "VALUE": 100.0,
            "RESULT": "SUCCESS",
            "INSERT_TIMESTAMP": EARLIER,
        },
    ]


def test_bigquery_reads_the_history_of_the_checks_keys(monkeypatch: pytest.MonkeyPatch) -> None:
    """BigQuery's history query has the checks' tables, columns and identifiers as literals.

    https://github.com/ottogroup/koality/issues/671
    """
    queries: list[str] = []

    class _Rows:
        def fetchall(self) -> list[tuple]:
            return []

    def query(_backend: BigQueryBackend, sql: str) -> _Rows:
        queries.append(sql)
        return _Rows()

    monkeypatch.setattr(BigQueryBackend, "query", query)
    backend = BigQueryBackend(duckdb.connect(":memory:"), "bq", None)
    keys = [("row_count", "orders", "*", "shop=it's"), ("row_count", "orders", None, "shop=B")]

    backend.read_results("dqm.results", "META.SHOP", ["row_count"], (DAY, DAY), result_keys=keys)

    (sql,) = queries
    assert (
        "`METRIC_NAME` IN ('row_count') AND `TABLE` IN ('orders') AND (`COLUMN` IN ('*') OR `COLUMN` IS NULL) "
        r"AND `META_SHOP` IN ('shop=B', 'shop=it\'s') AND `RESULT` <> 'ERROR'"
    ) in sql


def test_the_history_of_other_tables_columns_and_identifiers_isnt_read(conn: duckdb.DuckDBPyConnection) -> None:
    """Only the rows of the run's adaptive checks are read, in SQL, not every identifier's of the metric.

    https://github.com/ottogroup/koality/issues/671
    """
    _history(conn, 10)
    # The same metric of other shops, another table and a column without a value (written as NULL)
    conn.execute(
        """
        INSERT INTO dqm_results ("DATE", METRIC_NAME, "TABLE", IDENTIFIER, "COLUMN", VALUE, RESULT, INSERT_TIMESTAMP)
        SELECT "DATE", METRIC_NAME, t, i, c, 1, RESULT, INSERT_TIMESTAMP
        FROM dqm_results,
            (VALUES ('orders', 'shop=S2', '*'), ('returns', 'ALL', '*'), ('orders', 'ALL', NULL)) k(t, i, c)
        """,
    )
    backend = DuckDBBackend(conn, "", None)
    dates = (DAY - dt.timedelta(days=10), DAY)

    everything = backend.read_results("dqm_results", "IDENTIFIER", ["row_count"], dates)
    own = backend.read_results(
        "dqm_results",
        "IDENTIFIER",
        ["row_count"],
        dates,
        result_keys=[("row_count", "orders", "*", "ALL")],
    )
    without_column = backend.read_results(
        "dqm_results",
        "IDENTIFIER",
        ["row_count"],
        dates,
        result_keys=[("row_count", "orders", None, "ALL")],
    )

    assert len(everything) == 40
    assert {(row["TABLE"], row["COLUMN"], row["IDENTIFIER"]) for row in own} == {("orders", "*", "ALL")}
    assert len(own) == 10
    assert {(row["TABLE"], row["COLUMN"], row["IDENTIFIER"]) for row in without_column} == {("orders", None, "ALL")}
    read: list[int] = []
    original = DuckDBBackend.read_results

    def counted(self: DuckDBBackend, *args: Any, result_keys: list | None = None) -> list[dict]:  # noqa: ANN401
        rows = original(self, *args, result_keys=result_keys)
        read.append(len(rows))
        return rows

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(DuckDBBackend, "read_results", counted)
        assert _run(conn, DAY, {"method": "iqr", "window_days": 14})["RESULT"] == "FAIL"
    assert read == [10]


@pytest.mark.parametrize(("period", "expected"), [(7, "SUCCESS"), (1, "FAIL")])
def test_period_compares_with_the_same_weekday_only(period: int, expected: str) -> None:
    """A weekly pattern: 10 to 12 rows on each 7th day, 100 on the others; with period 7, DAY's 11 rows are as usual.

    https://github.com/ottogroup/koality/issues/629
    """
    connection = duckdb.connect(":memory:")
    connection.execute("CREATE TABLE orders (d DATE, shop VARCHAR)")
    for offset in range(1, 22):
        rows = 9 + offset // 7 if offset % 7 == 0 else 100
        day = DAY - dt.timedelta(days=offset)
        connection.execute(f"INSERT INTO orders SELECT DATE '{day}', 'S1' FROM range({rows})")  # noqa: S608
    connection.execute(f"INSERT INTO orders SELECT DATE '{DAY}', 'S1' FROM range(11)")  # noqa: S608
    for offset in range(21, 0, -1):
        _run(connection, DAY - dt.timedelta(days=offset), None, lower_threshold=0)

    result = _run(connection, DAY, {"window_days": 21, "period": period, "min_history": 3})

    assert result["RESULT"] == expected
    if period == 7:
        # The quartiles of 10, 11 and 12 (10.5 and 11.5), ± 1.5 times their difference
        assert (result["LOWER_THRESHOLD"], result["UPPER_THRESHOLD"]) == (9.0, 13.0)
