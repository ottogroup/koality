# Copyright (c) 2026 koality maintainers
"""A failed check's diagnostics: what each check type reports, where it appears, and how it's configured."""

from pathlib import Path
from typing import Any

import duckdb
import pytest

from koality.checks import (
    AverageCheck,
    CountCheck,
    DuplicateCheck,
    IqrOutlierCheck,
    MaxCheck,
    MinCheck,
    NullRatioCheck,
    OccurrenceCheck,
    RangeRatioCheck,
    RegexMatchCheck,
    RollingValuesInSetCheck,
    ValueSetCheck,
)
from koality.exceptions import KoalityError
from koality.executor import CheckExecutor
from koality.models import Config

pytestmark = pytest.mark.integration

DAY = "2024-01-10"
DATE_FILTER = {"day": {"column": "d", "value": DAY, "type": "date"}}


@pytest.fixture
def conn() -> duckdb.DuckDBPyConnection:
    """Return `t`: 10 rows on DAY (and 1 row the day before), with offending values to find."""
    connection = duckdb.connect()
    connection.execute(
        """
        CREATE TABLE t AS SELECT * FROM (VALUES
            (DATE '2024-01-10', 'S1', 'open',   'A-1', 1,    10),
            (DATE '2024-01-10', 'S1', 'open',   'A-2', 1,    20),
            (DATE '2024-01-10', 'S1', 'lost',   'A-3', 2,    30),
            (DATE '2024-01-10', 'S1', 'lost',   'B-4', 2,    40),
            (DATE '2024-01-10', 'S2', 'gone',   'A-5', 3,    50),
            (DATE '2024-01-10', 'S2', NULL,     'A-6', NULL, 60),
            (DATE '2024-01-10', 'S2', 'open',   'A-7', NULL, 70),
            (DATE '2024-01-10', 'S2', 'open',   'A-8', 4,    80),
            (DATE '2024-01-10', 'S2', 'open',   'A-9', 5,    90),
            (DATE '2024-01-10', 'S1', 'open',   'A-0', NULL, 999),
            (DATE '2024-01-09', 'S1', 'stale',  'Z-1', 6,    1)
        ) v(d, shop, status, code, k, amount)
        """,
    )
    return connection


def _run(check: Any, conn: duckdb.DuckDBPyConnection) -> dict:  # noqa: ANN401
    result = check(conn)
    assert result["RESULT"] == "FAIL", result
    return result


def _check(cls: type, **kwargs: Any) -> Any:  # noqa: ANN401
    return cls(database_accessor="", database_provider=None, table="t", filters=DATE_FILTER, **kwargs)


@pytest.mark.parametrize(
    ("check", "description", "rows"),
    [
        (
            _check(
                ValueSetCheck,
                direction="values_in_set",
                check_column="status",
                value_set=["open"],
                lower_threshold=1,
            ),
            "Values not in the set",
            [("lost", 2), (None, 1), ("gone", 1)],
        ),
        (
            # The window includes the day before, and its 'stale'
            _check(RollingValuesInSetCheck, check_column="status", value_set=["open"], lower_threshold=1),
            "Values not in the set",
            [("lost", 2), (None, 1), ("gone", 1), ("stale", 1)],
        ),
        (
            _check(RegexMatchCheck, check_column="code", regex_to_match="^A-", lower_threshold=1),
            "Values not matching the pattern",
            [("B-4", 1)],
        ),
        (
            # A format names itself (https://github.com/ottogroup/koality/issues/542)
            _check(RegexMatchCheck, check_column="status", format="uuid", lower_threshold=1),
            "Values not matching the uuid format",
            [("open", 6), ("lost", 2), (None, 1), ("gone", 1)],
        ),
        (
            # NULLs count as duplicates, as in the check's value
            _check(DuplicateCheck, check_column="k", upper_threshold=0),
            "Repeated values",
            [(None, 3), (1, 2), (2, 2)],
        ),
        (
            _check(OccurrenceCheck, check_column="k", max_or_min="max", upper_threshold=1),
            "Values occurring too often",
            [(None, 3), (1, 2), (2, 2)],
        ),
        (
            _check(MaxCheck, check_column="amount", upper_threshold=75),
            "Values above the upper threshold",
            [(999, 1), (90, 1), (80, 1)],
        ),
        (
            _check(MinCheck, check_column="amount", lower_threshold=25),
            "Values below the lower threshold",
            [(10, 1), (20, 1)],
        ),
    ],
    ids=["values-in-set", "rolling-values-in-set", "regex", "regex-format", "duplicates", "occurrence", "max", "min"],
)
def test_a_failed_check_reports_the_offending_values(
    conn: duckdb.DuckDBPyConnection,
    check: Any,  # noqa: ANN401
    description: str,
    rows: list[tuple],
) -> None:
    """Each check type lists the values that made it fail, most relevant first, in the result and the message."""
    result = _run(check, conn)

    assert result["DIAGNOSTICS"] == {
        "description": description,
        "rows": [{"value": value, "count": count} for value, count in rows],
    }
    assert f" {description}: " in check.message


@pytest.mark.parametrize(
    ("check", "description", "rows"),
    [
        (
            # At most half may be 'open', but 6 of 10 are
            _check(
                ValueSetCheck,
                direction="values_in_set",
                check_column="status",
                value_set=["open"],
                upper_threshold=0.5,
            ),
            "Values in the set",
            [("open", 6)],
        ),
        (
            _check(RollingValuesInSetCheck, check_column="status", value_set=["open"], upper_threshold=0.5),
            "Values in the set",
            [("open", 6)],
        ),
        (
            _check(RegexMatchCheck, check_column="code", regex_to_match="^B-", upper_threshold=0),
            "Values matching the pattern",
            [("B-4", 1)],
        ),
        (
            _check(RangeRatioCheck, check_column="amount", min_value=900, max_value=1000, upper_threshold=0),
            "Values in the range",
            [(999, 1)],
        ),
    ],
    ids=["values-in-set", "rolling-values-in-set", "regex", "range-ratio"],
)
def test_a_ratio_above_its_upper_threshold_reports_the_values_counted(
    conn: duckdb.DuckDBPyConnection,
    check: Any,  # noqa: ANN401
    description: str,
    rows: list[tuple],
) -> None:
    """A share too high lists the values it counts, not the others (https://github.com/ottogroup/koality/issues/206)."""
    result = _run(check, conn)

    assert check.crossed == "upper"
    assert result["DIAGNOSTICS"] == {
        "description": description,
        "rows": [{"value": value, "count": count} for value, count in rows],
    }


def test_a_nan_value_crosses_no_threshold() -> None:
    """A NaN value fails without crossing either threshold, so `crossed` stays None."""
    conn = duckdb.connect()
    conn.execute("CREATE TABLE t AS SELECT DATE '2024-01-10' AS d, 'NaN'::DOUBLE AS x")
    check = _check(AverageCheck, check_column="x", lower_threshold=0, upper_threshold=1)

    _run(check, conn)

    assert check.crossed is None


def test_too_few_duplicates_have_no_diagnostics(conn: duckdb.DuckDBPyConnection) -> None:
    """No rows explain too few duplicates (the lower threshold crossed), so the repeated values aren't listed."""
    check = _check(DuplicateCheck, check_column="k", lower_threshold=100)

    result = _run(check, conn)

    assert (check.crossed, result.get("DIAGNOSTICS")) == ("lower", None)
    assert "Repeated values" not in check.message


def test_too_few_nulls_report_the_non_null_rows_per_identifier(conn: duckdb.DuckDBPyConnection) -> None:
    """A NullRatioCheck below its lower threshold lists the non-NULL rows per identifier."""
    check = NullRatioCheck(
        database_accessor="",
        database_provider=None,
        table="t",
        check_column="k",
        lower_threshold=0.5,
        filters={**DATE_FILTER, "shop": {"column": "shop", "type": "identifier"}},
    )

    result = _run(check, conn)

    assert result["DIAGNOSTICS"]["rows"] == [{"value": "S1", "count": 4}, {"value": "S2", "count": 3}]
    assert "Non-NULL rows per shop: 'S1' (4), 'S2' (3)." in check.message


def test_null_ratio_reports_the_null_rows_per_identifier(conn: duckdb.DuckDBPyConnection) -> None:
    """With an identifier filter naming a column but no value (all identifiers), NULLs are counted per identifier."""
    check = NullRatioCheck(
        database_accessor="",
        database_provider=None,
        table="t",
        check_column="k",
        upper_threshold=0,
        filters={**DATE_FILTER, "shop": {"column": "shop", "type": "identifier"}},
    )

    result = _run(check, conn)

    assert result["DIAGNOSTICS"]["rows"] == [{"value": "S2", "count": 2}, {"value": "S1", "count": 1}]
    assert "NULL rows per shop: 'S2' (2), 'S1' (1)." in check.message


def test_null_ratio_without_an_identifier_column_has_no_diagnostics(conn: duckdb.DuckDBPyConnection) -> None:
    """Without identifiers to break the NULLs down by, the ratio says it all: no extra query."""
    check = _check(NullRatioCheck, check_column="k", upper_threshold=0)

    result = _run(check, conn)

    assert "DIAGNOSTICS" not in result


def test_iqr_outlier_reports_the_days_values_outside_the_bounds() -> None:
    """The bounds come from the days before; the day's values outside them are listed."""
    conn = duckdb.connect()
    conn.execute(
        "CREATE TABLE t AS SELECT DATE '2024-01-01' + CAST(i AS INTEGER) AS d, IF(i = 10, 900, 100 + i % 3) AS v "
        "FROM range(11) r(i)",
    )
    check = IqrOutlierCheck(
        database_accessor="",
        database_provider=None,
        table="t",
        check_column="v",
        interval_days=10,
        how="both",
        iqr_factor=1.5,
        min_history=1,
        filters={"day": {"column": "d", "value": "2024-01-11", "type": "date"}},
    )

    result = _run(check, conn)

    assert result["DIAGNOSTICS"]["rows"] == [{"value": 900, "count": 1}]
    # The thresholds are still the computed ones, not taken from the diagnostics query's rows
    assert result["UPPER_THRESHOLD"] < 900


def test_sample_size_limits_the_values_and_a_check_can_turn_diagnostics_off(conn: duckdb.DuckDBPyConnection) -> None:
    """`sample_size` caps the listed values; `diagnostics: false` (or enabled: false) runs no extra query."""
    limited = _check(
        ValueSetCheck,
        direction="values_in_set",
        check_column="status",
        value_set=["open"],
        lower_threshold=1,
        diagnostics={"enabled": True, "sample_size": 1},
    )
    off = _check(
        ValueSetCheck,
        direction="values_in_set",
        check_column="status",
        value_set=["open"],
        lower_threshold=1,
        diagnostics=False,
    )

    assert _run(limited, conn)["DIAGNOSTICS"]["rows"] == [{"value": "lost", "count": 2}]
    assert "DIAGNOSTICS" not in _run(off, conn)
    assert "Values not in the set" not in off.message


@pytest.mark.parametrize("diagnostics", [{"sample_size": 0}, {"sample_size": -1}, {"sample_sise": 3}])
def test_invalid_diagnostics_are_rejected_in_python(diagnostics: dict) -> None:
    """Checks built in Python validate `diagnostics` as the config does, rather than listing nothing or erroring."""
    with pytest.raises(KoalityError, match="Invalid diagnostics"):
        _check(
            ValueSetCheck,
            direction="values_in_set",
            check_column="status",
            value_set=["open"],
            diagnostics=diagnostics,
        )


def test_a_passing_check_runs_no_diagnostics(conn: duckdb.DuckDBPyConnection) -> None:
    """Diagnostics only run when a check fails, so passing runs cost nothing extra."""
    check = _check(
        ValueSetCheck,
        direction="values_in_set",
        check_column="status",
        value_set=["open"],
        lower_threshold=0,
    )

    result = check(conn)

    assert result["RESULT"] == "SUCCESS"
    assert "DIAGNOSTICS" not in result


def test_a_rerun_check_drops_its_earlier_diagnostics(conn: duckdb.DuckDBPyConnection) -> None:
    """A check that failed and then passes doesn't report the earlier run's diagnostics."""
    check = _check(
        ValueSetCheck,
        direction="values_in_set",
        check_column="status",
        value_set=["open"],
        lower_threshold=1,
    )
    _run(check, conn)
    check.lower_threshold = 0

    assert "DIAGNOSTICS" not in check(conn)


def test_a_rerun_check_drops_its_earlier_message() -> None:
    """A check that failed on missing data, then passes, has no message.

    https://github.com/ottogroup/koality/issues/602
    """
    conn = duckdb.connect()
    conn.execute("CREATE TABLE t (d DATE)")
    check = _check(CountCheck, check_column="*", lower_threshold=1)
    check(conn)
    assert check.status == "FAIL"
    assert check.message
    conn.execute("INSERT INTO t VALUES (?::DATE)", [DAY])

    assert check(conn)["RESULT"] == "SUCCESS"
    assert check.message is None


def test_a_check_checked_again_drops_its_earlier_message(conn: duckdb.DuckDBPyConnection) -> None:
    """Also check() alone: a failure's message is gone once it passes (https://github.com/ottogroup/koality/issues/602)."""
    check = _check(CountCheck, check_column="*", lower_threshold=100)
    assert check.check(conn)["RESULT"] == "FAIL"
    assert check.message
    check.lower_threshold = 1

    assert check.check(conn)["RESULT"] == "SUCCESS"
    assert check.message is None


def test_a_float_value_is_shown_in_full() -> None:
    """A value just above a threshold isn't rounded to it in the failure message."""
    conn = duckdb.connect()
    conn.execute("CREATE TABLE t AS SELECT DATE '2024-01-10' AS d, 100.0001::DOUBLE AS v")
    check = _check(MaxCheck, check_column="v", upper_threshold=100)

    _run(check, conn)

    assert "Values above the upper threshold: 100.0001 (1)." in check.message


def test_an_errored_check_reports_its_query_and_error(conn: duckdb.DuckDBPyConnection) -> None:
    """For an error, the diagnostics hold the check's query (formatted) and the error."""
    check = _check(
        ValueSetCheck,
        direction="values_in_set",
        check_column="missing",
        value_set=["open"],
        lower_threshold=1,
    )

    result = check(conn)

    assert result["RESULT"] == "ERROR"
    assert result["DIAGNOSTICS"]["description"] == "The check's query failed"
    assert "missing" in result["DIAGNOSTICS"]["error"]
    assert result["DIAGNOSTICS"]["query"].startswith("SELECT\n")


def test_an_unfetched_source_query_s_error_shows_no_query() -> None:
    """Not the check's query of a staged result that wasn't staged (https://github.com/ottogroup/koality/issues/723)."""
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src; CREATE TABLE src.t AS SELECT DATE '2024-01-10' AS d")
    check = {
        "check_type": "FreshnessCheck",
        "unit": "hours",
        "table": "t",
        "check_column": "missing",
        "upper_threshold": 1,
        "filters": {"d": {"column": "d", "value": "2024-01-10", "type": "date"}},
    }
    config = {"name": "n", "database_setup": "", "database_accessor": "src", "defaults": {}}
    config = Config.model_validate({**config, "check_bundles": [{"name": "b", "checks": [check]}]})

    (result,) = CheckExecutor(config, duckdb_client=conn, send_alerts=False).run()

    assert result["RESULT"] == "ERROR"
    assert result["DIAGNOSTICS"].keys() == {"description", "error"}
    assert "couldn't be fetched" in result["DIAGNOSTICS"]["error"]


@pytest.mark.parametrize(
    ("query", "error"),
    [("SELECT nonsense FROM nowhere", "nowhere"), ("SELECT CAST(status AS INTEGER) AS value FROM t", "Conversion")],
    ids=["binding", "fetching"],
)
def test_a_failing_diagnostics_query_doesnt_stop_the_check(
    conn: duckdb.DuckDBPyConnection,
    monkeypatch: pytest.MonkeyPatch,
    query: str,
    error: str,
) -> None:
    """If the diagnostics query errors, the check still fails normally, with the error in its diagnostics."""
    check = _check(
        ValueSetCheck,
        direction="values_in_set",
        check_column="status",
        value_set=["open"],
        lower_threshold=1,
    )
    monkeypatch.setattr(check, "diagnostics_query", lambda: ("Values not in the set", query))

    result = _run(check, conn)

    assert result["DIAGNOSTICS"]["description"] == "Values not in the set"
    assert error in result["DIAGNOSTICS"]["error"]
    assert "Values not in the set" not in check.message


def test_diagnostics_run_on_the_staged_data_and_stay_out_of_the_result_table(tmp_path: Path) -> None:
    """Through a database_accessor, diagnostics query the fetched data, and result_table keeps its columns.

    The identifier column is fetched too, and `defaults.diagnostics` applies to every check.
    """
    source = tmp_path / "source.duckdb"
    with duckdb.connect(str(source)) as setup:
        setup.execute(
            "CREATE TABLE t AS SELECT DATE '2024-01-10' AS d, ['S1', 'S2'][i % 2 + 1] AS shop, "
            "IF(i < 3, NULL, i) AS k, IF(i < 4, 'lost', 'open') AS status FROM range(10) r(i)",
        )
    config = Config.model_validate(
        {
            "name": "staged",
            "database_setup": f"ATTACH '{source}' AS src (READ_ONLY)",
            "database_accessor": "src",
            "defaults": {
                "result_table": "memory.main.results",
                "diagnostics": {"sample_size": 5},
                "filters": {**DATE_FILTER, "shop": {"column": "shop", "value": "*", "type": "identifier"}},
            },
            "check_bundles": [
                {
                    "name": "b",
                    "defaults": {"table": "t"},
                    "checks": [
                        {"check_type": "NullRatioCheck", "check_column": "k", "upper_threshold": 0},
                        {
                            "check_type": "ValueSetCheck",
                            "direction": "values_in_set",
                            "check_column": "status",
                            "value_set": ["open"],
                            "lower_threshold": 0.5,
                        },
                    ],
                },
            ],
        },
    )
    executor = CheckExecutor(config)

    results = executor.run()

    assert results[0]["DIAGNOSTICS"]["rows"] == [{"value": "S1", "count": 2}, {"value": "S2", "count": 1}]
    assert results[1]["RESULT"] == "SUCCESS"
    columns = [name for (name, *_) in executor.duckdb_client.sql("DESCRIBE memory.main.results").fetchall()]
    assert "DIAGNOSTICS" not in columns
    assert "NULL rows per shop: 'S1' (2), 'S2' (1)." in executor.get_failed_checks_msg()


def test_diagnostics_that_find_nothing_are_left_out(conn: duckdb.DuckDBPyConnection) -> None:
    """A MaxCheck failing its lower threshold has no values above the upper one to list: no empty diagnostics."""
    check = _check(MaxCheck, check_column="amount", lower_threshold=5000, upper_threshold=10000)

    result = _run(check, conn)

    assert "DIAGNOSTICS" not in result


def test_occurrence_lists_only_the_values_beyond_its_modes_threshold(conn: duckdb.DuckDBPyConnection) -> None:
    """In `min` mode, the values occurring too rarely; values occurring too often don't make a `min` check fail."""
    check = _check(OccurrenceCheck, check_column="k", max_or_min="min", lower_threshold=2, upper_threshold=2)

    result = _run(check, conn)

    assert result["DIAGNOSTICS"] == {
        "description": "Values occurring too rarely",
        "rows": [{"value": 3, "count": 1}, {"value": 4, "count": 1}, {"value": 5, "count": 1}],
    }
