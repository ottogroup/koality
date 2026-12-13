# Copyright (c) 2026 koality maintainers
"""`missing_data`: what filters that select no rows give (https://github.com/ottogroup/koality/issues/569)."""

import json
from pathlib import Path
from typing import Any

import duckdb
import pytest
from click.testing import CliRunner

from koality.cli import cli
from koality.exceptions import DatabaseError
from koality.executor import CheckExecutor
from koality.explain import explain, to_text
from koality.models import Config
from koality.report import check_records

pytestmark = pytest.mark.integration

DAY = "2024-01-09"
SETUP = (
    "CREATE TABLE jobs AS SELECT DATE '2024-01-09' AS run_date, i AS id, 'ok' AS status, "
    "IF(i = 0, NULL, i) AS duration FROM range(100) t(i)"
)


def _config(checks: list[dict[str, Any]], *, accessor: str = "", day: str = DAY, **defaults: object) -> Config:
    return Config.model_validate(
        {
            "name": "missing",
            "database_setup": SETUP,
            "database_accessor": accessor,
            "defaults": {
                "filters": {"partition_date": {"column": "run_date", "value": day, "type": "date"}},
                **defaults,
            },
            "check_bundles": [{"name": "jobs", "defaults": {"table": "jobs"}, "checks": checks}],
        },
    )


# The rows of failed jobs, of which there are none
FAILED = {"status": {"column": "status", "value": "failed"}}


def _run(config: Config) -> CheckExecutor:
    executor = CheckExecutor(config, send_alerts=False)
    executor.run()
    return executor


def test_missing_data_fails_by_default() -> None:
    """Without missing_data, no rows fail as data_exists, as before: the result has no RESULT of its own."""
    executor = _run(
        _config([{"check_type": "CountCheck", "check_column": "*", "upper_threshold": 0, "filters": FAILED}]),
    )

    assert executor.result_dicts == [
        {"DATE": DAY, "METRIC_NAME": "data_exists", "IDENTIFIER": "ALL", "TABLE": "jobs"},
    ]
    assert executor.check_failed
    assert [record["result"] for record in check_records(executor)] == ["FAIL"]


def test_pass_compares_a_count_of_no_rows_and_passes_a_check_without_a_value() -> None:
    """A count of no rows is 0, compared as any count; a NULL ratio of no rows has no value, so it passes."""
    checks = [
        # No failed jobs: passes
        {"check_type": "CountCheck", "check_column": "*", "upper_threshold": 0, "filters": FAILED},
        # At least one failed job: 0 fails
        {"check_type": "CountCheck", "check_column": "*", "lower_threshold": 1, "filters": FAILED},
        {"check_type": "NullRatioCheck", "check_column": "duration", "upper_threshold": 0, "filters": FAILED},
        {"check_type": "AverageCheck", "check_column": "duration", "lower_threshold": 5, "filters": FAILED},
        {"check_type": "AverageCheck", "check_column": "id", "monitor_only": True, "filters": FAILED},
        {
            "check_type": "CustomSqlCheck",
            "name": "failed_jobs",
            "sql": "SELECT COUNT(*) FROM {table} {where}",
            "upper_threshold": 0,
            "filters": FAILED,
        },
        # The rows that exist: as without missing_data
        {"check_type": "NullRatioCheck", "check_column": "duration", "upper_threshold": 0, "metric_name": "all_null"},
    ]

    executor = _run(_config(checks, missing_data="pass"))

    assert [(result["METRIC_NAME"], result["VALUE"], result["RESULT"]) for result in executor.result_dicts] == [
        ("row_count", 0.0, "SUCCESS"),
        ("row_count", 0.0, "FAIL"),
        ("duration_null_ratio", None, "SUCCESS"),
        ("duration_avg", None, "SUCCESS"),
        ("id_avg", None, "MONITOR_ONLY"),
        ("failed_jobs", 0.0, "SUCCESS"),
        ("all_null", 0.01, "FAIL"),
    ]
    assert [check.message is None for check in executor.checks] == [True, False, True, True, True, True, False]


def test_warn_is_a_data_exists_warning_that_does_not_fail_the_run(tmp_path: Path) -> None:
    """A WARN result of data_exists, in the report, result_table and log file; the run doesn't fail."""
    checks = [{"check_type": "NullRatioCheck", "check_column": "duration", "upper_threshold": 0, "filters": FAILED}]
    log_path = tmp_path / "dqm.log"

    executor = _run(_config(checks, missing_data="warn", result_table="dqm", log_path=str(log_path)))

    assert executor.result_dicts == [
        {"DATE": DAY, "METRIC_NAME": "data_exists", "IDENTIFIER": "ALL", "TABLE": "jobs", "RESULT": "WARN"},
    ]
    assert (executor.check_failed, executor.check_errored, executor.check_warned) == (False, False, True)
    (record,) = check_records(executor)
    assert (record["result"], record["message"]) == ("WARN", f"No data in jobs on {DAY} (warning) for: ALL")
    persisted = executor.duckdb_client.execute('SELECT METRIC_NAME, "TABLE", RESULT FROM dqm').fetchall()
    assert persisted == [("data_exists", "jobs", "WARN")]
    assert "WARN (1 checks, 1 warned)" in log_path.read_text()


def test_checks_of_the_same_data_each_get_their_own_outcome() -> None:
    """The data is looked up once per dataset, but each check's missing_data decides its result.

    A `pass` check first doesn't make the next `fail` check pass; failed and warned missing data of a table are
    separate result_table rows.
    """
    checks = [
        {"check_type": "AverageCheck", "check_column": "id", "upper_threshold": 1, "missing_data": "pass"},
        {"check_type": "AverageCheck", "check_column": "duration", "upper_threshold": 1},
        {"check_type": "NullRatioCheck", "check_column": "duration", "upper_threshold": 0, "missing_data": "warn"},
        {"check_type": "NullRatioCheck", "check_column": "id", "upper_threshold": 0, "missing_data": "warn"},
    ]
    executor = _run(_config(checks, result_table="dqm", day="2024-01-10"))

    assert [check.status for check in executor.checks] == ["SUCCESS", "FAIL", "WARN", "WARN"]
    assert executor.check_failed
    persisted = executor.duckdb_client.execute(
        'SELECT METRIC_NAME, IDENTIFIER, RESULT FROM dqm ORDER BY "RESULT"',
    ).fetchall()
    assert persisted == [("data_exists", "ALL", "FAIL"), ("id_avg", "ALL", "SUCCESS"), ("data_exists", "ALL", "WARN")]


def test_bundle_and_check_override_the_default() -> None:
    """missing_data propagates like severity: defaults, then a bundle's defaults, then the check."""
    config = Config.model_validate(
        {
            "name": "missing",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {"missing_data": "warn"},
            "check_bundles": [
                {
                    "name": "b",
                    "defaults": {"table": "t", "missing_data": "pass", "lower_threshold": 1},
                    "checks": [
                        {"check_type": "CountCheck", "check_column": "*"},
                        {"check_type": "CountCheck", "check_column": "x", "missing_data": "fail"},
                    ],
                },
                {
                    "name": "c",
                    "defaults": {"table": "t", "lower_threshold": 1},
                    "checks": [{"check_type": "CountCheck", "check_column": "*"}],
                },
            ],
        },
    )

    assert [check.missing_data for bundle in config.check_bundles for check in bundle.checks] == [
        "pass",
        "fail",
        "warn",
    ]
    with pytest.raises(ValueError, match="missing_data"):
        Config.model_validate({**config.model_dump(), "defaults": {"missing_data": "skip"}})


def test_warn_of_a_check_computed_at_the_source_fetches_no_rows(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With aggregate_at_source, missing data's WARN isn't a value that crossed its thresholds: no rows to diagnose."""
    path = tmp_path / "source.db"
    with duckdb.connect(str(path)) as source:
        source.execute(SETUP)
    config = _config(
        [
            {
                "check_type": "ValueSetCheck",
                "check_column": "status",
                "direction": "values_in_set",
                "value_set": ["ok"],
                "lower_threshold": 1,
                "filters": FAILED,
            },
        ],
        accessor="src",
        missing_data="warn",
        aggregate_at_source=True,
    ).model_copy(update={"database_setup": f"ATTACH '{path}' AS src"})

    def fetch_rows(*_: object) -> None:
        pytest.fail("rows fetched to diagnose missing data")

    monkeypatch.setattr(CheckExecutor, "_fetch_rows", fetch_rows)

    executor = _run(config)

    (result,) = executor.result_dicts
    assert "DIAGNOSTICS" not in result
    assert result["RESULT"] == "WARN"
    assert executor.checks[0].diagnostics is None


def test_a_missing_table_still_stops_the_run() -> None:
    """missing_data is about rows: a table that doesn't exist is an error, whatever it is."""
    config = _config(
        [{"check_type": "CountCheck", "check_column": "*", "table": "nope", "lower_threshold": 1}],
        missing_data="pass",
    )

    with pytest.raises(DatabaseError, match="nope"):
        _run(config)


@pytest.mark.parametrize(("missing_data", "exit_code"), [("fail", 1), ("warn", 0), ("pass", 0)])
def test_exit_code_of_missing_data(tmp_path: Path, missing_data: str, exit_code: int) -> None:
    """`koality run` exits with 1 for missing data that fails only."""
    config = _config(
        [{"check_type": "CountCheck", "check_column": "*", "upper_threshold": 0, "filters": FAILED}],
        missing_data=missing_data,
    )
    path = tmp_path / "config.json"
    path.write_text(json.dumps(config.model_dump(mode="json", exclude={"defaults": {"persist_results"}})))

    result = CliRunner().invoke(cli, ["run", "--config_path", str(path), "--no-alerts"])

    assert result.exit_code == exit_code, result.output


def test_explain_shows_missing_data() -> None:
    """`koality explain` shows a check's missing_data unless it's the default."""
    checks = [
        {"check_type": "CountCheck", "check_column": "*", "lower_threshold": 1},
        {"check_type": "CountCheck", "check_column": "id", "lower_threshold": 1, "missing_data": "warn"},
        {"check_type": "CountCheck", "check_column": "status", "lower_threshold": 1, "missing_data": "pass"},
    ]

    text = to_text(explain(_config(checks)))

    assert [check["missing_data"] for check in explain(_config(checks))["checks"]] == ["fail", "warn", "pass"]
    assert text.count("Missing data:") == 2
    assert "Missing data: warns (WARN) without failing the run" in text


@pytest.mark.parametrize(
    ("check", "rows", "expected"),
    [
        # No rows on the left: no match rate, which passes
        (
            {"check_type": "MatchRateCheck", "check_column": "k", "join_columns": ["k"], "lower_threshold": 0.9},
            (0, 3),
            (None, "SUCCESS"),
        ),
        # Rows on the left but none on the right: a match rate of 0, compared as usual
        (
            {"check_type": "MatchRateCheck", "check_column": "k", "join_columns": ["k"], "lower_threshold": 0.9},
            (3, 0),
            (0.0, "FAIL"),
        ),
        # A COUNT(*) of the right table differs from the left one's 0
        (
            {
                "check_type": "ReconciliationCheck",
                "name": "rows",
                "aggregate": "COUNT(*)",
                "difference": "absolute",
                "upper_threshold": 1,
            },
            (0, 3),
            (3.0, "FAIL"),
        ),
        # A relative difference from the left table's 0 is NULL, which fails as usual: the right table has rows
        (
            {"check_type": "ReconciliationCheck", "name": "rows", "aggregate": "COUNT(*)", "upper_threshold": 1},
            (0, 3),
            (None, "FAIL"),
        ),
        # Neither has rows: 0 against 0, or a NULL, which passes
        (
            {"check_type": "ReconciliationCheck", "name": "rows", "aggregate": "COUNT(*)", "upper_threshold": 1},
            (0, 0),
            (0.0, "SUCCESS"),
        ),
        (
            {"check_type": "ReconciliationCheck", "name": "amount", "aggregate": "SUM(k)", "upper_threshold": 1},
            (0, 0),
            (None, "SUCCESS"),
        ),
        # A SUM of no rows on the right is NULL, which fails as usual: the left has rows
        (
            {"check_type": "ReconciliationCheck", "name": "amount", "aggregate": "SUM(k)", "upper_threshold": 1},
            (3, 0),
            (None, "FAIL"),
        ),
        (
            {
                "check_type": "RowDiffCheck",
                "join_columns": ["k"],
                "compare_columns": ["v"],
                "count_missing": True,
                "upper_threshold": 0.1,
            },
            (0, 3),
            (1.0, "FAIL"),
        ),
    ],
)
def test_pass_of_a_two_table_check_with_an_empty_side(
    check: dict[str, Any],
    rows: tuple[int, int],
    expected: tuple[float | None, str],
) -> None:
    """Without rows on the left, the check runs if its value is defined, or passes; with rows on the left, as usual."""
    conn = duckdb.connect()
    for table, count in zip(("l", "r"), rows, strict=True):
        conn.execute(f"CREATE TABLE {table} AS SELECT i AS k, i AS v FROM range({count}) t(i)")  # noqa: S608
    config = Config.model_validate(
        {
            "name": "two",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {"missing_data": "pass"},
            "check_bundles": [{"name": "b", "checks": [{**check, "left_table": "l", "right_table": "r"}]}],
        },
    )

    (result,) = CheckExecutor(config, duckdb_client=conn, send_alerts=False).run()

    assert (result["VALUE"], result["RESULT"]) == expected


def test_pass_of_the_same_table_on_both_sides_tells_the_sides_apart() -> None:
    """A MatchRateCheck of one table's two days: no rows on the right day is a match rate of 0, not a missing left."""
    conn = duckdb.connect()
    conn.execute("CREATE TABLE t AS SELECT i AS k, DATE '2024-01-09' AS d FROM range(3) r(i)")
    check = {
        "check_type": "MatchRateCheck",
        "left_table": "t",
        "right_table": "t",
        "check_column": "k",
        "join_columns": ["k"],
        "lower_threshold": 0.9,
        "filters_left": {"d": {"column": "d", "value": "2024-01-09", "type": "date"}},
        "filters_right": {"d": {"column": "d", "value": "2024-01-10", "type": "date"}},
    }
    config = Config.model_validate(
        {
            "name": "same",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {"missing_data": "pass"},
            "check_bundles": [{"name": "b", "checks": [check]}],
        },
    )

    (result,) = CheckExecutor(config, duckdb_client=conn, send_alerts=False).run()

    assert (result["VALUE"], result["RESULT"]) == (0.0, "FAIL")


def test_pass_of_a_rel_count_change_compares_a_drop_to_no_rows() -> None:
    """A day without rows is a change of -100% from the days before, which a RelCountChangeCheck compares."""
    checks = [
        {
            "check_type": "RelCountChangeCheck",
            "check_column": "*",
            "rolling_days": 3,
            "lower_threshold": -0.5,
            "upper_threshold": 0.5,
        },
    ]
    conn = duckdb.connect()
    conn.execute(
        "CREATE TABLE jobs AS SELECT DATE '2024-01-09' - CAST(d AS INT) AS run_date FROM range(4) a(d), range(10)",
    )
    config = _config(checks, missing_data="pass", day="2024-01-10").model_copy(update={"database_setup": ""})

    (result,) = CheckExecutor(config, duckdb_client=conn, send_alerts=False).run()

    assert (result["VALUE"], result["RESULT"]) == (-1.0, "FAIL")


def test_warned_and_failed_missing_data_are_messages_of_their_own() -> None:
    """The failure messages group missing data per table and date, a warning's apart from a failure's."""
    shop = {"column": "status", "type": "identifier"}
    checks = [
        {
            "check_type": "CountCheck",
            "check_column": "*",
            "lower_threshold": 1,
            "filters": {"s": {**shop, "value": "a"}},
        },
        {
            "check_type": "CountCheck",
            "check_column": "*",
            "lower_threshold": 1,
            "missing_data": "warn",
            "filters": {"s": {**shop, "value": "b"}},
        },
    ]

    executor = _run(_config(checks))

    assert executor.get_failed_checks_msg().split("\n") == [
        f"No data in jobs on {DAY} (warning) for: status=b",
        f"No data in jobs on {DAY} for: status=a",
    ]
