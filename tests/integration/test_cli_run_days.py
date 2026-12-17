# Copyright (c) 2026 koality maintainers
"""`koality run --from/--to`: a range of days in one call (https://github.com/ottogroup/koality/issues/539)."""

import datetime as dt
import json
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any

import pytest
import yaml
from click.testing import CliRunner

from koality.cli import EXIT_CHECKS_FAILED, EXIT_ERROR, EXIT_INTERRUPTED, EXIT_OK, cli
from koality.exceptions import DatabaseError
from koality.executor import CheckExecutor
from koality.models import Config
from koality.report import render
from koality.utils import today

pytestmark = pytest.mark.integration

# 10 orders a day from 2024-01-01 to 2024-01-05, then 100 on 2024-01-06
SETUP = """
CREATE TABLE orders AS
SELECT DATE '2024-01-01' + CAST(day AS INTEGER) AS d, i AS id
FROM range(6) days(day), range(100) ids(i)
WHERE day = 5 OR i < 10;
"""


def _config(
    tmp_path: Path,
    checks: list[dict[str, Any]],
    date_value: str | None = "yesterday",
    **defaults: Any,  # noqa: ANN401
) -> Path:
    """Write a config of `checks` of orders, by default with a global date filter of `date_value`."""
    filters = {} if date_value is None else {"day": {"column": "d", "value": date_value, "type": "date"}}
    path = tmp_path / "checks.yaml"
    path.write_text(
        yaml.safe_dump(
            {
                "name": "days",
                "database_setup": SETUP,
                "database_accessor": "",
                "defaults": {
                    "result_table": "results",
                    "filters": filters,
                    **defaults,
                },
                "check_bundles": [{"name": "orders", "defaults": {"table": "orders"}, "checks": checks}],
            },
        ),
    )
    return path


COUNT = {"check_type": "CountCheck", "check_column": "*", "lower_threshold": 1, "upper_threshold": 50}


def _run(config_path: Path, *args: str) -> tuple[int, Any]:
    result = CliRunner().invoke(cli, ["run", "--config_path", str(config_path), "--format", "json", *args])
    if result.exit_code == EXIT_ERROR:
        return result.exit_code, result.output
    return result.exit_code, json.loads(result.stdout)


@pytest.mark.parametrize("date_value", ["yesterday", "2024-01-10", "today-3"])
def test_a_run_per_day(tmp_path: Path, date_value: str) -> None:
    """Each day is checked, oldest first, also from a fixed date filter; the exit code is the worst day's."""
    exit_code, report = _run(_config(tmp_path, [COUNT], date_value), "--from", "2024-01-04", "--to", "2024-01-06")
    assert exit_code == EXIT_CHECKS_FAILED  # 100 orders on the last day
    assert [(check["date"], check["value"], check["result"]) for check in report["checks"]] == [
        ("2024-01-04", 10.0, "SUCCESS"),
        ("2024-01-05", 10.0, "SUCCESS"),
        ("2024-01-06", 100.0, "FAIL"),
    ]
    assert report["summary"]["checks"] == 3


def test_the_days_adaptive_thresholds_read_the_earlier_days(tmp_path: Path) -> None:
    """A day's results are written before the next day runs, so its adaptive thresholds read them."""
    adaptive = {**COUNT, "upper_threshold": 1000, "adaptive_thresholds": {"method": "pct_change", "min_history": 3}}
    exit_code, report = _run(_config(tmp_path, [adaptive]), "--from", "2024-01-01", "--to", "2024-01-06")
    assert exit_code == EXIT_CHECKS_FAILED
    results = [(check["date"], check["upper_threshold"], check["result"]) for check in report["checks"]]
    # Without history the fixed threshold, from the fourth day the earlier days' mean +50%
    assert results == [
        ("2024-01-01", 1000.0, "SUCCESS"),
        ("2024-01-02", 1000.0, "SUCCESS"),
        ("2024-01-03", 1000.0, "SUCCESS"),
        ("2024-01-04", 15.0, "SUCCESS"),
        ("2024-01-05", 15.0, "SUCCESS"),
        ("2024-01-06", 15.0, "FAIL"),
    ]


def test_relative_dates_keep_their_distance(tmp_path: Path) -> None:
    """A relative date of another filter moves with the date filter: its rows of the day before, too."""
    checks = [
        {
            **COUNT,
            "metric_name": "two_days",
            "filters": {
                "day": {"operator": "<="},
                "since": {"column": "d", "value": "today-2", "operator": ">=", "parse_as_date": True},
            },
        },
    ]
    _, report = _run(_config(tmp_path, checks), "--from", "2024-01-02", "--to", "2024-01-03")
    # today-2 is the day before yesterday, the date filter's day
    assert [(check["date"], check["value"]) for check in report["checks"]] == [
        ("2024-01-02", 20.0),
        ("2024-01-03", 20.0),
    ]


def test_one_log_block(tmp_path: Path) -> None:
    """log_path has one block of all days."""
    log_path = tmp_path / "koality.log"
    config_path = _config(tmp_path, [COUNT], log_path=str(log_path))
    exit_code, _ = _run(config_path, "--from", "2024-01-05", "--to", "2024-01-06")
    assert exit_code == EXIT_CHECKS_FAILED
    lines = log_path.read_text().splitlines()
    assert lines[0].endswith('koality "days": FAIL (2 checks, 1 failed, 0 errored)')
    assert len(lines) == 2
    assert "failed on 2024-01-06" in lines[1]


def test_relative_range(tmp_path: Path) -> None:
    """--from and --to take relative dates, of today."""
    today = dt.datetime.now(tz=dt.UTC).date()
    exit_code, report = _run(_config(tmp_path, [COUNT]), "--from", "today-2", "--to", "today-1")
    assert exit_code == EXIT_CHECKS_FAILED  # no data
    assert [check["date"] for check in report["checks"]] == [
        str(today - dt.timedelta(days=2)),
        str(today - dt.timedelta(days=1)),
    ]


DAY = {"day": {"column": "d", "value": "yesterday", "type": "date"}}
SCHEMA = {"check_type": "SchemaCheck", "expected": {"id": "BIGINT"}, "upper_threshold": 0}


@pytest.mark.parametrize(
    ("checks", "args", "error"),
    [
        (
            [COUNT, {**COUNT, "metric_name": "earlier", "filters": {"day": {"value": "yesterday-1"}}}],
            ["--from", "2024-01-02", "--to", "2024-01-03"],
            "the checks' date filter, which must be on one day, but it's on several",
        ),
        (
            [{**COUNT, "filters": DAY}, SCHEMA],
            ["--from", "2024-01-02", "--to", "2024-01-03"],
            "bundle 'orders', check 1 (SchemaCheck) has no date filter with a value",
        ),
        ([COUNT], ["--to", "2024-01-03"], "--from and --to go together"),
        ([COUNT], ["--from", "2024-01-02", "--to", "2024-01-01"], "--from (2024-01-02) is after --to (2024-01-01)"),
        ([COUNT], ["--from", "2024-01-02", "--to", "someday"], "--from and --to take a date"),
        # Out of the range of dates, not an OverflowError's traceback (https://github.com/ottogroup/koality/issues/685)
        (
            [COUNT],
            ["--from", "today-20240105", "--to", "today"],
            (
                "--from and --to take a date, e.g. 2024-01-31 or yesterday-7: "
                "'today-20240105' is out of the range of dates"
            ),
        ),
        (
            [COUNT],
            ["--from", "9999-12-30", "--to", "9999-12-31"],
            "to 9999-12-31, which takes it or a date of its checks out of the range of dates (years 1 to 9999)",
        ),
    ],
)
def test_errors(tmp_path: Path, checks: list[dict[str, Any]], args: list[str], error: str) -> None:
    """Checks a range can't move, or a range that isn't one, exit with 2 before database_setup runs."""
    config_path = _config(tmp_path, checks, date_value=None if "filters" in checks[0] else "yesterday")
    text = config_path.read_text()
    config_path.write_text(text.replace("database_setup: '", "database_setup: 'SELECT error(''setup ran'');", 1))
    exit_code, output = _run(config_path, *args)
    assert exit_code == EXIT_ERROR
    assert error in output
    assert "setup ran" not in output


def test_a_selection_leaves_out_checks_without_a_date_filter(tmp_path: Path) -> None:
    """The date filter is the selected checks' only."""
    config_path = _config(tmp_path, [{**COUNT, "filters": DAY}, SCHEMA], date_value=None)
    exit_code, report = _run(config_path, "--from", "2024-01-02", "--to", "2024-01-03", "--check-type", "CountCheck")
    assert exit_code == EXIT_OK
    assert [(check["index"], check["date"]) for check in report["checks"]] == [(0, "2024-01-02"), (0, "2024-01-03")]


@pytest.mark.parametrize("step", ["_persist", "_run_checks"])
def test_a_later_day_that_stops_with_an_error(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, step: str) -> None:
    """The checks that had results are in log_path, the report and the alerts, with the day the run failed on.

    Its results written, or not (an error before the day's checks had results); also when the earlier days passed.
    """
    original = getattr(CheckExecutor, step)
    calls: list[None] = []

    def fail_on_the_second_day(executor: CheckExecutor) -> Any:  # noqa: ANN401
        calls.append(None)
        if len(calls) == 2:
            msg = "the source can't be read"
            raise DatabaseError(msg)
        return original(executor)

    sent: list[dict[str, Any]] = []
    monkeypatch.setattr(CheckExecutor, step, fail_on_the_second_day)
    monkeypatch.setattr("koality.alerts._send", lambda _alert, body: sent.append(body))
    log_path = tmp_path / "koality.log"
    log_path.write_text('2020-01-01T00:00:00Z koality "days": FAIL (1 checks, 1 failed, 0 errored)\n')
    alerts = [{"type": "webhook", "url": "https://alerts.example/days"}]
    config_path = _config(tmp_path, [COUNT], log_path=str(log_path), alerts=alerts)
    args = ["--format", "json", "--from", "2024-01-04", "--to", "2024-01-06"]
    result = CliRunner().invoke(cli, ["run", "--config_path", str(config_path), *args])

    assert result.exit_code == EXIT_ERROR
    # The day's checks had results if writing them failed
    dates = ["2024-01-04", "2024-01-05"] if step == "_persist" else ["2024-01-04"]
    report = json.loads(result.stdout[: result.stdout.rindex("}") + 1])
    assert [check["date"] for check in report["checks"]] == dates
    # https://github.com/ottogroup/koality/issues/648
    assert (report["error"], report["stopped_on"]) == ("DatabaseError (see the run's log)", "2024-01-05")
    (header,) = log_path.read_text().splitlines()
    assert header.endswith(
        f"ERROR: the run failed with DatabaseError on 2024-01-05, after {len(dates)} checks had results (see the run's "
        "log)",
    )
    # Only the error's: the checks passed
    (error_alert,) = sent
    assert [check["date"] for check in error_alert["checks"]] == dates
    assert error_alert["text"].splitlines()[1].startswith(f"The run failed on 2024-01-05, after {len(dates)} checks")


def test_junit_tells_the_days_apart(tmp_path: Path) -> None:
    """A check's test case of each day has its date, as CI systems merge test cases of the same name."""
    config_path = _config(tmp_path, [COUNT])
    args = ["--format", "junit", "--from", "2024-01-05", "--to", "2024-01-06"]
    result = CliRunner().invoke(cli, ["run", "--config_path", str(config_path), *args])
    assert result.exit_code == EXIT_CHECKS_FAILED
    suites = ET.fromstring(result.stdout.encode())  # noqa: S314 (koality's own output)
    names = [case.get("name") for case in suites.iter("testcase")]
    assert names == [
        "0: CountCheck row_count (ALL) on 2024-01-05",
        "0: CountCheck row_count (ALL) on 2024-01-06",
    ]


def test_the_failures_before_a_later_days_error_are_alerted(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The checks' alert of the earlier days' failures goes out, then the error's."""
    run_checks = CheckExecutor._run_checks  # noqa: SLF001
    calls: list[None] = []

    def fail_on_the_second_day(executor: CheckExecutor) -> list[dict]:
        calls.append(None)
        if len(calls) == 2:
            msg = "the source can't be read"
            raise DatabaseError(msg)
        return run_checks(executor)

    sent: list[dict[str, Any]] = []
    monkeypatch.setattr(CheckExecutor, "_run_checks", fail_on_the_second_day)
    monkeypatch.setattr("koality.alerts._send", lambda _alert, body: sent.append(body))
    alerts = [{"type": "webhook", "url": "https://alerts.example/days"}]
    config_path = _config(tmp_path, [{**COUNT, "upper_threshold": 5}], alerts=alerts)
    exit_code, _ = _run(config_path, "--from", "2024-01-04", "--to", "2024-01-06")
    assert exit_code == EXIT_ERROR
    checks_alert, error_alert = sent
    assert [(check["date"], check["result"]) for check in checks_alert["checks"]] == [("2024-01-04", "FAIL")]
    assert "error" not in checks_alert
    assert "DatabaseError" in error_alert["error"]


def test_a_check_settings_error_is_alerted(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A configuration whose checks can't be created fails the run as without --from/--to, alerting its error."""
    sent: list[dict[str, Any]] = []
    monkeypatch.setattr("koality.alerts._send", lambda _alert, body: sent.append(body))
    # The same metric of the same table and day, but of other rows
    other_rows = {**COUNT, "filters": {"id": {"column": "id", "value": 1}}}
    alerts = [{"type": "webhook", "url": "https://alerts.example/days"}]
    exit_code, output = _run(
        _config(tmp_path, [COUNT, other_rows], alerts=alerts),
        "--from",
        "2024-01-04",
        "--to",
        "2024-01-05",
    )
    assert exit_code == EXIT_ERROR
    assert "couldn't be told apart" in output
    (error_alert,) = sent
    assert "KoalityError" in error_alert["error"]


def test_an_interrupted_range(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """log_path says on which day, after how many checks' results, the run was interrupted; nothing is alerted."""
    run_checks = CheckExecutor._run_checks  # noqa: SLF001
    calls: list[None] = []

    def interrupt_on_the_second_day(executor: CheckExecutor) -> list[dict]:
        calls.append(None)
        if len(calls) == 2:
            raise KeyboardInterrupt
        return run_checks(executor)

    sent: list[dict[str, Any]] = []
    monkeypatch.setattr(CheckExecutor, "_run_checks", interrupt_on_the_second_day)
    monkeypatch.setattr("koality.alerts._send", lambda _alert, body: sent.append(body))
    log_path = tmp_path / "koality.log"
    alerts = [{"type": "webhook", "url": "https://alerts.example/days"}]
    config_path = _config(tmp_path, [{**COUNT, "upper_threshold": 5}], log_path=str(log_path), alerts=alerts)
    result = CliRunner().invoke(
        cli,
        ["run", "--config_path", str(config_path), "--format", "json", "--from", "2024-01-04", "--to", "2024-01-06"],
    )
    assert result.exit_code == EXIT_INTERRUPTED
    header, message = log_path.read_text().splitlines()
    assert header.endswith("INTERRUPTED: the run was interrupted on 2024-01-05, after 1 checks had results")
    assert "failed on 2024-01-04" in message
    assert sent == []
    # The report of the checks that had results, which says so (https://github.com/ottogroup/koality/issues/648)
    report = json.loads(result.stdout[: result.stdout.rindex("}") + 1])
    assert [check["date"] for check in report["checks"]] == ["2024-01-04"]
    assert (report["error"], report["stopped_on"]) == ("interrupted", "2024-01-05")


def _stop_on_the_second_day(monkeypatch: pytest.MonkeyPatch) -> None:
    """Make a run's second day stop with a DatabaseError before its checks have results."""
    run_checks = CheckExecutor._run_checks  # noqa: SLF001
    calls: list[None] = []

    def fail_on_the_second_day(executor: CheckExecutor) -> list[dict]:
        calls.append(None)
        if len(calls) == 2:
            msg = "the source can't be read"
            raise DatabaseError(msg)
        return run_checks(executor)

    monkeypatch.setattr(CheckExecutor, "_run_checks", fail_on_the_second_day)


def test_the_markdown_and_junit_reports_of_a_range_that_stopped_say_so(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Not a clean run of passed checks (https://github.com/ottogroup/koality/issues/648)."""
    config_path = _config(tmp_path, [COUNT])
    days = ["--from", "2024-01-04", "--to", "2024-01-06"]
    stopped = "The run failed on 2024-01-05, after 1 checks had results: DatabaseError (see the run's log)"

    _stop_on_the_second_day(monkeypatch)
    markdown = CliRunner().invoke(cli, ["run", "--config_path", str(config_path), "--format", "markdown", *days])
    _stop_on_the_second_day(monkeypatch)
    junit = CliRunner().invoke(cli, ["run", "--config_path", str(config_path), "--format", "junit", *days])

    assert markdown.exit_code == junit.exit_code == EXIT_ERROR
    assert markdown.stdout.startswith(f"## 💥 koality: days\n\n**{stopped}**\n\n1 checks: 1 passed")
    suites = ET.fromstring(junit.stdout.encode())  # noqa: S314 (koality's own output)
    assert (suites.get("tests"), suites.get("failures"), suites.get("errors")) == ("2", "0", "1")
    (error,) = suites.iter("error")
    assert error.get("message") == stopped


def test_each_check_has_its_day_s_insert_timestamp(tmp_path: Path) -> None:
    """Each day's rows have their own INSERT_TIMESTAMP, which joins its checks to them.

    https://github.com/ottogroup/koality/issues/649
    """
    config = Config.model_validate(yaml.safe_load(_config(tmp_path, [COUNT]).read_text()))
    executor = CheckExecutor(config, send_alerts=False)
    executor.run([dt.date(2024, 1, 4), dt.date(2024, 1, 5), dt.date(2024, 1, 6)])

    report = json.loads(render(executor, "json"))

    rows = executor.duckdb_client.sql('SELECT CAST("DATE" AS VARCHAR), INSERT_TIMESTAMP FROM results').fetchall()
    assert len({timestamp for _, timestamp in rows}) == 3
    assert sorted(rows) == [
        # Stored as a TIMESTAMP in UTC
        (check["date"], dt.datetime.fromisoformat(check["insert_timestamp"]).replace(tzinfo=None))
        for check in report["checks"]
    ]
    # The run's is the latest day's
    assert report["insert_timestamp"] == report["checks"][-1]["insert_timestamp"]


def test_a_range_with_missing_data_and_run_metadata(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Days without data: missing_data: warn warns, the alert has a line per day; the run's time is all days'.

    With https://github.com/ottogroup/koality/issues/564, https://github.com/ottogroup/koality/issues/566 and
    https://github.com/ottogroup/koality/issues/569.
    """
    sent: list[dict[str, Any]] = []
    monkeypatch.setattr("koality.alerts._send", lambda _alert, body: sent.append(body))
    alerts = [{"type": "webhook", "url": "https://alerts.example/days", "on": ["fail", "warn"]}]
    checks = [COUNT, {**COUNT, "metric_name": "warned", "missing_data": "warn"}]
    exit_code, report = _run(_config(tmp_path, checks, alerts=alerts), "--from", "2024-01-06", "--to", "2024-01-08")
    assert exit_code == EXIT_CHECKS_FAILED
    assert [(check["date"], check["metric"], check["result"]) for check in report["checks"]] == [
        ("2024-01-06", "row_count", "FAIL"),
        ("2024-01-06", "warned", "FAIL"),
        ("2024-01-07", "data_exists", "FAIL"),
        ("2024-01-07", "data_exists", "WARN"),
        ("2024-01-08", "data_exists", "FAIL"),
        ("2024-01-08", "data_exists", "WARN"),
    ]
    durations = [check["duration_seconds"] for check in report["checks"]]
    assert all(duration is not None for duration in durations)
    assert report["duration_seconds"] >= sum(durations)
    assert report["started_at"] is not None
    (alert,) = sent
    # A line per table and day without data, of the checks that fail, and of those that warn
    assert alert["text"].splitlines()[2:6] == [
        "- No data in orders on 2024-01-07 for: ALL (1 check)",
        "- No data in orders on 2024-01-07 (warning) for: ALL (1 check, warned)",
        "- No data in orders on 2024-01-08 for: ALL (1 check)",
        "- No data in orders on 2024-01-08 (warning) for: ALL (1 check, warned)",
    ]


def test_included_bundles_tags_and_dropped_filters(tmp_path: Path) -> None:
    """Included bundles inherit tags; a check that drops the date filter is left out of a range by its tag.

    With https://github.com/ottogroup/koality/issues/541 and https://github.com/ottogroup/koality/issues/549.
    """
    config_path = _config(tmp_path, [COUNT])
    config = yaml.safe_load(config_path.read_text())
    config["defaults"]["tags"] = ["daily"]
    config["include"] = ["bundles/*.yaml"]
    (tmp_path / "bundles").mkdir()
    (tmp_path / "bundles" / "totals.yaml").write_text(
        yaml.safe_dump(
            {
                "name": "totals",
                "defaults": {"table": "orders", "tags": ["totals"]},
                "checks": [
                    {**COUNT, "metric_name": "day_total"},
                    {
                        **COUNT,
                        "metric_name": "all_rows",
                        "upper_threshold": 1000,
                        "drop_filters": ["day"],
                        "tags": ["static"],
                    },
                ],
            },
        ),
    )
    config_path.write_text(yaml.safe_dump(config))
    days = ["--from", "2024-01-04", "--to", "2024-01-05"]

    exit_code, output = _run(config_path, *days)
    assert exit_code == EXIT_ERROR
    assert "bundle 'totals', check 1 (CountCheck) has no date filter with a value" in output

    exit_code, report = _run(config_path, *days, "--exclude-tag", "static")
    assert exit_code == EXIT_OK
    assert [(check["bundle"], check["index"], check["date"]) for check in report["checks"]] == [
        ("orders", 0, "2024-01-04"),
        ("totals", 0, "2024-01-04"),
        ("orders", 0, "2024-01-05"),
        ("totals", 0, "2024-01-05"),
    ]

    exit_code, report = _run(config_path, "--tag", "static")
    assert exit_code == EXIT_OK
    assert [(check["bundle"], check["index"], check["value"]) for check in report["checks"]] == [("totals", 1, 150.0)]


def test_a_relative_date_moved_out_of_the_range_of_dates_is_an_error(tmp_path: Path) -> None:
    """Not a traceback when the checks are created (https://github.com/ottogroup/koality/issues/685)."""
    since = {"since": {"column": "d", "value": "today-7", "parse_as_date": True, "operator": ">="}}
    config_path = _config(tmp_path, [{**COUNT, "filters": since}])
    exit_code, output = _run(config_path, "--from", "0001-01-01", "--to", "0001-01-02")
    assert exit_code == EXIT_ERROR
    assert "'today-7' is out of the range of dates (years 1 to 9999)" in output
    assert "Traceback" not in output


def test_a_window_before_year_one_reads_all_days_up_to_the_date(tmp_path: Path) -> None:
    """With a database_accessor, whose fetch reads the window (https://github.com/ottogroup/koality/issues/685)."""
    nulls = {"check_type": "NullRatioCheck", "check_column": "id", "upper_threshold": 0, "window_days": 7}
    config_path = _config(tmp_path, [nulls])
    config_path.write_text(config_path.read_text().replace("database_accessor: ''", "database_accessor: memory"))
    exit_code, report = _run(config_path, "--from", "0001-01-03", "--to", "0001-01-03")
    assert exit_code == EXIT_CHECKS_FAILED, report
    assert [(check["date"], check["metric"]) for check in report["checks"]] == [("0001-01-03", "data_exists")]


@pytest.mark.parametrize(
    ("check", "day", "index"),
    [
        pytest.param(
            {"check_type": "DateGapCheck", "window_days": 5, "upper_threshold": 1},
            "0001-01-02",
            0,
            id="window",
        ),
        pytest.param(
            {"check_type": "FreshnessCheck", "check_column": "d", "unit": "hours", "upper_threshold": 1},
            "9999-12-31",
            0,
            id="day after",
        ),
    ],
)
def test_days_around_a_date_at_the_edge_of_the_range_are_a_config_error(
    tmp_path: Path,
    check: dict[str, Any],
    day: str,
    index: int,
) -> None:
    """Naming the check and its day, not an OverflowError's traceback (https://github.com/ottogroup/koality/issues/699)."""
    config_path = _config(tmp_path, [check], date_value=day)
    exit_code, output = _run(config_path)
    assert exit_code == EXIT_ERROR
    assert (
        f"Bundle 'orders', check {index} ({check['check_type']}): the days it reads around its date filter's day "
        f"({day}) are beyond the range of dates, 0001-01-01 to 9999-12-31"
    ) in output
    assert "Traceback" not in output


def test_adaptive_thresholds_of_a_day_near_year_one_read_the_days_since(tmp_path: Path) -> None:
    """Its history from 0001-01-01, not an OverflowError (https://github.com/ottogroup/koality/issues/699)."""
    adaptive = {**COUNT, "adaptive_thresholds": {"window_days": 30}}
    config_path = _config(tmp_path, [adaptive])
    exit_code, report = _run(config_path, "--from", "0001-01-03", "--to", "0001-01-03")
    assert exit_code == EXIT_CHECKS_FAILED, report
    assert [(check["date"], check["metric"]) for check in report["checks"]] == [("0001-01-03", "data_exists")]


@pytest.mark.parametrize("time_zone", ["Pacific/Kiritimati", "Pacific/Pago_Pago"])
def test_relative_days_are_of_the_config_s_time_zone(tmp_path: Path, time_zone: str) -> None:
    """--from and --to too (https://github.com/ottogroup/koality/issues/687)."""
    config_path = _config(tmp_path, [{**COUNT, "lower_threshold": 0, "missing_data": "pass"}])
    config_path.write_text(f"time_zone: {time_zone}\n{config_path.read_text()}")
    exit_code, report = _run(config_path, "--from", "yesterday", "--to", "yesterday")
    assert exit_code == EXIT_OK, report
    assert [check["date"] for check in report["checks"]] == [(today(time_zone) - dt.timedelta(days=1)).isoformat()]


def test_a_bundles_overwrite_of_a_global_filter_by_its_name(tmp_path: Path) -> None:
    """Only that bundle's checks read the other rows (https://github.com/ottogroup/koality/issues/805)."""
    config_path = tmp_path / "checks.yaml"
    config_path.write_text(
        """
name: t
database_setup: "CREATE TABLE t AS FROM (VALUES ('A', DATE '2024-01-01'), ('B', DATE '2024-01-01'),
  ('B', DATE '2024-01-01')) AS v(shop, d)"
defaults:
  check_type: CountCheck
  table: t
  check_column: "*"
  lower_threshold: 1
  filters:
    day: {column: d, value: "2024-01-01", type: date}
    shop: {column: shop, value: A, type: identifier}
check_bundles:
  - {name: a, checks: [{}]}
  - {name: b, checks: [{}]}
""",
    )
    report = tmp_path / "report.json"
    args = ["run", "--config_path", str(config_path), "--format", "json", "--output", str(report)]

    result = CliRunner().invoke(cli, [*args, "-o", "check_bundles.b.shop=B"])

    assert result.exit_code == 0, result.output
    checks = json.loads(report.read_text())["checks"]
    assert [(check["identifier"], check["value"]) for check in checks] == [("shop=A", 1), ("shop=B", 2)]
