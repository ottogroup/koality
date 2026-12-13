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

from koality.cli import EXIT_CHECKS_FAILED, EXIT_ERROR, EXIT_OK, cli
from koality.exceptions import DatabaseError
from koality.executor import CheckExecutor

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


def test_a_later_day_that_fails_to_write(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The earlier days ran and were written: log_path, the report and the error's alert have their results."""
    persist = CheckExecutor._persist  # noqa: SLF001
    days: list[str] = []

    def fail_on_the_second_day(executor: CheckExecutor) -> None:
        days.append(str(executor.checks[0].result_date))
        if len(days) == 2:
            msg = "result_table can't be written"
            raise DatabaseError(msg)
        persist(executor)

    sent: list[dict[str, Any]] = []
    monkeypatch.setattr(CheckExecutor, "_persist", fail_on_the_second_day)
    monkeypatch.setattr("koality.alerts._send", lambda _alert, body: sent.append(body))
    log_path = tmp_path / "koality.log"
    alerts = [{"type": "webhook", "url": "https://alerts.example/days"}]
    config_path = _config(tmp_path, [{**COUNT, "upper_threshold": 5}], log_path=str(log_path), alerts=alerts)
    result = CliRunner().invoke(
        cli,
        ["run", "--config_path", str(config_path), "--format", "json", "--from", "2024-01-04", "--to", "2024-01-06"],
    )
    assert result.exit_code == EXIT_ERROR
    assert days == ["2024-01-04", "2024-01-05"]
    report = json.loads(result.stdout[: result.stdout.rindex("}") + 1])
    assert [check["date"] for check in report["checks"]] == ["2024-01-04"]
    assert log_path.read_text().splitlines()[0].endswith('"days": FAIL (1 checks, 1 failed, 0 errored)')
    (body,) = sent
    assert "DatabaseError" in body["error"]
    assert [check["date"] for check in body["checks"]] == ["2024-01-04"]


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
