# Copyright (c) 2026 koality maintainers
"""`koality run --format json|junit|markdown [--output PATH]`: a report of the results, for tools, CI and people."""

import datetime as dt
import importlib.metadata
import json
import re
import xml.etree.ElementTree as ET
from pathlib import Path

import pytest
import yaml
from click.testing import CliRunner

from koality.cli import EXIT_CHECKS_FAILED, EXIT_ERROR, EXIT_INTERRUPTED, EXIT_OK, cli
from koality.executor import CheckExecutor
from koality.models import Config
from koality.report import render

pytestmark = pytest.mark.integration

SETUP = """
CREATE TABLE orders AS SELECT * FROM (VALUES
    (DATE '2024-01-10', 'S1', 'open'),
    (DATE '2024-01-10', 'S1', 'lost'),
    (DATE '2024-01-10', 'S2', 'open')
) v(d, shop, status);
CREATE TABLE empty_table (d DATE, shop VARCHAR, status VARCHAR);
"""


def _config(tmp_path: Path, checks: list[dict], *, empty_bundle: bool = False) -> Path:
    bundles = [{"name": "orders", "defaults": {"table": "orders"}, "checks": checks}]
    if empty_bundle:
        # Two checks on a table without data: the second finds the missing data in the executor's cache
        bundles.append(
            {
                "name": "late",
                "defaults": {"table": "empty_table", "check_column": "status", "upper_threshold": 0},
                "checks": [{"check_type": "NullRatioCheck"}, {"check_type": "DuplicateCheck"}],
            },
        )
    path = tmp_path / "checks.yaml"
    path.write_text(
        yaml.safe_dump(
            {
                "name": "shop<&>checks",
                "database_setup": SETUP,
                "database_accessor": "",
                "defaults": {"filters": {"day": {"column": "d", "value": "2024-01-10", "type": "date"}}},
                "check_bundles": bundles,
            },
        ),
    )
    return path


CHECKS = [
    {"check_type": "CountCheck", "check_column": "*", "lower_threshold": 1},
    {"check_type": "ValuesInSetCheck", "check_column": "status", "value_set": ["open"], "lower_threshold": 1},
    {"check_type": "NullRatioCheck", "check_column": "status", "monitor_only": True},
    {"check_type": "AverageCheck", "check_column": "missing_column", "lower_threshold": 0},
]


def _run(*args: str) -> tuple[int, str]:
    result = CliRunner().invoke(cli, ["run", *args])
    return result.exit_code, result.stdout


def test_json_has_a_record_per_check_and_a_summary(tmp_path: Path) -> None:
    """The JSON report is strict JSON: each check's result, value, open thresholds as null, and its diagnostics."""
    exit_code, out = _run("--config_path", str(_config(tmp_path, CHECKS, empty_bundle=True)), "--format", "json")

    assert exit_code == EXIT_ERROR  # the errored check
    report = json.loads(out, parse_constant=lambda constant: pytest.fail(f"not strict JSON: {constant}"))
    assert report["name"] == "shop<&>checks"
    assert report["summary"] == {"checks": 6, "passed": 1, "failed": 3, "errored": 1, "warned": 0, "monitor_only": 1}
    count, in_set, monitored, errored, late_first, late_second = report["checks"]
    assert count["result"] == "SUCCESS"
    assert (count["bundle"], count["index"], count["check_type"]) == ("orders", 0, "CountCheck")
    assert (count["value"], count["lower_threshold"], count["upper_threshold"]) == (3.0, 1.0, None)
    assert count["message"] is None
    assert in_set["result"] == "FAIL"
    assert in_set["diagnostics"]["rows"] == [{"value": "lost", "count": 1}]
    assert "Values not in the set: 'lost' (1)." in in_set["message"]
    assert monitored["result"] == "MONITOR_ONLY"
    assert errored["result"] == "ERROR"
    assert "missing_column" in errored["diagnostics"]["query"]
    # Missing data fails both checks of the bundle, also the one that took it from the cache
    assert [late_first["result"], late_second["result"]] == ["FAIL", "FAIL"]
    assert late_second["metric"] == "data_exists"
    assert late_second["message"] == "No data in empty_table on 2024-01-10 for: ALL"


def test_junit_has_a_suite_per_bundle_and_a_case_per_check(tmp_path: Path) -> None:
    """JUnit XML: failures and errors as such, with the message (and the failed query), names escaped."""
    exit_code, out = _run("--config_path", str(_config(tmp_path, CHECKS, empty_bundle=True)), "--format", "junit")

    assert exit_code == EXIT_ERROR
    suites = ET.fromstring(out.encode())  # noqa: S314 (koality's own output)
    assert (suites.get("name"), suites.get("tests"), suites.get("failures"), suites.get("errors")) == (
        "shop<&>checks",
        "6",
        "3",
        "1",
    )
    orders, late = suites.findall("testsuite")
    assert (orders.get("name"), orders.get("tests"), orders.get("failures"), orders.get("errors")) == (
        "orders",
        "4",
        "1",
        "1",
    )
    count, in_set, monitored, errored = orders.findall("testcase")
    assert count.find("failure") is None
    assert count.get("classname") == "shop<&>checks.orders"
    failure = in_set.find("failure")
    assert failure is not None
    assert "'lost' (1)" in failure.get("message", "")
    assert "Monitor only" in (monitored.findtext("system-out") or "")
    error = errored.find("error")
    assert error is not None
    assert "Query:" in (error.text or "")
    assert len(late.findall("testcase/failure")) == 2


def test_markdown_summarizes_and_lists_the_failures(tmp_path: Path) -> None:
    """Markdown: the counts, a table row per check, and the failures with their messages and failed queries."""
    exit_code, out = _run("--config_path", str(_config(tmp_path, CHECKS)), "--format", "markdown")

    assert exit_code == EXIT_ERROR
    assert out.startswith("## ❌ koality: shop&lt;&amp;&gt;checks\n")
    assert "4 checks: 1 passed, 1 failed, 1 errored, 1 monitor only." in out
    assert "| ✅ | orders | 0: CountCheck | row_count | orders | ALL | 2024-01-10 | 3 | ≥ 1 |" in out
    assert "| 👀 | orders | 2: NullRatioCheck |" in out
    assert "### Failures" in out
    assert "- **orders, check 1:** ALL: Metric status_values_in_set_ratio failed" in out
    assert "  ```sql\n  SELECT\n" in out


def test_reports_have_the_run_s_start_and_durations(tmp_path: Path) -> None:
    """When the run started, how long it and each check took (https://github.com/ottogroup/koality/issues/566)."""
    config_path = _config(tmp_path, CHECKS, empty_bundle=True)
    before = dt.datetime.now(tz=dt.UTC)

    report = json.loads(_run("--config_path", str(config_path), "--format", "json")[1])
    suites = ET.fromstring(_run("--config_path", str(config_path), "--format", "junit")[1].encode())  # noqa: S314
    markdown = _run("--config_path", str(config_path), "--format", "markdown")[1]

    started_at = dt.datetime.fromisoformat(report["started_at"])
    assert before <= started_at <= dt.datetime.now(tz=dt.UTC)
    assert 0 < report["duration_seconds"] < 60
    assert report["koality_version"] == importlib.metadata.version("koality")
    assert report["insert_timestamp"] is None  # nothing persisted
    durations = [check["duration_seconds"] for check in report["checks"]]
    assert all(0 <= duration <= report["duration_seconds"] for duration in durations)
    assert float(suites.get("time", "")) > 0
    for suite in suites.findall("testsuite"):
        assert dt.datetime.fromisoformat(suite.get("timestamp", "")).tzinfo is None
        cases = [float(case.get("time", "")) for case in suite.findall("testcase")]
        # Each rounded to milliseconds
        assert float(suite.get("time", "")) == pytest.approx(sum(cases), abs=0.0005 * (len(cases) + 1))
    assert re.search(r"6 checks: 1 passed, 3 failed, 1 errored, 1 monitor only\. Took \d+\.\d\d s\.\n", markdown)


def test_json_has_the_insert_timestamp_of_persisted_results(tmp_path: Path) -> None:
    """It joins the report to the run's rows in result_table."""
    config = Config.model_validate(yaml.safe_load(_config(tmp_path, CHECKS).read_text()))
    config.defaults.result_table = "dqm"
    executor = CheckExecutor(config, send_alerts=False)
    executor.run()

    report = json.loads(render(executor, "json"))

    inserted = executor.duckdb_client.sql("SELECT DISTINCT INSERT_TIMESTAMP FROM dqm").fetchall()
    # Stored as a TIMESTAMP in UTC
    assert [(dt.datetime.fromisoformat(report["insert_timestamp"]).replace(tzinfo=None),)] == inserted


def test_json_has_no_insert_timestamp_without_rows_written(tmp_path: Path) -> None:
    """A keys_table without failing rows' keys to write gets none, so the timestamp would join nothing."""
    config = Config.model_validate(yaml.safe_load(_config(tmp_path, CHECKS[:1]).read_text()))
    config.defaults.keys_table = "keys"
    executor = CheckExecutor(config, send_alerts=False)
    executor.run()

    assert json.loads(render(executor, "json"))["insert_timestamp"] is None


def test_output_writes_the_report_to_a_file_also_when_checks_fail(tmp_path: Path) -> None:
    """With --output, the report goes to the file (replacing it) and nothing to standard output; exit codes stay."""
    config = _config(tmp_path, CHECKS[:2])
    report = tmp_path / "report.json"
    report.write_text("old")

    exit_code, out = _run("--config_path", str(config), "--format", "json", "--output", str(report))

    assert exit_code == EXIT_CHECKS_FAILED
    assert out == ""
    assert json.loads(report.read_text())["summary"]["failed"] == 1


def test_report_is_written_when_writing_the_log_fails_after_the_checks(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The checks ran, so a failure after them (here: writing log_path) still writes the report.

    The failure is reported without a traceback (https://github.com/ottogroup/koality/issues/556).
    """
    config = _config(tmp_path, CHECKS[:2])
    report = tmp_path / "report.json"
    log_path = tmp_path / "failed.log"

    def failing(*_: object) -> None:
        raise PermissionError(13, "Permission denied", str(log_path))

    monkeypatch.setattr("koality.executor._write_log_block", failing)
    result = CliRunner().invoke(
        cli,
        [
            *("run", "--config_path", str(config), "-o", f"defaults.log_path={log_path}"),
            *("--format", "json", "--output", str(report)),
        ],
    )

    assert result.exit_code == EXIT_ERROR
    written = json.loads(report.read_text())
    assert written["summary"]["failed"] == 1
    # Which the report says (https://github.com/ottogroup/koality/issues/648)
    assert (written["error"], written["stopped_on"]) == ("KoalityError (see the run's log)", None)
    assert f"Error: Could not write the log file '{log_path}': [Errno 13] Permission denied" in result.stderr
    assert "Traceback" not in result.output


def test_an_interruption_while_writing_the_results(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """log_path and the report say that the run was interrupted, not the checks' result of a run that went through.

    Found with https://github.com/ottogroup/koality/issues/647
    """

    def interrupted(*_: object) -> None:
        raise KeyboardInterrupt

    monkeypatch.setattr(CheckExecutor, "load_to_database", interrupted)
    log_path = tmp_path / "koality.log"
    result = CliRunner().invoke(
        cli,
        [
            *("run", "--config_path", str(_config(tmp_path, CHECKS[:2]))),
            *("-o", f"defaults.log_path={log_path}", "-o", "defaults.result_table=dqm", "--format", "markdown"),
        ],
    )

    assert result.exit_code == EXIT_INTERRUPTED
    (header, _) = log_path.read_text().splitlines()
    assert header.endswith("INTERRUPTED: the run was interrupted after 2 checks had results, writing them")
    assert result.stdout.startswith(
        "## 💥 koality: shop&lt;&amp;&gt;checks\n\n**The run was interrupted after its checks ran.**\n",
    )


def test_exit_zero_still_writes_the_report(tmp_path: Path) -> None:
    """--exit-zero changes the exit code, not the report."""
    exit_code, out = _run("--config_path", str(_config(tmp_path, CHECKS[:2])), "--format", "json", "--exit-zero")

    assert exit_code == EXIT_OK
    assert json.loads(out)["summary"]["failed"] == 1


def test_output_needs_format(tmp_path: Path) -> None:
    """--output alone is a usage error: the format isn't guessed."""
    result = CliRunner().invoke(
        cli,
        ["run", "--config_path", str(_config(tmp_path, CHECKS[:1])), "--output", str(tmp_path / "r.json")],
    )

    assert result.exit_code == EXIT_ERROR
    assert "--output needs --format" in result.output


def test_without_format_run_prints_no_report(tmp_path: Path) -> None:
    """Without --format, `koality run` writes nothing to standard output, as before."""
    exit_code, out = _run("--config_path", str(_config(tmp_path, CHECKS[:1])))

    assert exit_code == EXIT_OK
    assert out == ""
