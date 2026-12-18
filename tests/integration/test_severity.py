# Copyright (c) 2026 koality maintainers
"""`severity: warning`: a check that crosses its thresholds warns (WARN) without failing the run.

https://github.com/ottogroup/koality/issues/239
"""

import json
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any

import pytest
import yaml
from click.testing import CliRunner
from pydantic import ValidationError

from koality.checks import NullRatioCheck
from koality.cli import EXIT_CHECKS_FAILED, EXIT_OK, cli
from koality.exceptions import KoalityError
from koality.executor import CheckExecutor
from koality.explain import explain, to_text
from koality.models import Config

pytestmark = pytest.mark.integration

SETUP = """
CREATE TABLE orders AS SELECT * FROM (VALUES
    (DATE '2024-01-10', 'open'),
    (DATE '2024-01-10', 'lost')
) v(d, status);
"""

PASSING = {"check_type": "CountCheck", "check_column": "*", "lower_threshold": 1}
CROSSING = {
    "check_type": "ValueSetCheck",
    "direction": "values_in_set",
    "check_column": "status",
    "value_set": ["open"],
    "lower_threshold": 1,
}


def _config_dict(checks: list[dict], defaults: dict[str, Any] | None = None) -> dict[str, Any]:
    return {
        "name": "severity",
        "database_setup": SETUP,
        "database_accessor": "",
        "defaults": {
            "table": "orders",
            "filters": {"day": {"column": "d", "value": "2024-01-10", "type": "date"}},
            **(defaults or {}),
        },
        "check_bundles": [{"name": "orders", "checks": checks}],
    }


def _run(checks: list[dict], defaults: dict[str, Any] | None = None) -> CheckExecutor:
    executor = CheckExecutor(Config.model_validate(_config_dict(checks, defaults)), send_alerts=False)
    executor.run()
    return executor


def test_a_warning_that_crosses_its_thresholds_warns_without_failing_the_run() -> None:
    """WARN, with the failure's diagnostics and a message that it warned; the run hasn't failed."""
    executor = _run([PASSING, {**CROSSING, "severity": "warning"}])

    assert [result["RESULT"] for result in executor.result_dicts] == ["SUCCESS", "WARN"]
    assert executor.result_dicts[1]["DIAGNOSTICS"]["rows"] == [{"value": "lost", "count": 1}]
    assert "Metric status_values_in_set_ratio warned on 2024-01-10" in executor.checks[1].message
    assert (executor.check_failed, executor.check_errored, executor.check_warned) == (False, False, True)


def test_a_warning_within_its_thresholds_succeeds() -> None:
    """Only crossing the thresholds warns."""
    executor = _run([{**PASSING, "severity": "warning"}])

    assert executor.result_dicts[0]["RESULT"] == "SUCCESS"
    assert not executor.check_warned


def test_severity_comes_from_the_defaults_and_an_error_check_still_fails() -> None:
    """A check's own severity replaces the defaults'."""
    executor = _run([CROSSING, {**CROSSING, "severity": "error", "metric_name": "strict"}], {"severity": "warning"})

    assert [result["RESULT"] for result in executor.result_dicts] == ["WARN", "FAIL"]
    assert executor.check_failed


@pytest.mark.parametrize(
    ("check", "result"),
    [
        # Missing data and errors keep failing the run
        ({**CROSSING, "filters": {"day": {"value": "2024-02-01"}}}, "FAIL"),
        ({"check_type": "AverageCheck", "check_column": "missing_column", "lower_threshold": 0}, "ERROR"),
    ],
    ids=["missing data", "error"],
)
def test_missing_data_and_errors_of_a_warning_still_fail(check: dict, result: str) -> None:
    """Only crossing the thresholds is softened."""
    executor = _run([{**check, "severity": "warning"}])

    assert executor.result_dicts[0].get("RESULT", executor.checks[0].status) == result
    assert executor.check_failed


def test_monitor_only_wins_over_a_warning() -> None:
    """It's never compared, so it doesn't warn, e.g. in a trial run with `-o defaults.monitor_only=true`."""
    executor = _run([{**CROSSING, "severity": "warning"}], {"monitor_only": True})

    assert executor.result_dicts[0]["RESULT"] == "MONITOR_ONLY"
    assert not executor.check_warned


def test_an_unknown_severity_is_rejected() -> None:
    """Only error and warning, in a config and in code."""
    with pytest.raises(ValidationError, match="severity"):
        Config.model_validate(_config_dict([{**CROSSING, "severity": "info"}]))
    with pytest.raises(KoalityError, match="severity"):
        NullRatioCheck("", None, "orders", "status", severity="info")  # ty: ignore[invalid-argument-type]


def test_cli_exits_ok_and_the_reports_list_the_warning(tmp_path: Path) -> None:
    """Exit code 0; the reports count it as warned and show its message."""
    path = tmp_path / "checks.yaml"
    path.write_text(yaml.safe_dump(_config_dict([PASSING, {**CROSSING, "severity": "warning"}])))
    reports = {}
    for report_format in ("json", "junit", "markdown"):
        result = CliRunner().invoke(cli, ["run", "--config_path", str(path), "--format", report_format, "--no-alerts"])
        assert result.exit_code == EXIT_OK
        reports[report_format] = result.stdout

    report = json.loads(reports["json"])
    assert report["summary"] == {"checks": 2, "passed": 1, "failed": 0, "errored": 0, "warned": 1, "monitor_only": 0}
    assert report["checks"][1]["result"] == "WARN"
    assert "warned on" in report["checks"][1]["message"]
    suite = ET.fromstring(reports["junit"]).find("testsuite")  # noqa: S314 (koality's own output)
    assert (suite.get("failures"), suite.get("errors")) == ("0", "0")
    assert suite.findall("testcase")[1].find("system-out").text.startswith("Warning: ALL: Metric")
    assert reports["markdown"].startswith(
        "## ⚠️ koality: severity\n\n2 checks: 1 passed, 0 failed, 0 errored, 1 warned.",
    )
    assert "### Warnings" in reports["markdown"]
    assert "### Failures" not in reports["markdown"]


def test_cli_exits_failed_with_a_warning_and_a_failure(tmp_path: Path) -> None:
    """A warning doesn't soften another check's failure."""
    path = tmp_path / "checks.yaml"
    checks = [{**CROSSING, "severity": "warning"}, {**CROSSING, "metric_name": "strict"}]
    path.write_text(yaml.safe_dump(_config_dict(checks)))

    result = CliRunner().invoke(cli, ["run", "--config_path", str(path), "--format", "markdown", "--no-alerts"])

    assert result.exit_code == EXIT_CHECKS_FAILED
    assert "### Failures" in result.stdout
    assert "### Warnings" in result.stdout


def test_the_log_file_lists_the_warning(tmp_path: Path) -> None:
    """Its header is WARN with the count, followed by the message."""
    log_path = tmp_path / "dqm.log"
    config = Config.model_validate(
        {
            **_config_dict([PASSING, {**CROSSING, "severity": "warning"}]),
            "defaults": {
                **_config_dict([])["defaults"],
                "log_path": str(log_path),
            },
        },
    )

    CheckExecutor(config, send_alerts=False).run()

    header, message = log_path.read_text().splitlines()
    assert header.endswith("WARN (2 checks, 1 warned)")
    assert "warned on 2024-01-10" in message


def test_explain_shows_the_severity() -> None:
    """In its JSON and text."""
    explanation = explain(Config.model_validate(_config_dict([{**CROSSING, "severity": "warning"}, PASSING])))

    assert [check["severity"] for check in explanation["checks"]] == ["warning", "error"]
    assert to_text(explanation).count("Severity: warning") == 1


def test_a_warning_is_alerted_only_with_warn_in_on() -> None:
    """`on: [fail, error]` leaves it out; by default its message is titled with a warning sign."""
    from koality.alerts import message  # noqa: PLC0415
    from koality.report import check_records  # noqa: PLC0415

    executor = _run([PASSING, {**CROSSING, "severity": "warning"}])
    records = check_records(executor)

    title, lines = message("severity", records, ["fail", "error", "warn"])
    assert title == "⚠️ koality: severity"
    assert "orders, check 1 (ValueSetCheck): ALL: Metric status_values_in_set_ratio warned" in lines[1]
    assert message("severity", records, ["fail", "error"])[1] == [lines[0]]
