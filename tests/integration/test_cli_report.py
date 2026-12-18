# Copyright (c) 2026 koality maintainers
"""`koality run --format json|junit|markdown [--output PATH]`: a report of the results, for tools, CI and people."""

import datetime as dt
import importlib.metadata
import json
import re
import subprocess
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

import duckdb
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
    {
        "check_type": "ValueSetCheck",
        "direction": "values_in_set",
        "check_column": "status",
        "value_set": ["open"],
        "lower_threshold": 1,
    },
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


@pytest.mark.parametrize("accessor", ["", "memory"])
def test_an_errors_control_characters_from_the_data_are_escaped(
    tmp_path: Path,
    accessor: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """In the log, log_path and the Markdown report: no escape sequence nor line of the data's.

    E.g. a cast's error quoting the value (https://github.com/ottogroup/koality/issues/739).
    """
    value = "'x' || chr(27) || '[2J' || chr(10) || '::error file=a.py::forged' || chr(13) || chr(133) || chr(8232)"
    config_path = tmp_path / "esc.yaml"
    config_path.write_text(
        yaml.safe_dump(
            {
                "name": "esc",
                "database_setup": (
                    f"CREATE TABLE raw AS SELECT 1 AS id, {value} AS amount; "  # noqa: S608 - the test's own
                    "CREATE VIEW orders AS SELECT id, CAST(amount AS INTEGER) AS amount FROM raw"
                ),
                "database_accessor": accessor,
                "defaults": {"log_path": str(tmp_path / "esc.log")},
                "check_bundles": [
                    {
                        "name": "orders",
                        "checks": [
                            {
                                "check_type": "SumCheck",
                                "table": "orders",
                                "check_column": "amount",
                                "lower_threshold": 1,
                            },
                        ],
                    },
                ],
            },
        ),
    )

    result = CliRunner().invoke(cli, ["run", "--config_path", str(config_path), "--format", "markdown"])

    # An errored check
    assert result.exit_code == EXIT_ERROR, result.output
    outputs = {"log": caplog.text, "report": result.stdout, "log_path": (tmp_path / "esc.log").read_text()}
    for name, text in outputs.items():
        # In Markdown with its backslashes and brackets escaped
        assert "Could not convert string 'x\\x1b[2J" in text.replace("\\\\", "\\").replace("\\[", "["), name
        assert not re.search("[\x00-\x09\x0b-\x1f\x7f-\x9f\u2028\u2029]", text), name
        assert not any(line.startswith("::") for line in text.splitlines()), name


def test_a_run_errors_control_characters_are_escaped(tmp_path: Path) -> None:
    """DuckDB's error that stops the run (https://github.com/ottogroup/koality/issues/739)."""
    config_path = tmp_path / "esc.yaml"
    count = {"check_type": "CountCheck", "table": "t", "check_column": "*", "lower_threshold": 1}
    config_path.write_text(
        yaml.safe_dump(
            {
                "name": "esc",
                "database_setup": (
                    "CREATE TABLE t AS SELECT error('boom' || chr(27) || '[2J' || chr(10) || '::error::forged')"
                ),
                "check_bundles": [{"name": "b", "checks": [count]}],
            },
        ),
    )

    result = CliRunner().invoke(cli, ["run", "--config_path", str(config_path)])

    assert result.exit_code == EXIT_ERROR
    assert "boom\\x1b[2J\\n::error::forged" in result.output
    assert "\x1b" not in result.output


def test_a_failed_fetchs_traceback_and_error_escape_the_data(tmp_path: Path) -> None:
    """In the CLI's log, its traceback `koality run -v` logs, and the run's error.

    https://github.com/ottogroup/koality/issues/739
    """
    value = "'boom' || chr(27) || '[2J' || chr(10) || '::error::forged'"
    config_path = tmp_path / "esc.yaml"
    count = {"check_type": "CountCheck", "table": "orders", "check_column": "*", "lower_threshold": 1}
    config_path.write_text(
        yaml.safe_dump(
            {
                "name": "esc",
                "database_setup": (
                    f"CREATE TABLE raw AS SELECT {value} AS amount; "  # noqa: S608 - the test's own
                    "CREATE VIEW orders AS SELECT error(amount) AS amount FROM raw"
                ),
                "database_accessor": "memory",
                "check_bundles": [{"name": "b", "checks": [count]}],
            },
        ),
    )

    # In a process of its own: the CLI's log handler, not pytest's
    result = subprocess.run(  # noqa: S603
        [sys.executable, "-c", "from koality.cli import cli; cli()", "run", "--config_path", str(config_path), "-v"],
        capture_output=True,
        check=False,
        text=True,
        encoding="utf-8",
    )

    assert result.returncode == EXIT_ERROR, result.stderr
    assert "boom\\x1b[2J\\n::error::forged" in result.stderr
    assert "\x1b" not in result.stderr
    assert not any(line.startswith("::") for line in result.stderr.splitlines())
    # The traceback (of exc_info) with its frames on their own lines
    assert "Traceback (most recent call last):\n  File " in result.stderr


def test_a_run_error_keeps_duckdb_s_query_context_on_its_lines(tmp_path: Path) -> None:
    """Its LINE and the marker under the error's position, escaped as the rest is not."""
    config_path = tmp_path / "syntax.yaml"
    count = {"check_type": "CountCheck", "table": "t", "check_column": "*", "lower_threshold": 1}
    config_path.write_text(
        yaml.safe_dump({"name": "s", "database_setup": "SELEC 1", "check_bundles": [{"name": "b", "checks": [count]}]}),
    )

    result = CliRunner().invoke(cli, ["run", "--config_path", str(config_path)])

    assert result.exit_code == EXIT_ERROR
    assert '"SELEC"\n\nLINE 1: SELEC 1\n        ^^^^^' in result.output


def test_a_long_value_of_the_data_is_cut_in_the_reports() -> None:
    """To 1,000 characters, of which a report needs no more, as a failure message cuts it to 40.

    A webhook's receiver may refuse the JSON report of large values (https://github.com/ottogroup/koality/issues/896).
    """
    conn = duckdb.connect()
    conn.execute("CREATE TABLE docs AS SELECT repeat('x', 5000) || i AS body, i AS id FROM range(2) t(i)")
    config = Config.model_validate(
        {
            "name": "long",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {"table": "docs", "diagnostics": {"key_columns": ["body"]}},
            "check_bundles": [
                {
                    "name": "b",
                    "checks": [
                        {
                            "check_type": "ValueSetCheck",
                            "check_column": "body",
                            "direction": "values_in_set",
                            "value_set": ["a"],
                            "lower_threshold": 1,
                        },
                    ],
                },
            ],
        },
    )
    executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)
    executor.run()

    (record,) = json.loads(render(executor, "json"))["checks"]

    cut = "x" * 999 + "…"
    assert [row["value"] for row in record["diagnostics"]["rows"]] == [cut, cut]
    assert [keys["body"] for keys in record["diagnostics"]["keys"]] == [cut, cut]
    assert "'" + "x" * 39 + "…'" in record["message"]
    # The result's own diagnostics stay as they are
    assert len(executor.result_dicts[0]["DIAGNOSTICS"]["rows"][0]["value"]) == 5001
