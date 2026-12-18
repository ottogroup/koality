# Copyright (c) 2026 koality maintainers
"""Alerts: a run's failed checks POSTed to Slack, Microsoft Teams or a webhook (here: a local HTTP server)."""

import datetime as dt
import gc
import json
import logging
import threading
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import duckdb
import pytest
import yaml
from click.testing import CliRunner
from pydantic import ValidationError

from koality.backends import DuckDBBackend
from koality.cli import EXIT_ALERT_FAILED, EXIT_CHECKS_FAILED, EXIT_ERROR, EXIT_INTERRUPTED, EXIT_OK, cli
from koality.exceptions import DatabaseError
from koality.executor import CheckExecutor
from koality.models import Config

pytestmark = pytest.mark.integration

SETUP = """
CREATE TABLE orders AS SELECT * FROM (VALUES
    (DATE '2024-01-10', 'open'),
    (DATE '2024-01-10', 'lost')
) v(d, status);
"""

PASSING = {"check_type": "CountCheck", "check_column": "*", "lower_threshold": 1}
FAILING = {
    "check_type": "ValueSetCheck",
    "direction": "values_in_set",
    "check_column": "status",
    "value_set": ["open"],
    "lower_threshold": 1,
}
ERRORING = {"check_type": "AverageCheck", "check_column": "missing_column", "lower_threshold": 0}


class Webhook:
    """A local HTTP server that records the JSON bodies POSTed to it, by path, and answers with `status`."""

    def __init__(self) -> None:
        """Create the server on a free port; `webhook` serves it."""
        self.requests: list[tuple[str, dict[str, Any], dict[str, str]]] = []
        self.status = 200
        # Answer an error with the requested path, as e.g. Express does ("Cannot POST /path")
        self.echo_path = False
        webhook = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                body = self.rfile.read(int(self.headers["Content-Length"]))
                webhook.requests.append((self.path, json.loads(body), dict(self.headers)))
                self.send_response(webhook.status)
                self.end_headers()
                error = f"Cannot POST {self.path}".encode() if webhook.echo_path else b"invalid_payload"
                self.wfile.write(error if webhook.status >= 400 else b"ok")

            def log_message(self, format: str, *args: object) -> None:  # noqa: A002
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"

    def bodies(self, path: str) -> list[dict[str, Any]]:
        """Return the bodies POSTed to `path`."""
        return [body for request_path, body, _ in self.requests if request_path == path]


@pytest.fixture
def webhook() -> Iterator[Webhook]:
    """Serve a `Webhook` while the test runs."""
    server = Webhook()
    thread = threading.Thread(target=server.server.serve_forever, daemon=True)
    thread.start()
    yield server
    server.server.shutdown()
    server.server.server_close()


def _config(tmp_path: Path, alerts: list[dict], bundles: list[dict]) -> Path:
    path = tmp_path / "checks.yaml"
    path.write_text(
        yaml.safe_dump(
            {
                "name": "shop-checks",
                "database_setup": SETUP,
                "database_accessor": "",
                "defaults": {
                    "alerts": alerts,
                    "table": "orders",
                    "filters": {"day": {"column": "d", "value": "2024-01-10", "type": "date"}},
                },
                "check_bundles": bundles,
            },
        ),
    )
    return path


def _run(config: Path, *args: str) -> int:
    return CliRunner().invoke(cli, ["run", "--config_path", str(config), *args]).exit_code


def test_each_type_gets_one_message_in_its_format(tmp_path: Path, webhook: Webhook) -> None:
    """Slack gets text, Teams an Adaptive Card, a webhook the JSON report and the text; the exit code stays."""
    alerts = [
        {"type": "slack", "url": f"{webhook.url}/slack"},
        {"type": "teams", "url": f"{webhook.url}/teams"},
        {"type": "webhook", "url": f"{webhook.url}/hook"},
    ]
    config = _config(tmp_path, alerts, [{"name": "orders", "checks": [PASSING, FAILING, ERRORING]}])

    assert _run(config) == EXIT_ERROR

    (slack,) = webhook.bodies("/slack")
    assert slack["text"].startswith("*❌ koality: shop-checks*\n3 checks: 1 passed, 1 failed, 1 errored.\n")
    assert "• orders, check 1 (ValueSetCheck): ALL: Metric status_values_in_set_ratio failed" in slack["text"]
    assert "• orders, check 2 (AverageCheck):" in slack["text"]
    (teams,) = webhook.bodies("/teams")
    (attachment,) = teams["attachments"]
    assert attachment["contentType"] == "application/vnd.microsoft.card.adaptive"
    title, counts, items = attachment["content"]["body"]
    assert (title["text"], counts["text"]) == ("❌ koality: shop-checks", "3 checks: 1 passed, 1 failed, 1 errored.")
    assert items["text"].startswith("- orders, check 1 (ValueSetCheck):")
    (hook,) = webhook.bodies("/hook")
    assert hook["summary"] == {"checks": 3, "passed": 1, "failed": 1, "errored": 1, "warned": 0, "monitor_only": 0}
    assert [check["result"] for check in hook["checks"]] == ["SUCCESS", "FAIL", "ERROR"]
    assert hook["checks"][1]["diagnostics"]["rows"] == [{"value": "lost", "count": 1}]
    assert hook["text"].startswith("❌ koality: shop-checks\n")
    # The run's metadata, but the INSERT_TIMESTAMP of results not written yet (https://github.com/ottogroup/koality/issues/566)
    assert hook["started_at"] is not None
    assert hook["duration_seconds"] > 0
    assert hook["insert_timestamp"] is None
    assert all(headers["Content-Type"] == "application/json" for _, _, headers in webhook.requests)


def test_nothing_is_sent_when_no_check_has_a_result_in_on(tmp_path: Path, webhook: Webhook) -> None:
    """`on: [error]` ignores failed checks, and passing checks send nothing."""
    alerts = [{"type": "webhook", "url": f"{webhook.url}/errors", "on": ["error"]}]
    config = _config(tmp_path, alerts, [{"name": "orders", "checks": [PASSING, FAILING]}])

    assert _run(config) == EXIT_CHECKS_FAILED
    assert webhook.requests == []


def test_bundles_override_and_share_alerts(tmp_path: Path, webhook: Webhook) -> None:
    """A bundle's alerts replace the global ones (`[]`: none); bundles with the same alert share one message."""
    team = {"type": "webhook", "url": f"{webhook.url}/team"}
    bundles = [
        {"name": "first", "checks": [FAILING]},
        {"name": "second", "checks": [FAILING]},
        {"name": "silenced", "defaults": {"alerts": []}, "checks": [FAILING]},
        {
            "name": "own",
            "defaults": {"alerts": [{"type": "webhook", "url": f"{webhook.url}/own"}]},
            "checks": [FAILING],
        },
    ]
    config = _config(tmp_path, [team], bundles)

    assert _run(config) == EXIT_CHECKS_FAILED

    (shared,) = webhook.bodies("/team")
    assert [check["bundle"] for check in shared["checks"]] == ["first", "second"]
    (own,) = webhook.bodies("/own")
    assert [check["bundle"] for check in own["checks"]] == ["own"]
    assert len(webhook.requests) == 2


def test_url_from_an_environment_variable(tmp_path: Path, webhook: Webhook, monkeypatch: pytest.MonkeyPatch) -> None:
    """`${VAR}` in the URL is the environment variable's value, so the secret stays out of the config."""
    monkeypatch.setenv("KOALITY_TEST_WEBHOOK", f"{webhook.url}/from-env")
    config = _config(
        tmp_path,
        [{"type": "slack", "url": "${KOALITY_TEST_WEBHOOK}"}],
        [{"name": "o", "checks": [FAILING]}],
    )

    assert _run(config) == EXIT_CHECKS_FAILED
    assert len(webhook.bodies("/from-env")) == 1


@pytest.mark.parametrize(
    ("url", "reason"),
    [
        ("/broken", "HTTP 500 Internal Server Error: invalid_payload"),
        ("${KOALITY_TEST_UNSET}", "the environment variable KOALITY_TEST_UNSET of its URL isn't set"),
    ],
)
def test_a_failure_to_send_is_logged_and_keeps_the_result(
    tmp_path: Path,
    webhook: Webhook,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
    url: str,
    reason: str,
) -> None:
    """A webhook that fails, or a URL that can't be resolved, is logged (without the URL); the exit code stays."""
    monkeypatch.setattr("koality.alerts._RETRY_WAITS", (0, 0))
    webhook.status = 500
    full_url = f"{webhook.url}{url}" if url.startswith("/") else url
    config = _config(tmp_path, [{"type": "slack", "url": full_url}], [{"name": "o", "checks": [PASSING, FAILING]}])

    with caplog.at_level(logging.ERROR, logger="koality.alerts"):
        assert _run(config) == EXIT_CHECKS_FAILED

    (record,) = [record for record in caplog.records if record.name == "koality.alerts"]
    assert reason in record.getMessage()
    assert "/broken" not in record.getMessage()


@pytest.mark.parametrize(
    ("checks", "args", "status", "exit_code"),
    [
        ([PASSING, FAILING], [], 500, EXIT_ALERT_FAILED),
        ([PASSING, FAILING], ["--exit-zero"], 500, EXIT_ALERT_FAILED),
        # A run that errored exits with 2 as before
        ([FAILING, ERRORING], [], 500, EXIT_ERROR),
        ([FAILING, ERRORING], ["--exit-zero"], 500, EXIT_ALERT_FAILED),
        # Nothing to send, or sent
        ([PASSING], [], 500, EXIT_OK),
        ([PASSING, FAILING], [], 200, EXIT_CHECKS_FAILED),
        ([PASSING, FAILING], ["--exit-zero"], 200, EXIT_OK),
    ],
)
def test_a_required_alert_that_cant_be_sent_exits_with_3(
    tmp_path: Path,
    webhook: Webhook,
    monkeypatch: pytest.MonkeyPatch,
    checks: list[dict],
    args: list[str],
    status: int,
    exit_code: int,
) -> None:
    """So that the scheduler reports it, also with --exit-zero.

    https://github.com/ottogroup/koality/issues/869
    """
    monkeypatch.setattr("koality.alerts._RETRY_WAITS", (0, 0))
    webhook.status = status
    alert = {"type": "slack", "url": f"{webhook.url}/slack", "required": True}

    assert _run(_config(tmp_path, [alert], [{"name": "o", "checks": checks}]), *args) == exit_code


def test_a_required_alert_shares_its_message_and_requires_it(tmp_path: Path, webhook: Webhook) -> None:
    """Bundles with the same alert, but one `required`, get one message, which must be sent.

    https://github.com/ottogroup/koality/issues/869
    """
    webhook.status = 400
    alert = {"type": "slack", "url": f"{webhook.url}/slack"}
    bundles = [
        {"name": "first", "checks": [FAILING]},
        {"name": "second", "defaults": {"alerts": [{**alert, "required": True}]}, "checks": [FAILING]},
    ]

    assert _run(_config(tmp_path, [alert], bundles)) == EXIT_ALERT_FAILED
    assert len(webhook.bodies("/slack")) == 1


def test_a_required_alert_with_changes_that_cant_be_sent_fails_the_run(
    tmp_path: Path,
    webhook: Webhook,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The next run finds the failure unchanged and sends nothing, so the run that couldn't send it says so.

    https://github.com/ottogroup/koality/issues/869
    """
    monkeypatch.setattr("koality.alerts._RETRY_WAITS", (0, 0))
    alerts = [{"type": "slack", "url": f"{webhook.url}/slack", "changes": True, "required": True}]
    webhook.status = 503

    assert _run(_history_config(tmp_path, alerts, ["open", "lost"], [FAILING])) == EXIT_ALERT_FAILED

    webhook.status = 200
    assert _run(_history_config(tmp_path, alerts, ["open", "lost"], [FAILING])) == EXIT_CHECKS_FAILED
    # The first run's three tries, none of the second
    assert len(webhook.requests) == 3


def test_a_required_alert_that_cant_be_sent_sets_alert_failed(webhook: Webhook) -> None:
    """In Python, `CheckExecutor.alert_failed`; the run's result stays.

    https://github.com/ottogroup/koality/issues/869
    """
    webhook.status = 400
    config = Config.model_validate(
        {
            "name": "c",
            "database_setup": SETUP,
            "database_accessor": "",
            "defaults": {
                "table": "orders",
                "alerts": [{"type": "webhook", "url": f"{webhook.url}/hook", "required": True}],
            },
            "check_bundles": [{"name": "o", "checks": [FAILING]}],
        },
    )

    with CheckExecutor(config) as executor:
        executor.run()
        assert executor.alert_failed
        assert executor.check_failed
        assert not executor.check_errored
        webhook.status = 200
        executor.run()
        assert not executor.alert_failed


def test_an_error_answer_that_repeats_the_url_is_not_logged_with_it(
    tmp_path: Path,
    webhook: Webhook,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A server's error answer may repeat the URL's path, which holds a webhook's secret."""
    webhook.status = 404
    webhook.echo_path = True
    config = _config(
        tmp_path,
        [{"type": "slack", "url": f"{webhook.url}/hooks/SECRET"}],
        [{"name": "o", "checks": [FAILING]}],
    )

    with caplog.at_level(logging.ERROR, logger="koality.alerts"):
        assert _run(config) == EXIT_CHECKS_FAILED

    (record,) = [record for record in caplog.records if record.name == "koality.alerts"]
    assert "HTTP 404" in record.getMessage()
    assert "SECRET" not in record.getMessage()


def test_a_url_with_a_user_and_password_sends_them_as_basic_authentication(tmp_path: Path, webhook: Webhook) -> None:
    """Urllib would read user:password@host as the host; they're sent in the Authorization header instead."""
    url = webhook.url.replace("http://", "http://user:p%40ss@") + "/auth"
    config = _config(tmp_path, [{"type": "webhook", "url": url}], [{"name": "o", "checks": [FAILING]}])

    assert _run(config) == EXIT_CHECKS_FAILED

    ((path, _, headers),) = webhook.requests
    assert path == "/auth"
    assert headers["Authorization"] == "Basic dXNlcjpwQHNz"  # user:p@ss


def test_no_alerts_sends_nothing(tmp_path: Path, webhook: Webhook) -> None:
    """`koality run --no-alerts` runs the checks without sending the alerts, e.g. for a trial run."""
    config = _config(tmp_path, [{"type": "slack", "url": webhook.url}], [{"name": "o", "checks": [FAILING]}])

    assert _run(config, "--no-alerts") == EXIT_CHECKS_FAILED
    assert webhook.requests == []


def test_passing_run_sends_nothing(tmp_path: Path, webhook: Webhook) -> None:
    """Without failed or errored checks, no alert is sent."""
    config = _config(tmp_path, [{"type": "slack", "url": webhook.url}], [{"name": "o", "checks": [PASSING]}])

    assert _run(config) == EXIT_OK
    assert webhook.requests == []


def test_a_run_that_fails_before_the_checks_have_results_sends_the_error(
    tmp_path: Path,
    webhook: Webhook,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """E.g. loading the checks' data fails: alerts with `error` in their `on` get its type; the error is raised."""
    alerts = [
        {"type": "webhook", "url": f"{webhook.url}/errors"},
        {"type": "webhook", "url": f"{webhook.url}/failures", "on": ["fail"]},
    ]
    config = Config.model_validate(
        yaml.safe_load(_config(tmp_path, alerts, [{"name": "o", "checks": [PASSING]}]).read_text()),
    )
    executor = CheckExecutor(config)

    def fail() -> list[dict]:
        msg = "Could not load the data of orders"
        raise DatabaseError(msg)

    monkeypatch.setattr(executor, "_run_checks", fail)

    with pytest.raises(DatabaseError):
        executor.run()

    (error,) = webhook.bodies("/errors")
    # Only the error's type: its text may repeat database_setup's secrets
    assert error["error"] == "DatabaseError (see the run's log)"
    assert error["text"] == (
        "💥 koality: shop-checks\nThe run failed before its checks had results: DatabaseError (see the run's log)"
    )
    assert webhook.bodies("/failures") == []


def test_an_interrupted_run_sends_nothing(tmp_path: Path, webhook: Webhook, monkeypatch: pytest.MonkeyPatch) -> None:
    """An interruption while loading the data (wrapped in a DatabaseError) is no error to alert about."""
    path = _config(tmp_path, [{"type": "webhook", "url": webhook.url}], [{"name": "o", "checks": [PASSING]}])
    executor = CheckExecutor(Config.model_validate(yaml.safe_load(path.read_text())))

    def interrupted() -> list[dict]:
        msg = "Failed to load data for table orders"
        raise DatabaseError(msg) from duckdb.InterruptException("INTERRUPT Error: Interrupted!")

    monkeypatch.setattr(executor, "_run_checks", interrupted)

    with pytest.raises(DatabaseError):
        executor.run()

    assert webhook.requests == []


def _error_alert_config(tmp_path: Path, webhook: Webhook, **overrides: object) -> Config:
    config = yaml.safe_load(
        _config(
            tmp_path,
            [{"type": "webhook", "url": f"{webhook.url}/errors"}],
            [{"name": "o", "checks": [PASSING]}],
        ).read_text(),
    )
    return Config.model_validate({**config, **overrides})


def test_a_failing_database_setup_alerts_with_its_type_only(tmp_path: Path, webhook: Webhook) -> None:
    """The configuration is valid then, so its alerts can be sent; not the error's text, which repeats the setup.

    https://github.com/ottogroup/koality/issues/216
    """
    secret = "token_s3cr3t"  # noqa: S105  (not a real one)
    config = _error_alert_config(
        tmp_path,
        webhook,
        database_setup=f"ATTACH '{tmp_path / secret}.duckdb' AS x (READ_ONLY)",
    )

    with pytest.raises(duckdb.Error, match=secret):
        CheckExecutor(config)

    (error,) = webhook.bodies("/errors")
    assert error["text"].endswith("The run failed before its checks had results: IOException (see the run's log)")
    assert secret not in json.dumps(error)


def test_a_failing_database_setup_of_an_executor_that_doesnt_run_sends_nothing(
    tmp_path: Path,
    webhook: Webhook,
) -> None:
    """E.g. `validate --connect` or `explain --connect` (`writes_log=False`): no run failed."""
    config = _error_alert_config(
        tmp_path,
        webhook,
        database_setup=f"ATTACH '{tmp_path / 'missing'}.duckdb' AS x (READ_ONLY)",
    )

    with pytest.raises(duckdb.Error):
        CheckExecutor(config, writes_log=False)

    assert webhook.bodies("/errors") == []


def test_a_failing_result_table_write_alerts_after_the_checks(
    tmp_path: Path,
    webhook: Webhook,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The checks passed, but the run fails writing their results: an error alert says so.

    No alert was sent, so the failed run went unnoticed (https://github.com/ottogroup/koality/issues/217).
    """
    executor = CheckExecutor(_error_alert_config(tmp_path, webhook))
    executor.persist_results = True

    def fail() -> None:
        msg = "Could not persist results to dqm.results"
        raise DatabaseError(msg)

    monkeypatch.setattr(executor, "load_to_database", fail)

    with pytest.raises(DatabaseError):
        executor.run()

    (error,) = webhook.bodies("/errors")
    assert error["text"].endswith(
        "The run's checks ran, but writing their results failed: DatabaseError (see the run's log)",
    )
    # The checks' records, as the checks' alert has them (https://github.com/ottogroup/koality/issues/354)
    assert error["summary"]["checks"] == 1
    assert [check["result"] for check in error["checks"]] == ["SUCCESS"]
    # And the run's metadata (https://github.com/ottogroup/koality/issues/566)
    assert error["started_at"] is not None
    assert error["duration_seconds"] > 0


def test_a_failing_result_table_write_alerts_without_records_it_cant_collect(
    tmp_path: Path,
    webhook: Webhook,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The error alert still goes out, without the checks' records, if collecting them fails."""
    executor = CheckExecutor(_error_alert_config(tmp_path, webhook))
    executor.persist_results = True

    def fail() -> None:
        msg = "Could not persist results to dqm.results"
        raise DatabaseError(msg)

    def no_records(*_: object) -> None:
        msg = "no records"
        raise ValueError(msg)

    monkeypatch.setattr(executor, "load_to_database", fail)
    # The executor's, not the checks' alert's (koality.alerts imported its own)
    monkeypatch.setattr("koality.report.check_records", no_records)

    with pytest.raises(DatabaseError):
        executor.run()

    (error,) = webhook.bodies("/errors")
    assert error["text"].endswith(
        "The run's checks ran, but writing their results failed: DatabaseError (see the run's log)",
    )
    assert error["summary"]["checks"] == 0


def test_an_interrupted_result_table_write_sends_nothing(
    tmp_path: Path,
    webhook: Webhook,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An interruption while writing the results is no error to alert about."""
    executor = CheckExecutor(_error_alert_config(tmp_path, webhook))
    executor.persist_results = True

    def interrupted() -> None:
        msg = "Query interrupted"
        raise RuntimeError(msg)

    monkeypatch.setattr(executor, "load_to_database", interrupted)

    with pytest.raises(RuntimeError):
        executor.run()

    assert webhook.bodies("/errors") == []


@pytest.mark.parametrize("days", [[], ["--from", "2024-01-10", "--to", "2024-01-11"]], ids=["a day", "a range"])
def test_an_interrupted_alert_keeps_the_finished_run(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    days: list[str],
) -> None:
    """The results are persisted, log_path written and the report too, before the alert, which a SIGTERM may cut short.

    https://github.com/ottogroup/koality/issues/647
    """

    def interrupted(*_: object) -> None:
        raise KeyboardInterrupt

    monkeypatch.setattr("koality.alerts._send", interrupted)
    config = yaml.safe_load(
        _config(
            tmp_path,
            [{"type": "webhook", "url": "https://alerts.example/hook"}],
            [{"name": "o", "checks": [FAILING]}],
        ).read_text(),
    )
    config["database_setup"] += f"ATTACH '{tmp_path / 'results.duckdb'}' AS res;"
    log_path, report_path = tmp_path / "koality.log", tmp_path / "report.json"
    config["defaults"] |= {"result_table": "res.main.results", "log_path": str(log_path)}
    config_path = tmp_path / "checks.yaml"
    config_path.write_text(yaml.safe_dump(config))
    log_path.write_text("an earlier run's block\n")

    exit_code = _run(config_path, "--format", "json", "--output", str(report_path), *days)

    assert exit_code == EXIT_INTERRUPTED
    checks = 2 if days else 1  # 2024-01-11 has no data
    assert f": FAIL ({checks} checks, {checks} failed, 0 errored)" in log_path.read_text().splitlines()[0]
    # Closes the run's connection, which the interruption's traceback kept, with the file attached
    gc.collect()
    with duckdb.connect(str(tmp_path / "results.duckdb")) as results:
        assert results.sql("SELECT count(*) FROM results").fetchall() == [(checks,)]
    report = json.loads(report_path.read_text())
    assert report["summary"]["failed"] == checks
    # The run went through: only its alert was interrupted
    assert report["error"] is None
    assert report["insert_timestamp"] is not None


def _history_config(tmp_path: Path, alerts: list[dict], statuses: list[str], checks: list[dict]) -> Path:
    """Return a config whose results go to a file, so runs one after another have a history; orders' `statuses`."""
    # Closes an earlier run's connection, which its exit (an exception in CliRunner) may keep, with the file attached
    gc.collect()
    rows = ", ".join(f"(DATE '2024-01-10', '{status}')" for status in statuses) or "(DATE '2024-01-09', 'open')"
    path = tmp_path / "history.yaml"
    path.write_text(
        yaml.safe_dump(
            {
                "name": "shop-checks",
                "database_setup": (
                    f"CREATE TABLE orders AS SELECT * FROM (VALUES {rows}) v(d, status);\n"  # noqa: S608
                    f"ATTACH '{(tmp_path / 'results.duckdb').as_posix()}' AS res;"
                ),
                "database_accessor": "",
                "defaults": {
                    "alerts": alerts,
                    "result_table": "res.main.dqm_results",
                    "table": "orders",
                    "filters": {"day": {"column": "d", "value": "2024-01-10", "type": "date"}},
                },
                "check_bundles": [{"name": "orders", "checks": checks}],
            },
        ),
    )
    return path


def test_changes_alerts_only_on_a_check_whose_result_changed(tmp_path: Path, webhook: Webhook) -> None:
    """A failure is sent once, not again while it fails; a new failure is, with a count of the known ones.

    https://github.com/ottogroup/koality/issues/630
    """
    alerts = [{"type": "slack", "url": f"{webhook.url}/slack", "changes": True}]
    # Fails with 2 rows, passes with 3
    other = {**PASSING, "lower_threshold": 3}

    assert _run(_history_config(tmp_path, alerts, ["open", "lost"], [FAILING, other])) == EXIT_CHECKS_FAILED
    assert _run(_history_config(tmp_path, alerts, ["open", "lost"], [FAILING, other])) == EXIT_CHECKS_FAILED
    (first,) = webhook.bodies("/slack")
    assert "check 0 (ValueSetCheck)" in first["text"]
    assert "check 1 (CountCheck)" in first["text"]
    assert "same result" not in first["text"]

    # The second check passes, then fails again: a change each time, the first check's known failure counted
    assert _run(_history_config(tmp_path, alerts, ["open", "x", "lost"], [FAILING, other])) == EXIT_CHECKS_FAILED
    assert len(webhook.bodies("/slack")) == 1
    assert _run(_history_config(tmp_path, alerts, ["open", "lost"], [FAILING, other])) == EXIT_CHECKS_FAILED
    *_, again = webhook.bodies("/slack")
    assert "check 0 (ValueSetCheck)" not in again["text"]
    assert "• orders, check 1 (CountCheck)" in again["text"]
    assert again["text"].endswith("• 1 more check with the same result as in their last run")


def test_recovered_alerts_on_a_check_that_passes_again(tmp_path: Path, webhook: Webhook) -> None:
    """`recovered`: a check that passes after failing or erroring, once; not one that always passed."""
    alerts = [{"type": "webhook", "url": f"{webhook.url}/hook", "on": ["fail", "recovered"], "changes": True}]

    assert _run(_history_config(tmp_path, alerts, ["open", "lost"], [PASSING, FAILING])) == EXIT_CHECKS_FAILED
    assert _run(_history_config(tmp_path, alerts, ["open"], [PASSING, FAILING])) == EXIT_OK
    assert _run(_history_config(tmp_path, alerts, ["open"], [PASSING, FAILING])) == EXIT_OK

    failed, recovered = webhook.bodies("/hook")
    assert failed["text"].startswith("❌ koality: shop-checks\n")
    assert [check["previous_result"] for check in failed["checks"]] == [None, None]
    assert recovered["text"] == (
        "✅ koality: shop-checks\n2 checks: 2 passed, 0 failed, 0 errored.\n"
        "- orders, check 1 (ValueSetCheck): ALL: Metric status_values_in_set_ratio passes again on "
        f"{recovered['checks'][1]['date']} (last result: FAIL)"
    )
    assert [check["previous_result"] for check in recovered["checks"]] == ["SUCCESS", "FAIL"]


def test_missing_data_that_stays_missing_isnt_a_change(tmp_path: Path, webhook: Webhook) -> None:
    """Missing data is a row per table in result_table, with the identifiers joined: a check's last result too."""
    alerts = [{"type": "webhook", "url": f"{webhook.url}/hook", "on": ["fail", "recovered"], "changes": True}]
    by_shop = {**PASSING, "filters": {"shop": {"column": "status", "value": "open", "type": "identifier"}}}

    assert _run(_history_config(tmp_path, alerts, [], [PASSING, by_shop])) == EXIT_CHECKS_FAILED
    assert _run(_history_config(tmp_path, alerts, [], [PASSING, by_shop])) == EXIT_CHECKS_FAILED
    assert _run(_history_config(tmp_path, alerts, ["open"], [PASSING, by_shop])) == EXIT_OK

    missing, recovered = webhook.bodies("/hook")
    assert "No data in orders" in missing["text"]
    assert [check["previous_result"] for check in recovered["checks"]] == ["FAIL", "FAIL"]
    day = recovered["checks"][0]["date"]
    assert f"check 0 (CountCheck): ALL: Metric row_count passes again on {day} (last result: FAIL)" in recovered["text"]
    assert f"check 1 (CountCheck): status=open: Metric row_count passes again on {day} (last" in recovered["text"]


def test_alerts_without_changes_read_no_history(
    tmp_path: Path,
    webhook: Webhook,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An alert as before (no changes, no recovered) sends every failure and reads nothing from result_table."""

    def fail(*_: object, **__: object) -> list[dict]:
        raise AssertionError

    monkeypatch.setattr(DuckDBBackend, "read_latest", fail)
    alerts = [{"type": "webhook", "url": f"{webhook.url}/hook"}]

    for _ in range(2):
        assert _run(_history_config(tmp_path, alerts, ["open", "lost"], [FAILING])) == EXIT_CHECKS_FAILED

    assert len(webhook.bodies("/hook")) == 2
    assert all("previous_result" not in body["checks"][0] for body in webhook.bodies("/hook"))


def test_last_results_that_cant_be_read_alert_as_without_changes(
    tmp_path: Path,
    webhook: Webhook,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A history that can't be read is logged; the alert then takes each result as changed, and the run goes on."""

    def fail(*_: object, **__: object) -> list[dict]:
        msg = "permission denied"
        raise DatabaseError(msg)

    alerts = [{"type": "webhook", "url": f"{webhook.url}/hook", "changes": True}]
    assert _run(_history_config(tmp_path, alerts, ["open", "lost"], [FAILING])) == EXIT_CHECKS_FAILED
    monkeypatch.setattr(DuckDBBackend, "read_latest", fail)

    assert _run(_history_config(tmp_path, alerts, ["open", "lost"], [FAILING])) == EXIT_CHECKS_FAILED

    assert len(webhook.bodies("/hook")) == 2
    assert "Could not read the checks' last results from result_table" in caplog.text


def test_a_run_of_several_days_compares_each_day_with_the_one_before(webhook: Webhook) -> None:
    """Each day's results are written before the next day's checks run, so a failure of two days is sent once."""
    config = Config.model_validate(
        {
            "name": "days",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {
                "alerts": [{"type": "webhook", "url": f"{webhook.url}/hook", "changes": True}],
                "result_table": "dqm_results",
                "table": "orders",
                "filters": {"day": {"column": "d", "value": "2024-01-10", "type": "date"}},
            },
            "check_bundles": [{"name": "orders", "checks": [FAILING]}],
        },
    )
    client = duckdb.connect()
    client.execute(
        "CREATE TABLE orders AS SELECT * FROM (VALUES (DATE '2024-01-09', 'lost'), (DATE '2024-01-10', 'lost')) "
        "v(d, status)",
    )

    with CheckExecutor(config, duckdb_client=client) as executor:
        executor.run([dt.date(2024, 1, 9), dt.date(2024, 1, 10)])

    (body,) = webhook.bodies("/hook")
    assert [check["previous_result"] for check in body["checks"]] == [None, "FAIL"]
    assert body["text"].count("ValueSetCheck") == 1


def test_changes_and_recovered_need_a_result_table() -> None:
    """Without result_table, there are no last results to compare with: the config is rejected."""
    for alert in ({"changes": True}, {"on": ["fail", "recovered"]}):
        with pytest.raises(ValidationError, match=r"set defaults\.result_table"):
            Config.model_validate(
                {
                    "name": "x",
                    "database_setup": "",
                    "database_accessor": "",
                    "defaults": {"alerts": [{"type": "slack", "url": "https://hooks.example/x", **alert}]},
                    "check_bundles": [{"name": "b", "checks": [{**PASSING, "table": "orders"}]}],
                },
            )


@pytest.mark.parametrize("results_fail", [False, True])
def test_include_values_false_keeps_the_datas_values_out(
    webhook: Webhook,
    monkeypatch: pytest.MonkeyPatch,
    results_fail: bool,  # noqa: FBT001
) -> None:
    """No value of the data is in any alert, whatever the check's result (https://github.com/ottogroup/koality/issues/740).

    Not from diagnostics, failing keys, an error quoting a value, a value that's not a number, or an identifier read
    from the data (`each` with `*`); nor in the alert about a run that failed writing its results.
    """
    setup = """
    CREATE TABLE customers AS SELECT DATE '2024-01-10' AS d, * FROM (VALUES
        (1, 'jane.doe@example', 'jane.doe'), (2, 'j.jane@example.org', 'jane.smith')
    ) v(id, email, login);
    """
    email = {"check_column": "email", "lower_threshold": 1}
    checks = [
        {
            "check_type": "RegexMatchCheck",
            **email,
            "regex_to_match": r"\.org$",
            "diagnostics": {"key_columns": ["login"]},
        },
        {"check_type": "RegexMatchCheck", **email, "regex_to_match": r"\.org$", "severity": "warning"},
        {"check_type": "AverageCheck", **email},
        {"check_type": "MaxCheck", **email},
        {"check_type": "ConditionCheck", "name": "ids", "condition": "CAST(email AS INT) > 0", "lower_threshold": 1},
        {
            "check_type": "CountCheck",
            "check_column": "*",
            "lower_threshold": 5,
            "filters": {"login": {"column": "login", "type": "identifier", "each": True, "value": "*"}},
        },
        {
            "check_type": "CountCheck",
            "check_column": "*",
            "lower_threshold": 1,
            "filters": {"login": {"column": "login", "type": "identifier", "value": "jane.nobody"}},
        },
    ]
    types = ["slack", "teams", "webhook"]
    config = Config.model_validate(
        {
            "name": "customers",
            "database_setup": setup,
            "database_accessor": "",
            "defaults": {
                "alerts": [
                    {"type": type_, "url": f"{webhook.url}/{path}/{type_}", "include_values": include}
                    for path, include in (("none", False), ("all", True))
                    for type_ in types
                ],
                "filters": {"day": {"column": "d", "value": "2024-01-10", "type": "date"}},
            },
            "check_bundles": [{"name": "customers", "defaults": {"table": "customers"}, "checks": checks}],
        },
    )
    with CheckExecutor(config) as executor:
        if results_fail:
            executor.persist_results = True

            def fail() -> None:
                msg = "Could not persist results: jane.doe"
                raise DatabaseError(msg)

            monkeypatch.setattr(executor, "load_to_database", fail)
            with pytest.raises(DatabaseError):
                executor.run()
        else:
            executor.run()

    for type_ in types:
        assert webhook.bodies(f"/none/{type_}")
        assert "jane" not in json.dumps(webhook.bodies(f"/none/{type_}"))
        assert "jane" in json.dumps(webhook.bodies(f"/all/{type_}"))
    bodies = webhook.bodies("/none/webhook")
    assert len(bodies) == 1 + results_fail
    for body in bodies:
        results = [check["result"] for check in body["checks"]]
        assert results == ["FAIL", "WARN", "ERROR", "ERROR", "ERROR", "FAIL", "FAIL", "FAIL"]
