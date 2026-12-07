# Copyright (c) 2026 koality maintainers
"""A check without thresholds passes on every non-NULL value: `validate` and `run` warn about it (deprecated)."""

import logging
from pathlib import Path
from typing import Any

import pytest
import yaml
from click.testing import CliRunner

from koality.cli import cli
from koality.executor import CheckExecutor
from koality.models import Config

pytestmark = pytest.mark.unit

COUNT = {"check_type": "CountCheck", "check_column": "*"}
ADAPTIVE = {"method": "iqr"}


def _config_dict(checks: list[dict[str, Any]], defaults: dict[str, Any] | None = None) -> dict[str, Any]:
    return {
        "name": "thresholds",
        "database_setup": "",
        "database_accessor": "",
        "defaults": {"table": "t", "result_table": "results", **(defaults or {})},
        "check_bundles": [{"name": "b", "checks": checks}],
    }


def _warning(checks: list[dict[str, Any]], defaults: dict[str, Any] | None = None) -> str | None:
    return Config.model_validate(_config_dict(checks, defaults)).thresholds_warning()


def test_a_check_without_thresholds_is_named() -> None:
    """The warning names each check without thresholds by its bundle and index, and says it's deprecated."""
    warning = _warning([{**COUNT, "lower_threshold": 1}, COUNT, COUNT])

    assert warning is not None
    assert warning.startswith("2 check(s) without thresholds pass on every non-NULL value: ")
    assert "bundle 'b', check 1 (CountCheck); bundle 'b', check 2 (CountCheck)." in warning
    assert "check 0" not in warning
    assert "https://github.com/ottogroup/koality/issues/233" in warning


@pytest.mark.parametrize(
    ("checks", "defaults"),
    [
        pytest.param([{**COUNT, "lower_threshold": 1}], None, id="lower_threshold"),
        pytest.param([{**COUNT, "upper_threshold": 100}], None, id="upper_threshold"),
        pytest.param([COUNT], {"upper_threshold": 100}, id="a threshold from the defaults"),
        pytest.param([{**COUNT, "monitor_only": True}], None, id="monitor_only"),
        pytest.param([COUNT], {"monitor_only": True}, id="monitor_only from the defaults"),
        pytest.param([{**COUNT, "adaptive_thresholds": ADAPTIVE}], None, id="adaptive_thresholds"),
        pytest.param(
            [
                {
                    "check_type": "IqrOutlierCheck",
                    "check_column": "x",
                    "interval_days": 7,
                    "how": "both",
                    "iqr_factor": 2,
                    "min_history": 1,
                },
            ],
            None,
            id="IqrOutlierCheck",
        ),
    ],
)
def test_no_warning(checks: list[dict[str, Any]], defaults: dict[str, Any] | None) -> None:
    """A threshold, recording on purpose, adaptive thresholds or IqrOutlierCheck's own: no warning."""
    assert _warning(checks, defaults) is None


def test_validate_warns_and_succeeds(tmp_path: Path) -> None:
    """`koality validate` prints the warning to stderr, and the config is still valid (exit code 0)."""
    config_path = tmp_path / "checks.yaml"
    config_path.write_text(yaml.safe_dump(_config_dict([COUNT])))

    result = CliRunner().invoke(cli, ["validate", "--config_path", str(config_path)])

    assert result.exit_code == 0, result.output
    assert "Warning: 1 check(s) without thresholds pass on every non-NULL value" in result.stderr
    assert "is valid" in result.stdout


def test_the_executor_logs_the_warning(caplog: pytest.LogCaptureFixture) -> None:
    """A run (the executor, from the CLI or Python) logs the warning before the checks run."""
    config = Config.model_validate(_config_dict([COUNT]))

    with caplog.at_level(logging.WARNING, logger="koality.executor"):
        executor = CheckExecutor(config)
    executor.duckdb_client.close()

    assert "1 check(s) without thresholds pass on every non-NULL value" in caplog.text


def test_validate_connect_warns_once(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    """With --connect, the warning is the executor's, not printed a second time."""
    config_path = tmp_path / "checks.yaml"
    config = {**_config_dict([COUNT]), "database_setup": "CREATE TABLE t AS SELECT 1 AS a"}
    config_path.write_text(yaml.safe_dump(config))

    with caplog.at_level(logging.WARNING, logger="koality.executor"):
        result = CliRunner().invoke(cli, ["validate", "--config_path", str(config_path), "--connect"])

    assert result.exit_code == 0, result.output
    assert "Warning: " not in result.stderr
    assert caplog.text.count("1 check(s) without thresholds pass on every non-NULL value") == 1


def test_init_doesnt_warn_of_its_candidates(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    """`koality init --table` runs its candidate checks without thresholds to measure them: no warning."""
    output = tmp_path / "checks.yaml"
    setup = "CREATE TABLE t AS SELECT range AS id FROM range(10)"

    with caplog.at_level(logging.WARNING, logger="koality.executor"):
        result = CliRunner().invoke(cli, ["init", "--table", "t", "--database_setup", setup, "--output", str(output)])

    assert result.exit_code == 0, result.output
    assert "without thresholds" not in caplog.text
    assert _warning(yaml.safe_load(output.read_text())["check_bundles"][0]["checks"]) is None
