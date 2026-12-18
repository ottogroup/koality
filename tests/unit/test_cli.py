# Copyright (c) 2026 koality maintainers
"""Unit tests for CLI commands."""

import contextlib
import copy
import importlib.metadata
import io
import json
import logging
import os
import subprocess
import sys
from pathlib import Path
from textwrap import dedent
from types import SimpleNamespace
from typing import Annotated, Optional, Self, get_args

import click
import duckdb
import pytest
import yaml
from click.testing import CliRunner
from pydantic import ValidationError

from koality.cli import (
    _LIST_FIELDS,
    DATABASE_SETUP_VARIABLES_ENV,
    EXIT_ERROR,
    _apply_overwrites_to_dict,
    _dump_yaml,
    _echo_escaped,
    _get_variables_with_env,
    _is_text_list,
    _parse_env_variables,
    _parse_overwrites,
    _parse_variables,
    _reads_as_false,
    _stdout_takes_unicode,
    _with_causes,
    _YamlLoader,
    cli,
)
from koality.exceptions import DatabaseError
from koality.models import CHECK, AdaptiveThresholdsConfig, Config, DiagnosticsConfig, _GlobalDefaults

pytestmark = pytest.mark.unit

VALID_CONFIG = dedent("""\
    name: test_config
    database_setup: "CREATE TABLE test_table AS SELECT 1 AS id;"
    database_accessor: memory

    defaults:
      monitor_only: true

    check_bundles:
      - name: test_bundle
        checks:
          - check_type: CountCheck
            table: test_table
            check_column: id
            lower_threshold: 0
            upper_threshold: 100
    """)

INVALID_CONFIG = dedent("""\
    name: missing_required_fields
    """)


@pytest.fixture
def runner() -> CliRunner:
    """Create a CLI test runner."""
    return CliRunner()


@pytest.fixture
def valid_config_file(tmp_path: Path) -> Path:
    """Create a valid configuration file."""
    config_path = tmp_path / "valid_config.yaml"
    config_path.write_text(VALID_CONFIG)
    return config_path


@pytest.fixture
def invalid_config_file(tmp_path: Path) -> Path:
    """Create an invalid configuration file."""
    config_path = tmp_path / "invalid_config.yaml"
    config_path.write_text(INVALID_CONFIG)
    return config_path


class TestCliGroup:
    """Tests for the main CLI group."""

    def test_cli_help(self, runner: CliRunner) -> None:
        """Test that CLI shows help message."""
        result = runner.invoke(cli, ["--help"])
        assert result.exit_code == 0
        assert "Koality - Data quality monitoring CLI" in result.output
        assert "run" in result.output
        assert "validate" in result.output
        assert "print" in result.output

    def test_cli_version(self, runner: CliRunner) -> None:
        """--version shows koality's version and DuckDB's."""
        result = runner.invoke(cli, ["--version"])
        assert result.exit_code == 0
        assert result.output == f"koality {importlib.metadata.version('koality')} (DuckDB {duckdb.__version__})\n"

    def test_cli_no_command(self, runner: CliRunner) -> None:
        """Test that CLI without command shows usage error."""
        result = runner.invoke(cli, [])
        assert result.exit_code == 2
        assert "Usage:" in result.output


class TestValidateCommand:
    """Tests for the validate command."""

    def test_validate_valid_config(self, runner: CliRunner, valid_config_file: Path) -> None:
        """Test validate command with valid configuration."""
        result = runner.invoke(cli, ["validate", "--config_path", str(valid_config_file)])
        assert result.exit_code == 0
        assert "is valid" in result.output

    def test_validate_invalid_config(self, runner: CliRunner, invalid_config_file: Path) -> None:
        """Test validate command with invalid configuration."""
        result = runner.invoke(cli, ["validate", "--config_path", str(invalid_config_file)])
        assert result.exit_code == 2
        assert "is invalid" in result.output

    def test_validate_missing_file(self, runner: CliRunner) -> None:
        """Test validate command with non-existent file."""
        result = runner.invoke(cli, ["validate", "--config_path", "nonexistent.yaml"])
        assert result.exit_code != 0

    def test_validate_missing_config_path(self, runner: CliRunner) -> None:
        """Test validate command without config_path option."""
        result = runner.invoke(cli, ["validate"])
        assert result.exit_code != 0
        assert "Missing option" in result.output or "required" in result.output.lower()

    def test_validate_names_undefined_variables_of_database_setup(
        self,
        runner: CliRunner,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Without --connect, database_setup doesn't run, so they're a warning; with it, an error.

        A pull request's job without secrets validates the configuration (https://github.com/ottogroup/koality/issues/884).
        """
        monkeypatch.delenv("DATABASE_SETUP_VARIABLES", raising=False)
        config_path = tmp_path / "checks.yaml"
        setup = "SET VARIABLE p = '${PG_PASSWORD}'; SET VARIABLE t = '${TOKEN}'; SET VARIABLE u = '${PG_PASSWORD}';"
        config_path.write_text(VALID_CONFIG.replace("CREATE TABLE test_table AS SELECT 1 AS id;", setup))
        validate = ["validate", "--config_path", str(config_path)]

        result = runner.invoke(cli, validate)
        assert result.exit_code == 0, result.output
        assert "Warning: database_setup's ${PG_PASSWORD}, ${TOKEN} aren't given" in result.output
        assert "is valid" in result.output

        result = runner.invoke(cli, [*validate, "-dsv", "PG_PASSWORD=x"])
        assert result.exit_code == 0, result.output
        assert "Warning: database_setup's ${TOKEN} isn't given" in result.output

        result = runner.invoke(cli, [*validate, "-dsv", "PG_PASSWORD=x", "-dsv", "TOKEN=y"])
        assert (result.exit_code, "Warning" in result.output) == (0, False)

        result = runner.invoke(cli, [*validate, "--connect"])
        assert result.exit_code == 2
        assert "Variable '${PG_PASSWORD}' is not defined" in result.output

    @pytest.mark.parametrize(("command", "needing"), [("print", "--show-secrets"), ("explain", "--connect")])
    def test_print_and_explain_warn_of_undefined_database_setup_variables(
        self,
        runner: CliRunner,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        command: str,
        needing: str,
    ) -> None:
        """As validate does: database_setup doesn't run, or its placeholders are shown.

        https://github.com/ottogroup/koality/issues/916
        """
        monkeypatch.delenv("DATABASE_SETUP_VARIABLES", raising=False)
        config_path = tmp_path / "checks.yaml"
        setup = "SET VARIABLE p = '${PG_PASSWORD}';"
        config_path.write_text(VALID_CONFIG.replace("CREATE TABLE test_table AS SELECT 1 AS id;", setup))
        args = [command, "--config_path", str(config_path)]

        result = runner.invoke(cli, args)
        assert result.exit_code == 0, result.output
        warning = "Warning: database_setup's ${PG_PASSWORD} isn't given (-dsv or DATABASE_SETUP_VARIABLES): "
        assert f"{warning}koality run and {command} {needing} need it." in result.output

        result = runner.invoke(cli, [*args, needing])
        assert result.exit_code == 2
        assert "Variable '${PG_PASSWORD}' is not defined" in result.output


class TestPrintCommand:
    """Tests for the print command."""

    def test_print_yaml_format(self, runner: CliRunner, valid_config_file: Path) -> None:
        """Test print command with YAML format (default)."""
        result = runner.invoke(cli, ["print", "--config_path", str(valid_config_file)])
        assert result.exit_code == 0
        parsed = yaml.safe_load(result.output)
        assert parsed["name"] == "test_config"

    def test_print_json_format(self, runner: CliRunner, valid_config_file: Path) -> None:
        """Test print command with JSON format."""
        result = runner.invoke(cli, ["print", "--config_path", str(valid_config_file), "--format", "json"])
        assert result.exit_code == 0
        parsed = json.loads(result.output)
        assert parsed["name"] == "test_config"

    def test_print_model_format(self, runner: CliRunner, valid_config_file: Path) -> None:
        """Test print command with model format."""
        result = runner.invoke(cli, ["print", "--config_path", str(valid_config_file), "--format", "model"])
        assert result.exit_code == 0
        assert "test_config" in result.output

    def test_print_custom_indent(self, runner: CliRunner, valid_config_file: Path) -> None:
        """Test print command with custom indentation."""
        result = runner.invoke(
            cli,
            ["print", "--config_path", str(valid_config_file), "--format", "json", "--indent", "4"],
        )
        assert result.exit_code == 0
        # Verify 4-space indentation in output
        assert '    "name"' in result.output

    @pytest.mark.parametrize("output_format", ["yaml", "json"])
    def test_print_writes_a_value_set_as_a_sorted_list(
        self,
        runner: CliRunner,
        tmp_path: Path,
        output_format: str,
    ) -> None:
        """The same each run, whatever the hash seed, and a list (https://github.com/ottogroup/koality/issues/204).

        It was a `!!set` in YAML, which the JSON Schema rejects, and in a different order each run.
        """
        config_path = tmp_path / "checks.yaml"
        config_path.write_text(
            VALID_CONFIG.replace(
                "check_type: CountCheck",
                "check_type: ValueSetCheck\n        direction: values_in_set\n"
                "        value_set: [open, shipped, cancelled, 3, true]",
            ),
        )
        command = [
            sys.executable,
            "-c",
            "from koality.cli import cli; cli()",
            "print",
            "--config_path",
            str(config_path),
        ]
        outputs = [
            subprocess.run(  # noqa: S603
                [*command, "--format", output_format],
                capture_output=True,
                text=True,
                check=True,
                env={**os.environ, "PYTHONHASHSEED": seed},
            ).stdout
            for seed in ("1", "3")
        ]

        # Also in this process, as other runs (and coverage) see it
        outputs.append(runner.invoke(cli, [*command[3:], "--format", output_format]).output)

        assert outputs[0] == outputs[1] == outputs[2]
        printed = yaml.safe_load(outputs[0])  # JSON is YAML too
        assert printed["check_bundles"][0]["checks"][0]["value_set"] == [True, 3, "cancelled", "open", "shipped"]

    def test_print_yaml_writes_a_shared_date_without_anchors(self, runner: CliRunner, tmp_path: Path) -> None:
        """A date of the defaults' filter, one object in each check's, in full (https://github.com/ottogroup/koality/issues/637)."""
        config_path = tmp_path / "checks.yaml"
        config_path.write_text(
            VALID_CONFIG.replace(
                "monitor_only: true",
                "monitor_only: true\n  filters:\n    day: {column: day, value: 2024-01-10, type: date}",
            ),
        )

        result = runner.invoke(cli, ["print", "--config_path", str(config_path)])

        assert result.exit_code == 0, result.output
        assert "&id" not in result.output
        assert "*id" not in result.output
        assert result.output.count("value: 2024-01-10\n") == 2

    def test_print_yaml_writes_non_ascii_text_as_it_is(self, runner: CliRunner, tmp_path: Path) -> None:
        r"""Not as escapes such as `\xF6` (https://github.com/ottogroup/koality/issues/577)."""
        config_path = tmp_path / "checks.yaml"
        config_path.write_text(
            VALID_CONFIG.replace(
                "check_type: CountCheck",
                "check_type: ValueSetCheck\n        direction: values_in_set\n"
                '        value_set: ["Größe", "Maß", "\\x07"]',
            ),
            encoding="utf-8",
        )

        result = runner.invoke(cli, ["print", "--config_path", str(config_path)])

        assert result.exit_code == 0, result.output
        assert "- Größe\n" in result.output
        assert "- Maß\n" in result.output
        assert '- "\\a"\n' in result.output  # a control character still escaped
        printed = yaml.safe_load(result.output)
        assert printed["check_bundles"][0]["checks"][0]["value_set"] == ["\x07", "Größe", "Maß"]

    def test_print_yaml_escapes_non_ascii_text_on_a_standard_output_of_another_encoding(self, tmp_path: Path) -> None:
        """Which can't take it, e.g. a redirected one on Windows (cp1252, without 日本); escapes are ASCII."""
        config_path = tmp_path / "checks.yaml"
        config_path.write_text(
            VALID_CONFIG.replace(
                "check_type: CountCheck",
                'check_type: ValueSetCheck\n        direction: values_in_set\n        value_set: ["Größe", "日本"]',
            ),
            encoding="utf-8",
        )

        printed = subprocess.run(  # noqa: S603
            [sys.executable, "-c", "from koality.cli import cli; cli()", "print", "--config_path", str(config_path)],
            capture_output=True,
            check=True,
            env={**os.environ, "PYTHONIOENCODING": "cp1252", "PYTHONUTF8": "0"},
        ).stdout

        assert printed.isascii()
        loaded = yaml.safe_load(printed.decode("ascii"))
        assert loaded["check_bundles"][0]["checks"][0]["value_set"] == ["Größe", "日本"]

    @pytest.mark.parametrize(
        "command",
        [
            ["explain"],
            ["explain", "--format", "json"],
            ["print", "--format", "model"],
            ["print", "--format", "json"],
            ["validate"],
        ],
    )
    def test_the_output_escapes_what_a_standard_output_of_another_encoding_lacks(
        self,
        tmp_path: Path,
        command: list[str],
    ) -> None:
        """Instead of a UnicodeEncodeError, e.g. 日本 in cp1252; JSON's are JSON's escapes, which read back.

        https://github.com/ottogroup/koality/issues/598
        """
        config_path = tmp_path / "日本.yaml"
        config_path.write_text(
            VALID_CONFIG.replace(
                "check_type: CountCheck",
                "check_type: ValueSetCheck\n        direction: values_in_set\n"
                '        value_set: ["Größe", "日本", "\\uDC80"]',
            ),
            encoding="utf-8",
        )

        result = subprocess.run(  # noqa: S603
            [sys.executable, "-c", "from koality.cli import cli; cli()", *command, "--config_path", str(config_path)],
            capture_output=True,
            check=False,
            env={**os.environ, "PYTHONIOENCODING": "cp1252", "PYTHONUTF8": "0"},
        )

        assert result.returncode == 0, result.stderr.decode(errors="replace")
        printed = result.stdout.decode("cp1252")
        assert "\\u65e5\\u672c" in printed
        if command[-1] == "json":
            assert "\\udc80" in printed
            json.loads(printed)

    def test_print_json_escapes_a_lone_surrogate(self, runner: CliRunner, tmp_path: Path) -> None:
        r"""Which no encoding writes, YAML's "\uDC80" (https://github.com/ottogroup/koality/issues/598)."""
        config_path = tmp_path / "checks.yaml"
        config_path.write_text(
            VALID_CONFIG.replace(
                "check_type: CountCheck",
                'check_type: ValueSetCheck\n        direction: values_in_set\n        value_set: ["日本", "\\uDC80"]',
            ),
            encoding="utf-8",
        )

        result = runner.invoke(cli, ["print", "--format", "json", "--config_path", str(config_path)])

        assert result.exit_code == 0, result.output
        assert '"日本"' in result.output
        assert json.loads(result.output)["check_bundles"][0]["checks"][0]["value_set"] == ["日本", "\udc80"]

    def test_print_writes_text_to_a_standard_output_without_bytes(self, tmp_path: Path) -> None:
        """E.g. one redirected to a StringIO, or a notebook's."""
        config_path = tmp_path / "checks.yaml"
        config_path.write_text(VALID_CONFIG.replace("name: test_config", "name: Größe"), encoding="utf-8")
        printed = io.StringIO()

        with contextlib.redirect_stdout(printed):
            cli(["print", "--config_path", str(config_path)], standalone_mode=False)

        assert yaml.safe_load(printed.getvalue())["name"] == "Größe"

    @pytest.mark.parametrize(
        ("encoding", "takes_unicode"),
        [(None, True), ("UTF-8", True), ("cp1252", False), ("", False)],
    )
    def test_print_yaml_as_it_is_only_to_an_output_that_takes_unicode(
        self,
        monkeypatch: pytest.MonkeyPatch,
        encoding: str | None,
        takes_unicode: bool,  # noqa: FBT001
    ) -> None:
        """A text stream without an encoding (a StringIO) takes any text; one koality doesn't know gets escapes."""
        monkeypatch.setattr(sys, "stdout", SimpleNamespace(encoding=encoding))

        assert _stdout_takes_unicode() is takes_unicode

    @pytest.mark.parametrize("value", ["a\x85b", "x\n\x85y", "a\u2028b", "x\n\u2029y"])
    def test_print_yaml_keeps_unicode_line_breaks(self, value: str) -> None:
        """Escaped in double quotes: written as they are, YAML reads NEL back as a newline or space."""
        assert yaml.load(_dump_yaml({"k": value}), Loader=_YamlLoader) == {"k": value}  # noqa: S506

    def test_print_invalid_config(self, runner: CliRunner, invalid_config_file: Path) -> None:
        """Test print command with invalid configuration."""
        result = runner.invoke(cli, ["print", "--config_path", str(invalid_config_file)])
        assert result.exit_code == EXIT_ERROR
        assert "is invalid" in result.output

    @pytest.mark.parametrize(
        ("content", "message"),
        [
            (b"name: x\n  bad: [unclosed\n", "is invalid"),
            (b"name: \xff\xfe\n", "could not be read"),
            (b"name: x\ndefaults:\n  filters:\n    d: {column: d, value: 2023-02-30}\n", "is invalid"),
        ],
    )
    def test_print_reports_unreadable_or_malformed_files(
        self,
        runner: CliRunner,
        tmp_path: Path,
        content: bytes,
        message: str,
    ) -> None:
        """Malformed YAML, a file that isn't UTF-8 or an impossible date is an error with exit code 2, no traceback."""
        config_path = tmp_path / "checks.yaml"
        config_path.write_bytes(content)

        result = runner.invoke(cli, ["print", "--config_path", str(config_path)])

        assert result.exit_code == EXIT_ERROR
        assert message in result.output
        assert "Traceback" not in result.output

    def test_print_reports_an_undefined_variable(self, runner: CliRunner, tmp_path: Path) -> None:
        """An undefined ${VAR} is reported, naming the variable, with exit code 2 where it's shown filled in."""
        config_path = tmp_path / "checks.yaml"
        config_path.write_text(
            'name: x\ndatabase_setup: "ATTACH \'${TOKEN}\' ${MISSING}"\ndatabase_accessor: ""\ndefaults: {}\n'
            "check_bundles:\n  - name: b\n    checks:\n"
            "      - {check_type: CountCheck, table: t, check_column: '*', lower_threshold: 1}\n",
        )

        result = runner.invoke(
            cli,
            ["print", "--config_path", str(config_path), "-dsv", "TOKEN=value", "--show-secrets"],
        )

        assert result.exit_code == EXIT_ERROR
        assert "MISSING" in result.output

    def test_print_exits_with_error_code_on_unexpected_error(self, runner: CliRunner, tmp_path: Path) -> None:
        """An unexpected error (here an overwrite on a config whose check_bundles is empty) exits with 2, not 1."""
        config_path = tmp_path / "checks.yaml"
        config_path.write_text("name: x\ncheck_bundles:\n")

        result = runner.invoke(cli, ["print", "--config_path", str(config_path), "-o", "partition_date=2023-01-01"])

        assert result.exit_code == EXIT_ERROR

    def test_print_missing_file(self, runner: CliRunner) -> None:
        """Test print command with non-existent file."""
        result = runner.invoke(cli, ["print", "--config_path", "nonexistent.yaml"])
        assert result.exit_code != 0

    def test_print_with_overwrites(self, runner: CliRunner, tmp_path: Path) -> None:
        """Test print command with overwrites option."""
        config_yaml = dedent("""\
            name: test_config
            database_setup: ""
            database_accessor: memory

            defaults:
              monitor_only: true
              filters:
                partition_date:
                  column: DATE
                  value: yesterday
                  type: date

            check_bundles:
              - name: test_bundle
                checks:
                  - check_type: CountCheck
                    table: test_table
                    check_column: id
                    lower_threshold: 0
                    upper_threshold: 100
            """)
        config_path = tmp_path / "test_config.yaml"
        config_path.write_text(config_yaml)

        result = runner.invoke(
            cli,
            [
                "print",
                "--config_path",
                str(config_path),
                "--format",
                "json",
                "-o",
                "partition_date=2023-06-15",
            ],
        )
        assert result.exit_code == 0
        # Verify the overwritten value appears in output
        assert "2023-06-15" in result.output
        # Parse JSON and verify the check-level filter was overwritten
        parsed = json.loads(result.output)
        check_filter_value = parsed["check_bundles"][0]["checks"][0]["filters"]["partition_date"]["value"]
        assert check_filter_value == "2023-06-15"


class TestRunCommand:
    """Tests for the run command."""

    def test_run_help(self, runner: CliRunner) -> None:
        """Test run command shows help."""
        result = runner.invoke(cli, ["run", "--help"])
        assert result.exit_code == 0
        assert "Run koality checks" in result.output
        assert "--config_path" in result.output

    def test_run_missing_config_path(self, runner: CliRunner) -> None:
        """Test run command without config_path option."""
        result = runner.invoke(cli, ["run"])
        assert result.exit_code != 0
        assert "Missing option" in result.output or "required" in result.output.lower()

    def test_run_missing_file(self, runner: CliRunner) -> None:
        """Test run command with non-existent file."""
        result = runner.invoke(cli, ["run", "--config_path", "nonexistent.yaml"])
        assert result.exit_code != 0

    def test_run_help_shows_overwrites_option(self, runner: CliRunner) -> None:
        """Test that run command help shows overwrites option."""
        result = runner.invoke(cli, ["run", "--help"])
        assert result.exit_code == 0
        assert "--overwrites" in result.output or "-o" in result.output

    def test_run_help_shows_verbose_option(self, runner: CliRunner) -> None:
        """Test that run command help shows verbose option."""
        result = runner.invoke(cli, ["run", "--help"])
        assert result.exit_code == 0
        assert "--verbose" in result.output or "-v" in result.output

    def test_run_verbose_flag_accepted(self, runner: CliRunner, valid_config_file: Path) -> None:
        """Test that --verbose flag is recognized (exit code is not a Click usage error)."""
        result = runner.invoke(cli, ["run", "--config_path", str(valid_config_file), "--verbose"])
        assert result.exit_code != 2, "--verbose caused a Click usage error; flag may not be registered"

    def test_run_verbose_logs_the_queries(
        self,
        runner: CliRunner,
        valid_config_file: Path,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """The CLI sets the executor's logger to DEBUG, which the executor no longer does itself.

        https://github.com/ottogroup/koality/issues/555
        """
        executor_log = logging.getLogger("koality.executor")
        level = executor_log.level

        result = runner.invoke(cli, ["run", "--config_path", str(valid_config_file), "--verbose"])

        assert result.exit_code == 0
        assert any("Query" in record.message for record in caplog.records if record.levelno == logging.DEBUG)
        # Set back, so that a later run in the same process doesn't log at DEBUG level
        assert executor_log.level == level

    def test_run_verbose_short_flag_accepted(self, runner: CliRunner, valid_config_file: Path) -> None:
        """Test that -v short flag is recognized (exit code is not a Click usage error)."""
        result = runner.invoke(cli, ["run", "--config_path", str(valid_config_file), "-v"])
        assert result.exit_code != 2, "-v caused a Click usage error; flag may not be registered"

    def test_run_uses_config_verbose_when_flag_not_set(
        self,
        runner: CliRunner,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Test that run falls back to defaults.verbose when no CLI flag is provided."""
        config_path = tmp_path / "verbose_config.yaml"
        config_path.write_text(
            dedent("""\
            name: verbose_config
            database_setup: ""
            database_accessor: memory

            defaults:
              monitor_only: true
              verbose: true

            check_bundles:
              - name: test_bundle
                checks:
                  - check_type: CountCheck
                    table: test_table
                    check_column: id
                    lower_threshold: 0
                    upper_threshold: 100
            """),
        )

        captured: dict[str, object] = {}

        class DummyExecutor:
            check_failed = False
            check_errored = False
            alert_failed = False

            def __init__(self, config: object, verbose: bool | None = None, **_: object) -> None:  # noqa: FBT001
                captured["config_verbose"] = config.defaults.verbose
                captured["verbose"] = verbose
                self.verbose = config.defaults.verbose if verbose is None else verbose

            def run(self) -> list[object]:
                return []

            # `koality run` closes it (https://github.com/ottogroup/koality/issues/736)
            def __enter__(self) -> Self:
                return self

            def __exit__(self, *_: object) -> None:
                captured["closed"] = True

        monkeypatch.setattr("koality.cli.CheckExecutor", DummyExecutor)

        result = runner.invoke(cli, ["run", "--config_path", str(config_path)])

        assert result.exit_code == 0
        assert captured["config_verbose"] is True
        assert captured["verbose"] is None
        assert captured["closed"] is True


class TestOverwrites:
    """Tests for the overwrites functionality."""

    def test_parse_overwrites_valid(self) -> None:
        """Test parsing valid overwrite arguments."""
        overwrites = ("filters.partition_date=2023-01-01", "filters.shop_id=SHOP02")
        result = _parse_overwrites(overwrites)
        assert result == [("filters.partition_date", "2023-01-01"), ("filters.shop_id", "SHOP02")]

    def test_parse_overwrites_with_spaces(self) -> None:
        """Test parsing overwrites with spaces around key/value."""
        overwrites = ("filters.partition_date = 2023-01-01",)
        result = _parse_overwrites(overwrites)
        assert result == [("filters.partition_date", "2023-01-01")]

    def test_parse_overwrites_value_with_equals(self) -> None:
        """Test parsing overwrites where value contains equals sign."""
        overwrites = ("filter=a=b=c",)
        result = _parse_overwrites(overwrites)
        assert result == [("filter", "a=b=c")]

    def test_parse_overwrites_invalid_format(self) -> None:
        """Test parsing invalid overwrite format raises error."""
        overwrites = ("invalid_no_equals",)
        with pytest.raises(click.BadParameter, match="Invalid overwrite format"):
            _parse_overwrites(overwrites)

    def test_parse_overwrites_empty(self) -> None:
        """Test parsing empty overwrites."""
        result = _parse_overwrites(())
        assert result == []

    def test_apply_overwrites_filter_value(self) -> None:
        """Test applying filter value overwrite to config dict."""
        config_dict = {
            "name": "test_config",
            "database_setup": "",
            "database_accessor": "memory",
            "defaults": {
                "monitor_only": True,
                "filters": {
                    "partition_date": {
                        "column": "DATE",
                        "value": "yesterday",
                        "type": "date",
                    },
                },
            },
            "check_bundles": [
                {
                    "name": "test_bundle",
                    "checks": [
                        {
                            "check_type": "CountCheck",
                            "table": "test_table",
                            "check_column": "id",
                            "lower_threshold": 0,
                            "upper_threshold": 100,
                        },
                    ],
                },
            ],
        }

        # Verify initial value
        assert config_dict["defaults"]["filters"]["partition_date"]["value"] == "yesterday"

        # Apply overwrite using new path syntax
        _apply_overwrites_to_dict(config_dict, [("filters.partition_date", "2023-06-15")])

        # Verify overwritten value in defaults
        assert config_dict["defaults"]["filters"]["partition_date"]["value"] == "2023-06-15"

    def test_apply_overwrites_identifier_format(self) -> None:
        """Test applying identifier_format overwrite to config dict."""
        config_dict = {
            "name": "test_config",
            "database_setup": "",
            "database_accessor": "memory",
            "defaults": {
                "identifier_format": "filter_name",
            },
            "check_bundles": [],
        }

        # Apply overwrite for identifier_format
        _apply_overwrites_to_dict(config_dict, [("identifier_format", "column_name")])

        # Verify overwritten value
        assert config_dict["defaults"]["identifier_format"] == "column_name"

    def test_apply_overwrites_result_accessor_keeps_a_number_as_text(self) -> None:
        """An attached database may be named like a number (https://github.com/ottogroup/koality/issues/561)."""
        config_dict = {"name": "c", "database_setup": "", "database_accessor": "", "defaults": {}, "check_bundles": []}

        _apply_overwrites_to_dict(config_dict, [("result_accessor", "2024")])

        assert config_dict["defaults"]["result_accessor"] == "2024"

    def test_apply_overwrites_sets_the_configuration_s_settings(self) -> None:
        """E.g. the source database per environment, as text (https://github.com/ottogroup/koality/issues/700)."""
        config_dict = {"name": "c", "database_accessor": "dev", "defaults": {}, "check_bundles": []}
        overwrites = [
            ("database_accessor", "2024"),
            ("database_setup", "ATTACH 'prod.duckdb' AS prod"),
            ("name", "prod-checks"),
            ("extension_directory", "/opt/extensions"),
            ("time_zone", "Europe/Berlin"),
        ]

        _apply_overwrites_to_dict(config_dict, overwrites)

        assert config_dict == {
            "name": "prod-checks",
            "database_accessor": "2024",
            "database_setup": "ATTACH 'prod.duckdb' AS prod",
            "extension_directory": "/opt/extensions",
            "time_zone": "Europe/Berlin",
            "defaults": {},
            "check_bundles": [],
        }

    @pytest.mark.parametrize(
        ("path", "expected"),
        [
            ("check_bundles.b.shop", {"column": "shop", "value": "B"}),
            ("check_bundles.b.filters.shop", {"column": "shop", "value": "B"}),
            ("check_bundles.b.filters.shop.column", {"column": "B", "value": "A"}),
        ],
    )
    def test_apply_overwrites_a_bundle_filter_only_its_checks_have(self, path: str, expected: dict) -> None:
        """Sets the filter of each check that has it (https://github.com/ottogroup/koality/issues/786)."""
        checks = [
            {"check_type": "CountCheck", "filters": {"shop": {"column": "shop", "value": "A"}}},
            {"check_type": "CountCheck"},
            {"check_type": "CountCheck", "filters": {"shop": {"column": "shop", "value": "A"}}},
        ]
        config_dict = {"name": "c", "defaults": {}, "check_bundles": [{"name": "b", "checks": checks}]}

        _apply_overwrites_to_dict(config_dict, [(path, "B")])

        checks = config_dict["check_bundles"][0]["checks"]
        assert [check.get("filters", {}).get("shop") for check in checks] == [expected, None, expected]
        assert "defaults" not in config_dict["check_bundles"][0]

    def test_apply_overwrites_a_bundle_filter_of_shared_yaml_keeps_the_other_bundles(self) -> None:
        """A YAML alias shares a check's filters with another bundle's check, which keeps its value."""
        config_dict = yaml.safe_load(
            dedent("""
            name: c
            check_bundles:
              - name: b
                checks: [{check_type: CountCheck, filters: {shop: &shop {column: shop, value: A}}}]
              - name: c
                checks: [{check_type: CountCheck, filters: {shop: *shop}}]
            """),
        )

        _apply_overwrites_to_dict(config_dict, [("check_bundles.b.shop", "B")])

        values = [bundle["checks"][0]["filters"]["shop"]["value"] for bundle in config_dict["check_bundles"]]
        assert values == ["B", "A"]

    def test_apply_overwrites_a_bundle_filter_of_shared_checks_keeps_the_other_bundles(self) -> None:
        """Also of checks a YAML alias shares with another bundle."""
        config_dict = yaml.safe_load(
            dedent("""
            name: c
            common: &common [{check_type: CountCheck, filters: {shop: {column: shop, value: A}}}]
            check_bundles:
              - {name: b, checks: *common}
              - {name: c, checks: *common}
            """),
        )

        _apply_overwrites_to_dict(config_dict, [("check_bundles.b.shop", "B")])

        values = [bundle["checks"][0]["filters"]["shop"]["value"] for bundle in config_dict["check_bundles"]]
        assert values == ["B", "A"]

    @pytest.mark.parametrize("level", ["bundle", "global"])
    def test_apply_overwrites_a_bundle_filter_of_the_defaults_stays_the_defaults(self, level: str) -> None:
        """A filter of the bundle's (or the config's) defaults is set in the bundle's defaults, as before."""
        filters = {"shop": {"column": "shop", "value": "A"}}
        bundle: dict = {"name": "b", "checks": [{"check_type": "CountCheck", "filters": copy.deepcopy(filters)}]}
        config_dict = {"name": "c", "defaults": {}, "check_bundles": [bundle]}
        (bundle if level == "bundle" else config_dict)["defaults"] = {"filters": copy.deepcopy(filters)}

        by_path = copy.deepcopy(config_dict)

        _apply_overwrites_to_dict(config_dict, [("check_bundles.b.shop", "B")])
        _apply_overwrites_to_dict(by_path, [("check_bundles.b.filters.shop", "B")])

        # By its name alone as by its path (https://github.com/ottogroup/koality/issues/805)
        assert config_dict == by_path
        bundle = config_dict["check_bundles"][0]
        shop = {"column": "shop", "value": "B"} if level == "bundle" else {"value": "B"}
        assert bundle["defaults"] == {"filters": {"shop": shop}}
        assert bundle["checks"][0]["filters"]["shop"]["value"] == "A"

    @pytest.mark.parametrize("path", ["check_bundles.b.shop", "check_bundles.b.filters.shop"])
    def test_apply_overwrites_a_global_filter_the_bundle_drops_is_its_checks(self, path: str) -> None:
        """As one the defaults don't have (https://github.com/ottogroup/koality/issues/805)."""
        shop = {"column": "shop", "value": "A"}
        checks = [
            {"check_type": "CountCheck", "filters": {"shop": dict(shop)}},
            {"check_type": "CountCheck"},
            # Takes the global defaults' filter again
            {"check_type": "CountCheck", "drop_filters": []},
            {"check_type": "CountCheck", "drop_filters": ["shop"]},
        ]
        for drop_filters in (["shop"], "day, shop"):
            bundle = {"name": "b", "defaults": {"drop_filters": drop_filters}, "checks": copy.deepcopy(checks)}
            config_dict = {"name": "c", "defaults": {"filters": {"shop": shop}}, "check_bundles": [bundle]}

            _apply_overwrites_to_dict(config_dict, [(path, "B")])

            bundle = config_dict["check_bundles"][0]
            assert bundle["defaults"] == {"drop_filters": drop_filters}
            assert bundle["checks"] == [
                {"check_type": "CountCheck", "filters": {"shop": {"column": "shop", "value": "B"}}},
                {"check_type": "CountCheck"},
                {"check_type": "CountCheck", "drop_filters": [], "filters": {"shop": {"value": "B"}}},
                {"check_type": "CountCheck", "drop_filters": ["shop"]},
            ]

    @pytest.mark.parametrize("path", ["check_bundles.b.shop", "check_bundles.b.filters.shop"])
    def test_apply_overwrites_a_dropped_filter_no_check_has_is_reported(self, path: str) -> None:
        """Named as dropped, rather than as an unknown key (https://github.com/ottogroup/koality/issues/805)."""
        check = {"check_type": "CountCheck", "table": "t", "check_column": "*", "lower_threshold": 1}
        config_dict = {
            "name": "c",
            "defaults": {"filters": {"shop": {"column": "shop", "value": "A"}}},
            "check_bundles": [{"name": "b", "defaults": {"drop_filters": ["shop"]}, "checks": [check]}],
        }

        _apply_overwrites_to_dict(config_dict, [(path, "B")])

        with pytest.raises(
            ValidationError,
            match=r"The defaults of bundle 'b' both set and drop the filters \['shop'\]",
        ):
            Config.model_validate(config_dict)

    def test_apply_overwrites_a_filter_named_like_a_setting_stays_the_bundles(self) -> None:
        """By its path, its global defaults' filter `table`; by its name alone, the setting."""
        checks = [{"check_type": "CountCheck", "filters": {"table": {"column": "t", "value": "A"}}}]
        config_dict = {
            "name": "c",
            "defaults": {"filters": {"table": {"column": "t", "value": "A"}}},
            "check_bundles": [{"name": "b", "checks": checks}],
        }

        _apply_overwrites_to_dict(config_dict, [("check_bundles.b.table", "x"), ("check_bundles.b.filters.table", "B")])

        bundle = config_dict["check_bundles"][0]
        assert bundle["defaults"] == {"filters": {"table": {"value": "B"}}, "table": "x"}
        assert bundle["checks"] == checks

    @pytest.mark.parametrize(
        "path",
        [
            "check_bundles.b.0.shop",
            "check_bundles.b.0.filters.shop",
            "check_bundles.b.0.filters.shop.column",
            "check_bundles.b.0.table",
            "check_bundles.b.0.filters_left.shop",
            "check_bundles.b.0.diagnostics.sample_size",
            "check_bundles.b.0.adaptive_thresholds.window_days",
            "check_bundles.b.shop",
            "check_bundles.b.filters.shop",
            "check_bundles.b.filters.new",
            "check_bundles.b.table",
            "check_bundles.b.diagnostics.sample_size",
            "filters.shop",
            "shop",
            "defaults.filters.shop.column",
            "diagnostics.sample_size",
        ],
    )
    def test_apply_overwrites_changes_only_the_level_its_path_names(self, path: str) -> None:
        """Not the others sharing it by a YAML alias or merge (https://github.com/ottogroup/koality/issues/797).

        As if each were written out.
        """
        text = dedent("""
            name: c
            defaults: &defaults
              filters: &filters {shop: &shop {column: shop, value: A}}
              diagnostics: &diagnostics {sample_size: 1}
            check_bundles:
              - &b
                name: b
                defaults: *defaults
                checks: &checks
                  - &check
                    check_type: CountCheck
                    table: t
                    filters: *filters
                    filters_left: {shop: *shop}
                    diagnostics: *diagnostics
                    adaptive_thresholds: &adaptive {window_days: 1}
                  - *check
                  - {check_type: CountCheck, filters: {shop: *shop}, adaptive_thresholds: *adaptive}
              - {<<: *b, name: c}
              - {name: d, defaults: {filters: *filters, diagnostics: *diagnostics}, checks: *checks}
        """)
        shared, written_out = yaml.safe_load(text), json.loads(json.dumps(yaml.safe_load(text)))
        original = copy.deepcopy(written_out)

        for config_dict in (shared, written_out):
            _apply_overwrites_to_dict(config_dict, [(path, "7")])

        assert written_out != original
        assert shared == written_out

    def test_apply_overwrites_a_default_filter_named_like_a_setting_is_the_filter(self) -> None:
        """As before -o set the configuration's settings."""
        config_dict = {"name": "c", "defaults": {"filters": {"name": {"column": "n"}}}, "check_bundles": []}

        _apply_overwrites_to_dict(config_dict, [("name", "x")])

        assert config_dict["name"] == "c"
        assert config_dict["defaults"]["filters"]["name"] == {"column": "n", "value": "x"}

    def test_apply_overwrites_a_bundles_filter_named_like_a_setting_is_named(self) -> None:
        """Not the setting set instead of the filter meant."""
        bundle = {"name": "b", "defaults": {"filters": {"time_zone": {"column": "tz"}}}, "checks": []}
        config_dict = {"name": "c", "defaults": {}, "check_bundles": [bundle]}

        with pytest.raises(
            click.BadParameter,
            match=r"'time_zone' is a filter of a bundle or check: set check_bundles\.b\.time_zone$",
        ):
            _apply_overwrites_to_dict(config_dict, [("time_zone", "UTC")])

        assert "time_zone" not in config_dict

    def test_apply_overwrites_monitor_only(self) -> None:
        """Test applying monitor_only boolean overwrite."""
        config_dict = {
            "name": "test_config",
            "database_setup": "",
            "database_accessor": "memory",
            "defaults": {
                "monitor_only": True,
            },
            "check_bundles": [],
        }

        # Apply overwrite for monitor_only
        _apply_overwrites_to_dict(config_dict, [("monitor_only", "false")])

        # Left for the config's validation to convert (https://github.com/ottogroup/koality/issues/437)
        assert config_dict["defaults"]["monitor_only"] == "false"

    def test_apply_overwrites_bundle_level(self) -> None:
        """Test applying overwrite at bundle level."""
        config_dict = {
            "name": "test_config",
            "database_setup": "",
            "database_accessor": "memory",
            "defaults": {
                "identifier_format": "filter_name",
            },
            "check_bundles": [
                {
                    "name": "my_bundle",
                    "checks": [],
                },
            ],
        }

        # Apply overwrite at bundle level using explicit check_bundles prefix
        _apply_overwrites_to_dict(config_dict, [("check_bundles.my_bundle.monitor_only", "true")])

        # Verify bundle-level override
        assert config_dict["check_bundles"][0]["defaults"]["monitor_only"] == "true"
        # Global default should be unchanged
        assert config_dict["defaults"]["identifier_format"] == "filter_name"

    def test_apply_overwrites_bundle_filter(self) -> None:
        """Test applying filter overwrite at bundle level."""
        config_dict = {
            "name": "test_config",
            "database_setup": "",
            "database_accessor": "memory",
            "defaults": {
                "filters": {
                    "partition_date": {
                        "column": "DATE",
                        "value": "yesterday",
                        "type": "date",
                    },
                },
            },
            "check_bundles": [
                {
                    "name": "my_bundle",
                    "defaults": {
                        "filters": {
                            "partition_date": {
                                "column": "DATE",
                                "value": "yesterday",
                                "type": "date",
                            },
                        },
                    },
                    "checks": [],
                },
            ],
        }

        # Apply overwrite at bundle level only using explicit prefix
        _apply_overwrites_to_dict(config_dict, [("check_bundles.my_bundle.filters.partition_date", "2023-06-15")])

        # Verify bundle-level override
        assert config_dict["check_bundles"][0]["defaults"]["filters"]["partition_date"]["value"] == "2023-06-15"
        # Global default should be unchanged
        assert config_dict["defaults"]["filters"]["partition_date"]["value"] == "yesterday"

    def test_apply_overwrites_check_level(self) -> None:
        """Test applying overwrite at specific check level."""
        config_dict = {
            "name": "test_config",
            "database_setup": "",
            "database_accessor": "memory",
            "defaults": {},
            "check_bundles": [
                {
                    "name": "my_bundle",
                    "checks": [
                        {
                            "check_type": "CountCheck",
                            "table": "test_table",
                            "check_column": "id",
                            "lower_threshold": 0,
                            "upper_threshold": 100,
                        },
                        {
                            "check_type": "NullRatioCheck",
                            "table": "test_table",
                            "check_column": "name",
                            "upper_threshold": 0.1,
                        },
                    ],
                },
            ],
        }

        # Apply overwrite to specific check by index using explicit prefix
        _apply_overwrites_to_dict(config_dict, [("check_bundles.my_bundle.0.table", "other_table")])

        # Verify check-level override
        assert config_dict["check_bundles"][0]["checks"][0]["table"] == "other_table"
        # Second check should be unchanged
        assert config_dict["check_bundles"][0]["checks"][1]["table"] == "test_table"

    def test_apply_overwrites_check_filter(self) -> None:
        """Test applying filter overwrite at specific check level."""
        config_dict = {
            "name": "test_config",
            "database_setup": "",
            "database_accessor": "memory",
            "defaults": {},
            "check_bundles": [
                {
                    "name": "my_bundle",
                    "checks": [
                        {
                            "check_type": "CountCheck",
                            "table": "test_table",
                            "check_column": "id",
                            "filters": {
                                "partition_date": {
                                    "column": "DATE",
                                    "value": "yesterday",
                                    "type": "date",
                                },
                            },
                        },
                    ],
                },
            ],
        }

        # Apply filter overwrite to specific check using explicit prefix
        _apply_overwrites_to_dict(config_dict, [("check_bundles.my_bundle.0.filters.partition_date", "2023-06-15")])

        # Verify check-level filter override
        assert config_dict["check_bundles"][0]["checks"][0]["filters"]["partition_date"]["value"] == "2023-06-15"

    def test_apply_overwrites_creates_nonexistent_filter(self) -> None:
        """Test applying overwrite for non-existent filter creates it."""
        config_dict = {
            "name": "test_config",
            "database_setup": "",
            "database_accessor": "memory",
            "defaults": {
                "monitor_only": True,
                "filters": {
                    "partition_date": {
                        "column": "DATE",
                        "value": "yesterday",
                        "type": "date",
                    },
                },
            },
            "check_bundles": [],
        }

        # Apply overwrite for non-existent filter - this creates the filter
        _apply_overwrites_to_dict(config_dict, [("filters.new_filter", "some_value")])

        # Original filter should be unchanged
        assert config_dict["defaults"]["filters"]["partition_date"]["value"] == "yesterday"
        # New filter should be created with the value
        assert config_dict["defaults"]["filters"]["new_filter"] == {"value": "some_value"}

    def test_apply_overwrites_check_level_inherited_filter(self) -> None:
        """Test applying overwrite at check level for filter inherited from defaults."""
        config_dict = {
            "name": "test_config",
            "database_setup": "",
            "database_accessor": "memory",
            "defaults": {
                "filters": {
                    "date": {
                        "column": "DATE",
                        "value": "yesterday",
                        "type": "date",
                    },
                },
            },
            "check_bundles": [
                {
                    "name": "my_bundle",
                    "checks": [
                        {
                            "check_type": "CountCheck",
                            "table": "test_table",
                            "check_column": "id",
                            # Note: no filters defined - inherited from defaults
                        },
                    ],
                },
            ],
        }

        # Apply overwrite at check level for filter that's inherited from defaults
        _apply_overwrites_to_dict(config_dict, [("check_bundles.my_bundle.0.date", "today-2")])

        # Check should now have the filter with overwritten value
        check = config_dict["check_bundles"][0]["checks"][0]
        assert check["filters"]["date"] == {"value": "today-2"}

    def test_apply_overwrites_filter_column(self) -> None:
        """Test applying filter column overwrite."""
        config_dict = {
            "name": "test_config",
            "database_setup": "",
            "database_accessor": "memory",
            "defaults": {
                "filters": {
                    "partition_date": {
                        "column": "DATE",
                        "value": "yesterday",
                        "type": "date",
                    },
                },
            },
            "check_bundles": [],
        }

        # Apply overwrite for filter column
        _apply_overwrites_to_dict(config_dict, [("filters.partition_date.column", "OTHER_DATE_COL")])

        # Verify column was overwritten
        assert config_dict["defaults"]["filters"]["partition_date"]["column"] == "OTHER_DATE_COL"
        # Value should be unchanged
        assert config_dict["defaults"]["filters"]["partition_date"]["value"] == "yesterday"

    def test_apply_overwrites_filter_operator(self) -> None:
        """Test applying filter operator overwrite."""
        config_dict = {
            "name": "test_config",
            "database_setup": "",
            "database_accessor": "memory",
            "defaults": {
                "filters": {
                    "amount": {
                        "column": "total_amount",
                        "value": "100",
                        "operator": "=",
                    },
                },
            },
            "check_bundles": [],
        }

        # Apply overwrite for filter operator
        _apply_overwrites_to_dict(config_dict, [("filters.amount.operator", ">=")])

        # Verify operator was overwritten
        assert config_dict["defaults"]["filters"]["amount"]["operator"] == ">="

    def test_apply_overwrites_filter_explicit_value(self) -> None:
        """Test applying filter value with explicit .value path."""
        config_dict = {
            "name": "test_config",
            "database_setup": "",
            "database_accessor": "memory",
            "defaults": {
                "filters": {
                    "partition_date": {
                        "column": "DATE",
                        "value": "yesterday",
                        "type": "date",
                    },
                },
            },
            "check_bundles": [],
        }

        # Apply overwrite using explicit .value path
        _apply_overwrites_to_dict(config_dict, [("filters.partition_date.value", "2023-06-15")])

        # Verify value was overwritten
        assert config_dict["defaults"]["filters"]["partition_date"]["value"] == "2023-06-15"

    def test_overwrites_propagate_to_checks(self, runner: CliRunner, tmp_path: Path) -> None:
        """Test that overwrites in defaults propagate to all checks."""
        config_yaml = dedent("""\
            name: test_config
            database_setup: ""
            database_accessor: memory

            defaults:
              monitor_only: true
              filters:
                partition_date:
                  column: DATE
                  value: yesterday
                  type: date

            check_bundles:
              - name: test_bundle
                checks:
                  - check_type: CountCheck
                    table: test_table
                    check_column: id
                    lower_threshold: 0
                    upper_threshold: 100
                  - check_type: NullRatioCheck
                    table: test_table
                    check_column: name
                    upper_threshold: 0.1
            """)
        config_path = tmp_path / "test_config.yaml"
        config_path.write_text(config_yaml)

        result = runner.invoke(
            cli,
            [
                "print",
                "--config_path",
                str(config_path),
                "--format",
                "json",
                "-o",
                "partition_date=2023-06-15",
            ],
        )
        assert result.exit_code == 0

        parsed = json.loads(result.output)

        # Verify defaults was overwritten
        assert parsed["defaults"]["filters"]["partition_date"]["value"] == "2023-06-15"

        # Verify both checks have the overwritten value (propagated from defaults)
        checks = parsed["check_bundles"][0]["checks"]
        assert checks[0]["filters"]["partition_date"]["value"] == "2023-06-15"
        assert checks[1]["filters"]["partition_date"]["value"] == "2023-06-15"

    def test_run_with_overwrites_cli(self, runner: CliRunner, tmp_path: Path) -> None:
        """Test run command with overwrites option via CLI."""
        config_yaml = dedent("""\
            name: test_config
            database_setup: ""
            database_accessor: ""

            defaults:
              monitor_only: true
              filters:
                partition_date:
                  column: DATE
                  value: yesterday
                  type: date

            check_bundles:
              - name: test_bundle
                checks:
                  - check_type: CountCheck
                    table: test_table
                    check_column: id
                    lower_threshold: 0
                    upper_threshold: 100
            """)
        config_path = tmp_path / "test_config.yaml"
        config_path.write_text(config_yaml)

        # Run with overwrites - this will fail due to missing table but
        # we can verify the option is accepted
        result = runner.invoke(
            cli,
            [
                "run",
                "--config_path",
                str(config_path),
                "-o",
                "partition_date=2023-06-15",
            ],
        )
        # The command accepts the option (exit code may be non-zero due to missing table)
        # but we verify it doesn't fail on parsing the option
        assert "Invalid overwrite format" not in result.output

    def test_run_with_invalid_overwrite_format_cli(self, runner: CliRunner, tmp_path: Path) -> None:
        """Test run command with invalid overwrite format via CLI."""
        config_yaml = dedent("""\
            name: test_config
            database_setup: ""
            database_accessor: ""

            defaults:
              monitor_only: true

            check_bundles:
              - name: test_bundle
                checks:
                  - check_type: CountCheck
                    table: test_table
                    check_column: id
                    lower_threshold: 0
                    upper_threshold: 100
            """)
        config_path = tmp_path / "test_config.yaml"
        config_path.write_text(config_yaml)

        result = runner.invoke(
            cli,
            [
                "run",
                "--config_path",
                str(config_path),
                "-o",
                "invalid_no_equals",
            ],
        )
        assert result.exit_code != 0
        assert "Invalid overwrite format" in result.output

    def test_apply_overwrites_bundle_not_found(self) -> None:
        """Test that overwrite raises error when bundle doesn't exist."""
        config_dict = {
            "name": "test_config",
            "database_setup": "",
            "database_accessor": "memory",
            "defaults": {},
            "check_bundles": [
                {
                    "name": "existing_bundle",
                    "checks": [],
                },
            ],
        }

        # Apply overwrite for non-existent bundle
        with pytest.raises(click.BadParameter, match=r"Bundle 'nonexistent' not found"):
            _apply_overwrites_to_dict(config_dict, [("check_bundles.nonexistent.filters.date", "2023-01-01")])

    @pytest.mark.parametrize(
        ("path", "message"),
        [
            (
                "partition_dat",
                (
                    "Can't set partition_dat: no filter or setting named 'partition_dat' (the defaults' filters: "
                    "'partition_date'). Did you mean 'partition_date'?"
                ),
            ),
            (
                "defaults.monitor_onl",
                "named 'monitor_onl' (the defaults' filters: 'partition_date'). Did you mean 'monitor_only'?",
            ),
            ("xyz", "named 'xyz' (the defaults' filters: 'partition_date')."),
            (
                "shop",
                (
                    "Can't set shop: 'shop' is a filter of a bundle or check: set check_bundles.b.shop or "
                    "check_bundles.b.1.shop"
                ),
            ),
            (
                "defaults.time_zone",
                (
                    "Can't set defaults.time_zone: time_zone is the configuration's, not the defaults': set it with -o "
                    "time_zone=..."
                ),
            ),
            (
                "extensions",
                (
                    "Can't set extensions: -o sets the defaults' settings and filters and the configuration's "
                    "database_accessor, database_setup, extension_directory, name, time_zone, not its extensions"
                ),
            ),
        ],
    )
    def test_apply_overwrites_names_the_closest_filter_or_setting(self, path: str, message: str) -> None:
        """Not the defaults' "Unknown key(s)" of a name taken as a setting (https://github.com/ottogroup/koality/issues/654)."""
        config_dict = {
            "name": "c",
            "defaults": {"filters": {"partition_date": {"column": "d", "type": "date"}}},
            "check_bundles": [
                {
                    "name": "b",
                    "defaults": {"filters": {"shop": {"column": "s"}}},
                    "checks": [{"filters": {"day": {}}}, {"filters": {"shop": {"value": "A"}}}],
                },
            ],
        }

        with pytest.raises(click.BadParameter) as excinfo:
            _apply_overwrites_to_dict(config_dict, [(path, "2024-01-01")])

        assert message in excinfo.value.message
        assert excinfo.value.message.endswith(message)

    def test_apply_overwrites_bundle_not_found_shows_available(self) -> None:
        """Test that error message shows available bundles."""
        config_dict = {
            "name": "test_config",
            "database_setup": "",
            "database_accessor": "memory",
            "defaults": {},
            "check_bundles": [
                {"name": "bundle_a", "checks": []},
                {"name": "bundle_b", "checks": []},
            ],
        }

        with pytest.raises(click.BadParameter, match=r"Available bundles: bundle_a, bundle_b"):
            _apply_overwrites_to_dict(config_dict, [("check_bundles.unknown.table", "x")])

    def test_apply_overwrites_check_index_out_of_range(self) -> None:
        """Test that overwrite raises error when check index is out of range."""
        config_dict = {
            "name": "test_config",
            "database_setup": "",
            "database_accessor": "memory",
            "defaults": {},
            "check_bundles": [
                {
                    "name": "my_bundle",
                    "checks": [
                        {"check_type": "CountCheck", "table": "t", "check_column": "c"},
                    ],
                },
            ],
        }

        # Bundle has 1 check, index 5 is out of range
        with pytest.raises(click.BadParameter, match=r"Check index 5 out of range.*has 1 checks"):
            _apply_overwrites_to_dict(config_dict, [("check_bundles.my_bundle.5.table", "other")])

    def test_apply_overwrites_check_index_zero_on_empty_bundle(self) -> None:
        """Test that overwrite raises error when bundle has no checks."""
        config_dict = {
            "name": "test_config",
            "database_setup": "",
            "database_accessor": "memory",
            "defaults": {},
            "check_bundles": [
                {
                    "name": "empty_bundle",
                    "checks": [],
                },
            ],
        }

        with pytest.raises(click.BadParameter, match=r"Check index 0 out of range.*has 0 checks"):
            _apply_overwrites_to_dict(config_dict, [("check_bundles.empty_bundle.0.table", "x")])

    def test_cli_error_bundle_not_found(self, runner: CliRunner, tmp_path: Path) -> None:
        """Test CLI shows error when bundle doesn't exist."""
        config_yaml = dedent("""\
            name: test_config
            database_setup: ""
            database_accessor: memory

            defaults:
              monitor_only: true

            check_bundles:
              - name: orders
                checks:
                  - check_type: CountCheck
                    table: test_table
                    check_column: id
                    lower_threshold: 0
                    upper_threshold: 100
            """)
        config_path = tmp_path / "test_config.yaml"
        config_path.write_text(config_yaml)

        result = runner.invoke(
            cli,
            ["print", "--config_path", str(config_path), "-o", "check_bundles.nonexistent.table=x"],
        )
        assert result.exit_code != 0
        assert "Bundle 'nonexistent' not found" in result.output
        assert "Available bundles: orders" in result.output

    def test_cli_error_check_index_out_of_range(self, runner: CliRunner, tmp_path: Path) -> None:
        """Test CLI shows error when check index is out of range."""
        config_yaml = dedent("""\
            name: test_config
            database_setup: ""
            database_accessor: memory

            defaults:
              monitor_only: true

            check_bundles:
              - name: orders
                checks:
                  - check_type: CountCheck
                    table: test_table
                    check_column: id
                    lower_threshold: 0
                    upper_threshold: 100
            """)
        config_path = tmp_path / "test_config.yaml"
        config_path.write_text(config_yaml)

        result = runner.invoke(
            cli,
            ["print", "--config_path", str(config_path), "-o", "check_bundles.orders.5.table=x"],
        )
        assert result.exit_code != 0
        assert "Check index 5 out of range" in result.output
        assert "has 1 checks" in result.output

    def test_cli_error_bundle_not_found_run_command(self, runner: CliRunner, tmp_path: Path) -> None:
        """Test run command shows error when bundle doesn't exist."""
        config_yaml = dedent("""\
            name: test_config
            database_setup: ""
            database_accessor: memory

            defaults:
              monitor_only: true

            check_bundles:
              - name: my_bundle
                checks:
                  - check_type: CountCheck
                    table: test_table
                    check_column: id
                    lower_threshold: 0
                    upper_threshold: 100
            """)
        config_path = tmp_path / "test_config.yaml"
        config_path.write_text(config_yaml)

        result = runner.invoke(
            cli,
            ["run", "--config_path", str(config_path), "-o", "check_bundles.wrong_name.filters.date=today"],
        )
        assert result.exit_code != 0
        assert "Bundle 'wrong_name' not found" in result.output
        assert "Available bundles: my_bundle" in result.output


class TestDatabaseSetupVariables:
    """Tests for the database_setup_variable functionality."""

    def test_parse_variables_valid(self) -> None:
        """Test parsing valid variable arguments."""
        variables = ("PROJECT_ID=my-project", "DATASET=analytics")
        result = _parse_variables(variables)
        assert result == {"PROJECT_ID": "my-project", "DATASET": "analytics"}

    def test_parse_variables_with_spaces(self) -> None:
        """Test parsing variables with spaces around key/value."""
        variables = ("PROJECT_ID = my-project",)
        result = _parse_variables(variables)
        assert result == {"PROJECT_ID": "my-project"}

    def test_parse_variables_value_with_equals(self) -> None:
        """Test parsing variables where value contains equals sign."""
        variables = ("CONFIG=key=value",)
        result = _parse_variables(variables)
        assert result == {"CONFIG": "key=value"}

    def test_parse_variables_invalid_format(self) -> None:
        """Test parsing invalid variable format raises error."""
        variables = ("invalid_no_equals",)
        with pytest.raises(click.BadParameter, match="Invalid variable format"):
            _parse_variables(variables)

    def test_parse_variables_empty(self) -> None:
        """Test parsing empty variables."""
        result = _parse_variables(())
        assert result == {}

    def test_run_help_shows_database_setup_variable_option(self, runner: CliRunner) -> None:
        """Test that run command help shows database_setup_variable option."""
        result = runner.invoke(cli, ["run", "--help"])
        assert result.exit_code == 0
        assert "--database_setup_variable" in result.output or "-dsv" in result.output

    def test_print_help_shows_database_setup_variable_option(self, runner: CliRunner) -> None:
        """Test that print command help shows database_setup_variable option."""
        result = runner.invoke(cli, ["print", "--help"])
        assert result.exit_code == 0
        assert "--database_setup_variable" in result.output or "-dsv" in result.output

    def test_print_with_database_setup_variable(self, runner: CliRunner, tmp_path: Path) -> None:
        """Test print command with database_setup_variable option."""
        config_yaml = dedent("""\
            name: test_config
            database_setup: |
              INSTALL bigquery;
              LOAD bigquery;
              ATTACH 'project=${PROJECT_ID}' AS bq (TYPE bigquery);
            database_accessor: bq

            defaults:
              monitor_only: true

            check_bundles:
              - name: test_bundle
                checks:
                  - check_type: CountCheck
                    table: test_table
                    check_column: id
                    lower_threshold: 0
                    upper_threshold: 100
            """)
        config_path = tmp_path / "test_config.yaml"
        config_path.write_text(config_yaml)

        result = runner.invoke(
            cli,
            [
                "print",
                "--show-secrets",
                "--config_path",
                str(config_path),
                "--format",
                "json",
                "-dsv",
                "PROJECT_ID=my-gcp-project",
            ],
        )
        assert result.exit_code == 0
        # Verify the variable was substituted
        assert "my-gcp-project" in result.output
        assert "${PROJECT_ID}" not in result.output
        # Parse JSON and verify
        parsed = json.loads(result.output)
        assert "project=my-gcp-project" in parsed["database_setup"]

    def test_print_with_multiple_database_setup_variables(self, runner: CliRunner, tmp_path: Path) -> None:
        """Test print command with multiple database_setup_variable options."""
        config_yaml = dedent("""\
            name: test_config
            database_setup: |
              ATTACH 'project=${PROJECT_ID}' AS ${ACCESSOR} (TYPE bigquery);
            database_accessor: bq

            defaults:
              monitor_only: true

            check_bundles:
              - name: test_bundle
                checks:
                  - check_type: CountCheck
                    table: test_table
                    check_column: id
                    lower_threshold: 0
                    upper_threshold: 100
            """)
        config_path = tmp_path / "test_config.yaml"
        config_path.write_text(config_yaml)

        result = runner.invoke(
            cli,
            [
                "print",
                "--show-secrets",
                "--config_path",
                str(config_path),
                "--format",
                "json",
                "-dsv",
                "PROJECT_ID=prod-project",
                "-dsv",
                "ACCESSOR=bigquery_db",
            ],
        )
        assert result.exit_code == 0
        parsed = json.loads(result.output)
        assert "project=prod-project" in parsed["database_setup"]
        assert "bigquery_db" in parsed["database_setup"]

    def test_print_with_undefined_variable_shows_error(self, runner: CliRunner, tmp_path: Path) -> None:
        """Test print command with undefined variable shows error, or without --show-secrets a warning."""
        config_yaml = dedent("""\
            name: test_config
            database_setup: |
              ATTACH 'project=${PROJECT_ID}' AS bq;
            database_accessor: bq

            defaults:
              monitor_only: true

            check_bundles:
              - name: test_bundle
                checks:
                  - check_type: CountCheck
                    table: test_table
                    check_column: id
                    lower_threshold: 0
                    upper_threshold: 100
            """)
        config_path = tmp_path / "test_config.yaml"
        config_path.write_text(config_yaml)

        # Don't provide the required variable
        result = runner.invoke(
            cli,
            [
                "print",
                "--config_path",
                str(config_path),
                "--show-secrets",
            ],
        )
        assert result.exit_code != 0
        assert "PROJECT_ID" in result.output
        assert "not defined" in result.output
        result = runner.invoke(cli, ["print", "--config_path", str(config_path)])
        assert (result.exit_code, "Warning: database_setup's ${PROJECT_ID} isn't given" in result.output) == (0, True)

    def test_print_without_variables_when_none_needed(self, runner: CliRunner, tmp_path: Path) -> None:
        """Test print command works without variables when none are referenced."""
        config_yaml = dedent("""\
            name: test_config
            database_setup: |
              ATTACH 'mydb.duckdb' AS mydb;
            database_accessor: mydb

            defaults:
              monitor_only: true

            check_bundles:
              - name: test_bundle
                checks:
                  - check_type: CountCheck
                    table: test_table
                    check_column: id
                    lower_threshold: 0
                    upper_threshold: 100
            """)
        config_path = tmp_path / "test_config.yaml"
        config_path.write_text(config_yaml)

        result = runner.invoke(
            cli,
            [
                "print",
                "--config_path",
                str(config_path),
                "--format",
                "json",
            ],
        )
        assert result.exit_code == 0
        parsed = json.loads(result.output)
        assert "mydb.duckdb" in parsed["database_setup"]

    def test_run_with_invalid_variable_format(self, runner: CliRunner, tmp_path: Path) -> None:
        """Test run command with invalid variable format via CLI."""
        config_yaml = dedent("""\
            name: test_config
            database_setup: ""
            database_accessor: ""

            defaults:
              monitor_only: true

            check_bundles:
              - name: test_bundle
                checks:
                  - check_type: CountCheck
                    table: test_table
                    check_column: id
                    lower_threshold: 0
                    upper_threshold: 100
            """)
        config_path = tmp_path / "test_config.yaml"
        config_path.write_text(config_yaml)

        result = runner.invoke(
            cli,
            [
                "run",
                "--config_path",
                str(config_path),
                "-dsv",
                "invalid_no_equals",
            ],
        )
        assert result.exit_code != 0
        assert "Invalid variable format" in result.output

    def test_parse_env_variables_valid(self) -> None:
        """Test parsing valid environment variable string."""
        result = _parse_env_variables("PROJECT_ID=my-project,DATASET=analytics")
        assert result == {"PROJECT_ID": "my-project", "DATASET": "analytics"}

    def test_parse_env_variables_with_spaces(self) -> None:
        """Test parsing env variables with spaces."""
        result = _parse_env_variables("PROJECT_ID = my-project , DATASET = analytics")
        assert result == {"PROJECT_ID": "my-project", "DATASET": "analytics"}

    def test_parse_env_variables_empty_string(self) -> None:
        """Test parsing empty environment variable string."""
        result = _parse_env_variables("")
        assert result == {}

    def test_parse_env_variables_whitespace_only(self) -> None:
        """Test parsing whitespace-only environment variable string."""
        result = _parse_env_variables("   ")
        assert result == {}

    def test_parse_env_variables_invalid_format(self) -> None:
        """Test parsing invalid env variable format raises error."""
        with pytest.raises(click.ClickException, match="Invalid variable format"):
            _parse_env_variables("PROJECT_ID=value,invalid_no_equals")

    def test_parse_env_variables_trailing_comma(self) -> None:
        """Test parsing env variables with trailing comma."""
        result = _parse_env_variables("PROJECT_ID=value,")
        assert result == {"PROJECT_ID": "value"}

    def test_get_variables_with_env_only_cli(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Test getting variables from CLI only (no env var)."""
        monkeypatch.delenv(DATABASE_SETUP_VARIABLES_ENV, raising=False)
        result = _get_variables_with_env(("PROJECT_ID=cli-value",))
        assert result == {"PROJECT_ID": "cli-value"}

    def test_get_variables_with_env_only_env(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Test getting variables from environment only (no CLI)."""
        monkeypatch.setenv(DATABASE_SETUP_VARIABLES_ENV, "PROJECT_ID=env-value")
        result = _get_variables_with_env(())
        assert result == {"PROJECT_ID": "env-value"}

    def test_get_variables_with_env_cli_overrides_env(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Test that CLI variables override environment variables."""
        monkeypatch.setenv(DATABASE_SETUP_VARIABLES_ENV, "PROJECT_ID=env-value,DATASET=env-dataset")
        result = _get_variables_with_env(("PROJECT_ID=cli-value",))
        assert result == {"PROJECT_ID": "cli-value", "DATASET": "env-dataset"}

    def test_get_variables_with_env_combined(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Test combining env and CLI variables."""
        monkeypatch.setenv(DATABASE_SETUP_VARIABLES_ENV, "PROJECT_ID=env-project")
        result = _get_variables_with_env(("DATASET=cli-dataset",))
        assert result == {"PROJECT_ID": "env-project", "DATASET": "cli-dataset"}

    def test_print_with_env_variable(self, runner: CliRunner, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        """Test print command with environment variable."""
        monkeypatch.setenv(DATABASE_SETUP_VARIABLES_ENV, "PROJECT_ID=env-gcp-project")
        config_yaml = dedent("""\
            name: test_config
            database_setup: |
              ATTACH 'project=${PROJECT_ID}' AS bq;
            database_accessor: bq

            defaults:
              monitor_only: true

            check_bundles:
              - name: test_bundle
                checks:
                  - check_type: CountCheck
                    table: test_table
                    check_column: id
                    lower_threshold: 0
                    upper_threshold: 100
            """)
        config_path = tmp_path / "test_config.yaml"
        config_path.write_text(config_yaml)

        result = runner.invoke(
            cli,
            [
                "print",
                "--show-secrets",
                "--config_path",
                str(config_path),
                "--format",
                "json",
            ],
        )
        assert result.exit_code == 0
        parsed = json.loads(result.output)
        assert "project=env-gcp-project" in parsed["database_setup"]

    def test_print_cli_overrides_env_variable(
        self,
        runner: CliRunner,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Test that CLI variable overrides environment variable."""
        monkeypatch.setenv(DATABASE_SETUP_VARIABLES_ENV, "PROJECT_ID=env-project")
        config_yaml = dedent("""\
            name: test_config
            database_setup: |
              ATTACH 'project=${PROJECT_ID}' AS bq;
            database_accessor: bq

            defaults:
              monitor_only: true

            check_bundles:
              - name: test_bundle
                checks:
                  - check_type: CountCheck
                    table: test_table
                    check_column: id
                    lower_threshold: 0
                    upper_threshold: 100
            """)
        config_path = tmp_path / "test_config.yaml"
        config_path.write_text(config_yaml)

        result = runner.invoke(
            cli,
            [
                "print",
                "--show-secrets",
                "--config_path",
                str(config_path),
                "--format",
                "json",
                "-dsv",
                "PROJECT_ID=cli-project",
            ],
        )
        assert result.exit_code == 0
        parsed = json.loads(result.output)
        # CLI should override env
        assert "project=cli-project" in parsed["database_setup"]
        assert "env-project" not in parsed["database_setup"]


def test_setup_reports_an_impossible_date_as_an_invalid_configuration(tmp_path: Path) -> None:
    """A date that doesn't exist is a config error (exit 2) in `koality setup`, as in the other commands."""
    config_path = tmp_path / "checks.yaml"
    config_path.write_text("name: x\nextensions: [httpfs]\ndefaults: {filters: {d: {column: d, value: 2023-02-30}}}\n")

    result = CliRunner().invoke(cli, ["setup", "--config_path", str(config_path)])

    assert result.exit_code == EXIT_ERROR
    assert "is invalid" in result.output
    assert "Traceback" not in result.output


@pytest.mark.parametrize(
    "config",
    [
        {"check_bundles": ["just-a-string"]},
        {"check_bundles": None},
        {"check_bundles": [{"name": ["b"]}]},
        {"check_bundles": [{"name": "b", "checks": "oops"}]},
        {"check_bundles": [{"name": "b", "checks": ["oops"]}]},
        {"defaults": "oops"},
        {"defaults": {"filters": "oops"}},
    ],
    ids=["text bundle", "no bundles", "list bundle name", "text checks", "text check", "text defaults", "text filters"],
)
def test_overwrites_leave_what_isnt_a_mapping_to_validation(config: dict) -> None:
    """A malformed part isn't changed, so the config's validation reports it, not a crash.

    An AttributeError or TypeError escaped before (https://github.com/ottogroup/koality/issues/342).
    """
    ((key, malformed),) = config.items()
    before = repr(malformed)

    _apply_overwrites_to_dict(config, [("filters.date", "1")])
    if key == "check_bundles":
        # E.g. no such bundle or check: a clear error, not a crash
        with contextlib.suppress(click.BadParameter):
            _apply_overwrites_to_dict(config, [("check_bundles.b.0.table", "t")])

    assert repr(config[key]) == before


@pytest.mark.parametrize(
    ("config", "path"),
    [
        ({"defaults": {"filters": None}}, "date"),
        ({"defaults": {"filters": ["date"]}}, "date"),
        ({"defaults": {"filters": "partition_date"}}, "date"),
        ({"check_bundles": [{"name": "b", "checks": [{"filters": None}]}]}, "check_bundles.b.0.date"),
    ],
    ids=["null filters", "list filters", "text filters", "null check filters"],
)
def test_filter_name_overwrites_leave_filters_that_arent_a_mapping_to_validation(config: dict, path: str) -> None:
    """`-o <filter name>=value` leaves filters that aren't a mapping to validation, rather than crashing.

    A TypeError escaped before (https://github.com/ottogroup/koality/issues/342).
    """
    target = config["check_bundles"][0]["checks"][0] if "check_bundles" in config else config["defaults"]
    before = repr(target["filters"])

    _apply_overwrites_to_dict(config, [(path, "1")])

    assert repr(target["filters"]) == before


@pytest.mark.parametrize(
    ("config", "path", "message"),
    [
        (
            {"defaults": {"identifier_format": "column_name"}},
            "defaults.identifier_format.x",
            "Can't set defaults.identifier_format.x: identifier_format is a str, not a mapping",
        ),
        (
            {"check_bundles": [{"name": "b", "checks": [{"check_type": "CountCheck"}]}]},
            "check_bundles.b.0.filters.date.value.x",
            r"Can't set check_bundles.b.0.filters.date.value.x: a filter's field \(filters.date.value\) has no parts",
        ),
        (
            {"defaults": {"alerts": [{"type": "slack", "url": "https://hooks.slack.com/services/secret"}]}},
            "defaults.alerts.0.url",
            "^Can't set defaults.alerts.0.url: alerts is a list, not a mapping$",
        ),
        (
            {"check_bundles": [{"name": "b", "checks": [{"check_type": "CountCheck"}]}]},
            "check_bundles.b.0",
            "Can't set check_bundles.b.0: it names no field",
        ),
    ],
    ids=["into text", "past a filter's field", "into a list, without its value", "no field"],
)
def test_an_overwrite_that_cant_be_set_is_an_error(config: dict, path: str, message: str) -> None:
    """Not dropped without a word, so the user doesn't believe it applied.

    https://github.com/ottogroup/koality/issues/344
    """
    with pytest.raises(click.BadParameter, match=message):
        _apply_overwrites_to_dict(config, [(path, "1")])


def test_an_overwrite_that_cant_be_set_fails_the_command(runner: CliRunner, valid_config_file: Path) -> None:
    """The CLI reports it as a bad parameter (exit code 2), before running anything."""
    result = runner.invoke(
        cli,
        ["validate", "--config_path", str(valid_config_file), "-o", "defaults.monitor_only.x=1"],
    )

    assert result.exit_code == EXIT_ERROR
    assert "Can't set defaults.monitor_only.x: monitor_only is a bool, not a mapping" in result.output


def _print(runner: CliRunner, config_path: Path, *args: str) -> click.testing.Result:
    return runner.invoke(cli, ["print", "--config_path", str(config_path), *args])


@pytest.mark.parametrize(("value", "expected"), [("on", True), ("off", False), ("yes", True), ("0", False)])
def test_a_boolean_overwrite_is_read_as_the_config_reads_it(
    runner: CliRunner,
    valid_config_file: Path,
    value: str,
    expected: bool,  # noqa: FBT001
) -> None:
    """Also monitor_only and parse_as_date, which were false for anything but true, 1 or yes."""
    result = _print(runner, valid_config_file, "--format", "json", "-o", f"monitor_only={value}")

    assert result.exit_code == 0, result.output
    assert json.loads(result.output)["defaults"]["monitor_only"] is expected


@pytest.mark.parametrize("path", ["monitor_only", "filters.day.parse_as_date"])
def test_a_typo_in_a_boolean_overwrite_is_an_error(runner: CliRunner, valid_config_file: Path, path: str) -> None:
    """Not false, which for a trial run makes the checks fail it (https://github.com/ottogroup/koality/issues/437)."""
    day = ("-o", "filters.day.column=d", "-o", "filters.day.value=2024-01-10")
    assert _print(runner, valid_config_file, *day, "-o", f"{path}=true").exit_code == 0

    result = _print(runner, valid_config_file, *day, "-o", f"{path}=treu")

    assert result.exit_code == EXIT_ERROR
    assert f"{path.rpartition('.')[2]}\n  Input should be a valid boolean" in result.output


def test_a_superscript_digit_overwrite_is_a_validation_error(runner: CliRunner, valid_config_file: Path) -> None:
    """isdigit() is true for "²", int() rejects it (https://github.com/ottogroup/koality/issues/435)."""
    result = _print(runner, valid_config_file, "-o", "check_bundles.test_bundle.0.lower_threshold=²")

    assert result.exit_code == EXIT_ERROR
    assert "Traceback" not in result.output
    assert "lower_threshold" in result.output


@pytest.mark.parametrize(
    ("content", "message"),
    [
        (VALID_CONFIG.replace("monitor_only: true", "filters: {d: {column: d, value: 2023-02-30}}"), "is invalid"),
        (VALID_CONFIG.encode() + "# caf\xe9\n".encode("latin-1"), "could not be read"),
    ],
    ids=["nonexistent date", "not UTF-8"],
)
def test_run_reports_a_config_it_cant_read_without_a_traceback(
    runner: CliRunner,
    tmp_path: Path,
    content: str | bytes,
    message: str,
) -> None:
    """As validate does (https://github.com/ottogroup/koality/issues/435)."""
    config_path = tmp_path / "checks.yaml"
    if isinstance(content, bytes):
        config_path.write_bytes(content)
    else:
        config_path.write_text(content)

    result = runner.invoke(cli, ["run", "--config_path", str(config_path)])

    assert result.exit_code == EXIT_ERROR
    assert message in result.output
    assert "Traceback" not in result.output


def test_print_json_reads_back_with_open_thresholds(runner: CliRunner, tmp_path: Path) -> None:
    """An open threshold is 1e999, not null, which koality rejects (https://github.com/ottogroup/koality/issues/436).

    Also a check's open threshold overriding a finite default, which leaving it out would lose.
    """
    config_path = tmp_path / "checks.yaml"
    config_path.write_text(
        VALID_CONFIG.replace("monitor_only: true", "lower_threshold: 1").replace(
            "lower_threshold: 0",
            "lower_threshold: -.inf",
        ),
    )

    result = _print(runner, config_path, "--format", "json")
    assert result.exit_code == 0, result.output
    printed = tmp_path / "printed.json"
    printed.write_text(result.output)
    check = json.loads(result.output)["check_bundles"][0]["checks"][0]

    assert (check["lower_threshold"], check["upper_threshold"]) == (float("-inf"), 100)
    reread = _print(runner, printed, "--format", "json")
    assert reread.exit_code == 0, reread.output
    assert reread.output == result.output


def test_a_check_level_overwrite_sets_a_field_of_a_nested_mapping() -> None:
    """Not a filter named like the field (https://github.com/ottogroup/koality/issues/438)."""
    config = {"check_bundles": [{"name": "b", "checks": [{"check_type": "CountCheck"}]}]}

    _apply_overwrites_to_dict(
        config,
        [
            ("check_bundles.b.0.diagnostics.sample_size", "5"),
            ("check_bundles.b.0.adaptive_thresholds.min_history", "3"),
        ],
    )

    assert config["check_bundles"][0]["checks"][0] == {
        "check_type": "CountCheck",
        "diagnostics": {"sample_size": 5},
        "adaptive_thresholds": {"min_history": 3},
    }


def test_an_overwrite_addresses_a_bundle_whose_name_has_dots() -> None:
    """The longest bundle name the path starts with (https://github.com/ottogroup/koality/issues/441)."""
    config = {"check_bundles": [{"name": "sales", "checks": [{}]}, {"name": "sales.orders", "checks": [{}]}]}

    _apply_overwrites_to_dict(
        config,
        [("check_bundles.sales.orders.0.lower_threshold", "1"), ("check_bundles.sales.0.lower_threshold", "2")],
    )

    assert [bundle["checks"][0] for bundle in config["check_bundles"]] == [
        {"lower_threshold": 2},
        {"lower_threshold": 1},
    ]


def test_a_run_that_stops_before_its_checks_removes_an_earlier_report(
    runner: CliRunner,
    tmp_path: Path,
) -> None:
    """A CI step publishing it "always" mustn't show the old one (https://github.com/ottogroup/koality/issues/442)."""
    config_path = tmp_path / "checks.yaml"
    config_path.write_text(VALID_CONFIG.replace("CREATE TABLE", "CREATE TABLE OOPS"))
    report = tmp_path / "report.xml"
    report.write_text("<testsuites/>")

    result = runner.invoke(
        cli,
        ["run", "--config_path", str(config_path), "--format", "junit", "--output", str(report)],
    )

    assert result.exit_code == EXIT_ERROR
    assert not report.exists()


def test_an_overwrite_naming_two_bundles_is_an_error() -> None:
    """Bundles v1 and v1.2: check_bundles.v1.2.x could be v1's check 2 or v1.2's defaults."""
    config = {"check_bundles": [{"name": "v1", "checks": [{}, {}, {}]}, {"name": "v1.2", "checks": [{}]}]}

    with pytest.raises(click.BadParameter, match=r"read with the bundles 'v1\.2' and 'v1'"):
        _apply_overwrites_to_dict(config, [("check_bundles.v1.2.lower_threshold", "5")])


def test_run_doesnt_remove_what_output_links_to(runner: CliRunner, tmp_path: Path) -> None:
    """E.g. /dev/stdout: only a regular file is removed."""
    config_path = tmp_path / "checks.yaml"
    config_path.write_text(VALID_CONFIG.replace("CREATE TABLE", "CREATE TABLE OOPS"))
    target = tmp_path / "target.xml"
    target.write_text("<testsuites/>")
    link = tmp_path / "report.xml"
    link.symlink_to(target)

    result = runner.invoke(cli, ["run", "--config_path", str(config_path), "--format", "junit", "--output", str(link)])

    assert result.exit_code == EXIT_ERROR
    assert link.is_symlink()
    assert target.exists()


def test_an_index_followed_by_another_index_isnt_a_checks_field() -> None:
    """Bundles v1 (3 checks) and v1.2: check_bundles.v1.2.0.table is v1.2's check 0, not v1's check 2."""
    config = {"check_bundles": [{"name": "v1", "checks": [{}, {}, {}]}, {"name": "v1.2", "checks": [{}]}]}

    _apply_overwrites_to_dict(config, [("check_bundles.v1.2.0.table", "x")])

    assert config["check_bundles"][1]["checks"][0] == {"table": "x"}


def test_run_doesnt_remove_its_config_given_as_output(runner: CliRunner, tmp_path: Path) -> None:
    """A slip such as --output checks.yaml mustn't delete the configuration before it's read."""
    config_path = tmp_path / "checks.yaml"
    config_path.write_text(VALID_CONFIG.replace("CREATE TABLE", "CREATE TABLE OOPS"))

    runner.invoke(cli, ["run", "--config_path", str(config_path), "--format", "json", "--output", str(config_path)])

    assert config_path.exists()


def test_print_json_rejects_a_nan(runner: CliRunner, tmp_path: Path) -> None:
    """Pydantic would write null, which a filter reads as IS NULL."""
    config_path = tmp_path / "checks.yaml"
    config_path.write_text(VALID_CONFIG.replace("monitor_only: true", "filters: {x: {column: x, value: .nan}}"))

    result = _print(runner, config_path, "--format", "json")

    assert result.exit_code == EXIT_ERROR
    assert "NaN" in result.output


def test_an_unknown_dotted_bundle_is_named_as_typed() -> None:
    """Not only its first part."""
    config = {"check_bundles": [{"name": "sales.orders", "checks": [{}]}]}

    with pytest.raises(click.BadParameter, match=r"Bundle 'sales\.ordrs' not found"):
        _apply_overwrites_to_dict(config, [("check_bundles.sales.ordrs.0.table", "x")])


def test_a_check_level_overwrite_sets_a_table_filter() -> None:
    """As filters.<name>: the value stays text (0123), the filter a mapping."""
    config = {"check_bundles": [{"name": "b", "checks": [{"filters_left": {"shop": {"column": "s"}}}]}]}

    _apply_overwrites_to_dict(config, [("check_bundles.b.0.filters_left.shop", "0123")])

    assert config["check_bundles"][0]["checks"][0]["filters_left"] == {"shop": {"column": "s", "value": "0123"}}


def test_run_doesnt_remove_its_config_by_another_name(runner: CliRunner, tmp_path: Path) -> None:
    """E.g. in another case on a case-insensitive file system (macOS by default), where it's the same file."""
    config_path = tmp_path / "checks.yaml"
    config_path.write_text(VALID_CONFIG.replace("CREATE TABLE", "CREATE TABLE OOPS"))
    other_name = tmp_path / "CHECKS.yaml"

    runner.invoke(cli, ["run", "--config_path", str(config_path), "--format", "json", "--output", str(other_name)])

    assert config_path.exists()


def test_a_defaults_filter_named_like_the_next_part_isnt_a_reading() -> None:
    """Bundles sales (a defaults filter eu) and sales.eu: sales.eu.0.x can only be sales.eu's check 0."""
    config = {
        "check_bundles": [
            {"name": "sales", "defaults": {"filters": {"eu": {"column": "r"}}}, "checks": [{}]},
            {"name": "sales.eu", "checks": [{}]},
        ],
    }

    _apply_overwrites_to_dict(config, [("check_bundles.sales.eu.0.lower_threshold", "1")])

    assert config["check_bundles"][1]["checks"][0] == {"lower_threshold": 1}


def test_a_global_defaults_filter_isnt_a_bundles_field() -> None:
    """Bundles v1 (3 checks) and v1.2, a filter shop in the global defaults: v1.2.shop is v1's check 2's.

    Not ambiguous, though v1.2 takes it without such a check (https://github.com/ottogroup/koality/issues/805).
    """
    config = {
        "defaults": {"filters": {"shop": {"column": "s"}}},
        "check_bundles": [{"name": "v1", "checks": [{}, {}, {}]}, {"name": "v1.2", "checks": [{}]}],
    }

    _apply_overwrites_to_dict(config, [("check_bundles.v1.2.shop", "X")])

    assert config["check_bundles"][0]["checks"][2] == {"filters": {"shop": {"value": "X"}}}

    config["check_bundles"][0]["checks"] = [{}]
    _apply_overwrites_to_dict(config, [("check_bundles.v1.2.shop", "X")])

    assert config["check_bundles"][1]["defaults"] == {"filters": {"shop": {"value": "X"}}}


def test_a_bundle_path_without_a_settable_reading_leaves_something_to_set() -> None:
    """Bundles a and a.b: a.b.x (x no field) is read with a, which reports it, not with a.b and nothing to set."""
    config = {"check_bundles": [{"name": "a", "checks": [{}]}, {"name": "a.b", "checks": [{}]}]}

    _apply_overwrites_to_dict(config, [("check_bundles.a.b", "2024-01-01")])

    assert config["check_bundles"][0]["defaults"] == {"b": "2024-01-01"}


@pytest.mark.parametrize(
    ("key", "inherited", "path", "expected"),
    [
        (
            "filters_left",
            {"day": {"column": "d", "type": "date"}, "shop": {"column": "s", "value": "A"}},
            "filters_left.shop",
            {"day": {"column": "d", "type": "date"}, "shop": {"column": "s", "value": "X"}},
        ),
        ("diagnostics", {"key_columns": ["id"], "sample_size": 3}, "diagnostics.sample_size", None),
    ],
)
def test_a_check_level_overwrite_keeps_the_rest_of_an_inherited_mapping(
    key: str,
    inherited: dict,
    path: str,
    expected: dict | None,
) -> None:
    """The defaults merge such a mapping whole, so the check gets the inherited one with the field set."""
    config = {"check_bundles": [{"name": "b", "defaults": {key: inherited}, "checks": [{}]}]}

    _apply_overwrites_to_dict(config, [(f"check_bundles.b.0.{path}", "5" if key == "diagnostics" else "X")])

    own = config["check_bundles"][0]["checks"][0][key]
    assert own == (expected or {"key_columns": ["id"], "sample_size": 5})
    assert config["check_bundles"][0]["defaults"][key] == inherited


@pytest.mark.parametrize(
    ("key", "inherited", "path", "value", "expected"),
    [
        (
            "filters_right",
            {"day": {"column": "d", "type": "date"}, "shop": {"column": "s", "value": "A"}},
            "filters_right.shop",
            "X",
            {"day": {"column": "d", "type": "date"}, "shop": {"column": "s", "value": "X"}},
        ),
        ("diagnostics", {"key_columns": ["id"], "sample_size": 3}, "diagnostics.sample_size", "5", None),
        ("diagnostics", False, "diagnostics.sample_size", "5", {"enabled": False, "sample_size": 5}),
    ],
)
def test_a_bundle_level_overwrite_keeps_the_rest_of_an_inherited_mapping(
    key: str,
    inherited: dict | bool,  # noqa: FBT001
    path: str,
    value: str,
    expected: dict | None,
) -> None:
    """As a check-level one, from the global defaults (https://github.com/ottogroup/koality/issues/469)."""
    config = {"defaults": {key: inherited}, "check_bundles": [{"name": "b", "checks": [{}]}]}

    _apply_overwrites_to_dict(config, [(f"check_bundles.b.{path}", value)])

    own = config["check_bundles"][0]["defaults"][key]
    assert own == (expected or {"key_columns": ["id"], "sample_size": 5})
    assert config["defaults"][key] == inherited


@pytest.mark.parametrize("reverse", [False, True])
def test_an_inherited_mapping_has_the_global_overwrite_whatever_the_order(reverse: bool) -> None:  # noqa: FBT001
    """Global overwrites apply before bundles' and checks' (https://github.com/ottogroup/koality/issues/493)."""
    config = {
        "defaults": {"diagnostics": {"sample_size": 3}},
        "check_bundles": [{"name": "b", "checks": [{}]}, {"name": "c", "checks": [{}]}],
    }
    overwrites = [
        ("check_bundles.c.0.diagnostics.sample_size", "7"),
        ("check_bundles.b.diagnostics.sample_size", "5"),
        ("diagnostics.key_columns", "id"),
    ]

    _apply_overwrites_to_dict(config, overwrites[::-1] if reverse else overwrites)

    assert config["check_bundles"][0]["defaults"]["diagnostics"] == {"sample_size": 5, "key_columns": ["id"]}
    assert config["check_bundles"][1]["checks"][0]["diagnostics"] == {"sample_size": 7, "key_columns": ["id"]}


def test_a_check_level_overwrite_has_its_bundles_overwrite_whatever_the_order() -> None:
    """A bundle's overwrites apply before its checks' (https://github.com/ottogroup/koality/issues/493)."""
    config = {"check_bundles": [{"name": "b", "checks": [{}]}]}

    _apply_overwrites_to_dict(
        config,
        [("check_bundles.b.0.diagnostics.sample_size", "7"), ("check_bundles.b.diagnostics.key_columns", "id")],
    )

    assert config["check_bundles"][0]["checks"][0]["diagnostics"] == {"key_columns": ["id"], "sample_size": 7}


def test_overwrites_of_the_same_path_apply_in_their_order() -> None:
    """Within a level, the last one wins."""
    config = {"check_bundles": [{"name": "b", "checks": [{}]}]}

    _apply_overwrites_to_dict(
        config,
        [
            ("check_bundles.b.0.lower_threshold", "1"),
            ("monitor_only", "true"),
            ("check_bundles.b.0.lower_threshold", "2"),
        ],
    )

    assert config["check_bundles"][0]["checks"][0] == {"lower_threshold": 2}


def test_a_bundle_level_overwrite_keeps_its_own_mapping() -> None:
    """A bundle's own mapping isn't replaced with the global one."""
    config = {
        "defaults": {"diagnostics": {"key_columns": ["id"]}},
        "check_bundles": [{"name": "b", "defaults": {"diagnostics": {"key_columns": ["k"]}}, "checks": [{}]}],
    }

    _apply_overwrites_to_dict(config, [("check_bundles.b.diagnostics.sample_size", "5")])

    assert config["check_bundles"][0]["defaults"]["diagnostics"] == {"key_columns": ["k"], "sample_size": 5}


def test_a_check_level_overwrite_doesnt_bring_back_what_its_bundle_turned_off() -> None:
    """The bundle's `diagnostics: false` is what the check inherits, not the global defaults' mapping."""
    config = {
        "defaults": {"diagnostics": {"key_columns": ["id"], "sample_size": 3}},
        "check_bundles": [{"name": "b", "defaults": {"diagnostics": False}, "checks": [{}]}],
    }

    _apply_overwrites_to_dict(config, [("check_bundles.b.0.diagnostics.sample_size", "5")])

    assert config["check_bundles"][0]["checks"][0] == {"diagnostics": {"enabled": False, "sample_size": 5}}


@pytest.mark.parametrize("off", ["false", "off", "NO", "0"])
@pytest.mark.parametrize(
    ("turned_off", "path"),
    [
        ("diagnostics", "check_bundles.b.diagnostics.sample_size"),
        ("diagnostics", "check_bundles.b.0.diagnostics.sample_size"),
        ("check_bundles.b.diagnostics", "check_bundles.b.0.diagnostics.sample_size"),
    ],
)
def test_an_overwrite_into_diagnostics_keeps_them_off_as_an_overwrite_turned_them(
    off: str,
    turned_off: str,
    path: str,
) -> None:
    """An overwrite leaves `false` as text, as the config reads it (https://github.com/ottogroup/koality/issues/516)."""
    config = {
        "name": "x",
        "database_setup": "",
        "database_accessor": "",
        "defaults": {},
        "check_bundles": [
            {
                "name": "b",
                "checks": [{"check_type": "CountCheck", "table": "t", "check_column": "*", "lower_threshold": 1}],
            },
        ],
    }

    _apply_overwrites_to_dict(config, [(path, "5"), (turned_off, off)])

    diagnostics = Config.model_validate(config).check_bundles[0].checks[0].diagnostics
    assert diagnostics.enabled is False
    assert diagnostics.sample_size == 5


@pytest.mark.parametrize(
    ("value", "expected"),
    [(False, True), ("off", True), (0, True), (True, False), ("on", False), ("maybe", False), (None, False)],
)
def test_reads_as_false_as_the_config_reads_a_boolean(value: object, expected: bool) -> None:  # noqa: FBT001
    """Not false for a value the config wouldn't read as a boolean (https://github.com/ottogroup/koality/issues/516)."""
    assert _reads_as_false(value) is expected


def test_an_overwrite_into_diagnostics_turned_on_by_an_overwrite_inherits_nothing() -> None:
    """`on` as text isn't a mapping to inherit nor diagnostics turned off: the check's own mapping stays as set."""
    config = {
        "name": "x",
        "database_setup": "",
        "database_accessor": "",
        "defaults": {},
        "check_bundles": [
            {
                "name": "b",
                "checks": [{"check_type": "CountCheck", "table": "t", "check_column": "*", "lower_threshold": 1}],
            },
        ],
    }

    _apply_overwrites_to_dict(config, [("check_bundles.b.0.diagnostics.sample_size", "5"), ("diagnostics", "on")])

    assert config["check_bundles"][0]["checks"][0]["diagnostics"] == {"sample_size": 5}


def test_an_overwrite_sets_a_list_of_names_separated_by_commas() -> None:
    """As drop_filters, e.g. tags, which `--tag` then selects (https://github.com/ottogroup/koality/issues/636)."""
    config = {
        "name": "x",
        "check_bundles": [
            {
                "name": "b",
                "checks": [{"check_type": "DuplicateCheck", "table": "t", "check_column": "a", "lower_threshold": 0}],
            },
        ],
    }

    _apply_overwrites_to_dict(
        config,
        [
            # Also as YAML's list, without its brackets and quotes in the names
            ("defaults.tags", ' [nightly, "slow"] '),
            ("check_bundles.b.tags", ""),
            ("check_bundles.b.0.check_columns", "a,b"),
            ("check_bundles.b.0.diagnostics.key_columns", "id"),
            ("check_bundles.b.0.extra_info", "2024"),
            # A column of a mapping of columns, which isn't a list of names' field
            ("check_bundles.b.0.cast.tags", "VARCHAR"),
        ],
    )

    assert config["defaults"]["tags"] == ["nightly", "slow"]
    assert config["check_bundles"][0]["defaults"]["tags"] == []
    check = config["check_bundles"][0]["checks"][0]
    assert (check["check_columns"], check["diagnostics"]["key_columns"]) == (["a", "b"], ["id"])
    # Text and numbers as before
    assert check["extra_info"] == "2024"
    assert check["cast"] == {"tags": "VARCHAR"}
    validated = Config.model_validate(config).check_bundles[0].checks[0]
    assert (validated.tags, validated.check_columns) == ([], ["a", "b"])
    # A name as its text, and what isn't a list of names left to the validation
    for value, converted in (("[2024]", ["2024"]), ("[]", []), ("[a],[b]", "[a],[b]"), ("[[a]]", "[[a]]")):
        _apply_overwrites_to_dict(config, [("check_bundles.b.0.tags", value)])
        assert config["check_bundles"][0]["checks"][0]["tags"] == converted


def _overwritten_filters(overwrites: list[tuple[str, str]], **bundle: object) -> list[dict[str, object]]:
    """Return each check's filters' values after `overwrites`, as the config validates them."""
    config = {
        "name": "x",
        "database_setup": "",
        "database_accessor": "",
        "defaults": {
            "filters": {
                "shop": {"column": "shop", "value": "A", "type": "identifier"},
                "kind": {"column": "kind", "value": ["x"], "operator": "IN"},
                "note": {"column": "n", "value": "x"},
            },
        },
        "check_bundles": [
            {
                "name": "b",
                "checks": [
                    {"check_type": "CountCheck", "table": "t", "check_column": "*", "lower_threshold": 1},
                    {
                        "check_type": "CountCheck",
                        "table": "t",
                        "check_column": "*",
                        "lower_threshold": 1,
                        "drop_filters": ["shop"],
                    },
                ],
                **bundle,
            },
        ],
    }
    _apply_overwrites_to_dict(config, overwrites)
    checks = Config.model_validate(config).check_bundles[0].checks
    return [{name: spec.value for name, spec in check.filters.items()} for check in checks]


def test_an_overwrite_gives_a_filter_of_each_or_in_a_yaml_list() -> None:
    """As each check's filter, merged from the defaults, takes it (https://github.com/ottogroup/koality/issues/763)."""
    each = {"defaults": {"filters": {"shop": {"each": True}}}}

    # each set by the bundle, the value by the defaults; a check that drops it has its own
    first, second = _overwritten_filters(
        [
            ("shop", "[A, 'C,D']"),
            ("check_bundles.b.1.filters.shop.column", "name"),
            ("check_bundles.b.1.shop", "Smith, Inc"),
            ("kind", "y"),
        ],
        **each,
    )
    assert first == {"shop": ["A", "C,D"], "kind": ["y"], "note": "x"}
    assert second == {"kind": ["y"], "note": "x", "shop": "Smith, Inc"}
    # A filter of one value keeps its text, also one in brackets or with a comma
    (first, _) = _overwritten_filters([("shop", "[A, B]"), ("note", "[x, y]")])
    assert (first["shop"], first["note"]) == ("[A, B]", "[x, y]")
    assert type(first["shop"]) is str
    # Its operator or each set by an overwrite too
    (first, _) = _overwritten_filters([("filters.shop.operator", "IN"), ("shop", "[A, B]")])
    assert first["shop"] == ["A", "B"]
    # A comma may separate values or be part of one
    for value, error in (("A,C", r'ambiguous.*\["A", "C"\].*\["A,C"\]'), ("[A, [B]]", "isn't a YAML list")):
        with pytest.raises(ValidationError, match=error):
            _overwritten_filters([("shop", value)], **each)


def test_an_overwrite_the_defaults_take_otherwise_than_their_checks_is_read_by_the_checks() -> None:
    """The defaults' filter doesn't refuse a value its checks read as one, or don't read."""
    (first, second) = _overwritten_filters(
        [
            ("filters.shop.each", "true"),
            ("check_bundles.b.0.filters.shop.each", "false"),
            ("check_bundles.b.0.drop_filters", "kind"),
            ("check_bundles.b.1.drop_filters", "kind,shop"),
            ("shop", "Smith, Inc"),
            ("kind", "a,b"),
        ],
    )

    assert (first, second) == ({"shop": "Smith, Inc", "note": "x"}, {"note": "x"})
    # A list, for each: false one result over all values; IN takes one value as the list of it
    (first, _) = _overwritten_filters(
        [
            ("filters.shop.each", "true"),
            ("check_bundles.b.0.filters.shop.each", "false"),
            ("shop", "[A, C]"),
            ("kind", "y"),
        ],
    )
    assert (first["shop"], first["kind"]) == (["A", "C"], ["y"])
    # Not one of none, which IN refuses
    with pytest.raises(ValidationError, match="IN/NOT IN operators require a list value"):
        _overwritten_filters([("kind", "")])


def test_print_shows_an_overwritten_value_of_the_defaults_filters_left(runner: CliRunner, tmp_path: Path) -> None:
    """The defaults keep a two-table side's filters for the checks, with the value as its text."""
    config_path = tmp_path / "checks.yaml"
    config_path.write_text(
        dedent(
            """
            name: t
            database_setup: ""
            defaults:
              filters_left: {kind: {column: k, value: a}}
            check_bundles:
              - name: b
                checks:
                  - check_type: MatchRateCheck
                    left_table: l
                    right_table: r
                    check_column: id
                    join_columns: [id]
                    lower_threshold: 1
            """,
        ),
    )

    result = runner.invoke(cli, ["print", "--config_path", str(config_path), "-o", "defaults.filters_left.kind=z"])

    assert result.exit_code == 0, result.output
    printed = yaml.safe_load(result.stdout)
    assert printed["defaults"]["filters_left"]["kind"]["value"] == "z"


def test_an_overwrite_of_a_two_table_side_takes_its_own_filter_s_operator() -> None:
    """A check's own filters_left replaces the defaults' whole, so its filter's "=" reads the value as text."""
    config = {
        "name": "x",
        "database_setup": "",
        "database_accessor": "",
        "defaults": {"filters_left": {"kind": {"column": "k", "operator": "IN", "value": ["a"]}}},
        "check_bundles": [
            {
                "name": "b",
                "checks": [
                    {
                        "check_type": "MatchRateCheck",
                        "left_table": "l",
                        "right_table": "r",
                        "check_column": "id",
                        "join_columns": ["id"],
                        "lower_threshold": 1,
                        "filters_left": {"kind": {"column": "k", "value": "z"}},
                    },
                ],
            },
        ],
    }
    _apply_overwrites_to_dict(config, [("check_bundles.b.0.filters_left.kind", "[a, b]")])

    (check,) = Config.model_validate(config).check_bundles[0].checks
    assert check.filters_left["kind"].value == "[a, b]"


def test_a_list_of_names_is_told_by_its_type() -> None:
    """Also a list in a typing.Union (Optional) or Annotated."""
    assert _is_text_list(Optional[list[str]])  # noqa: UP045 (the case)
    assert _is_text_list(Annotated[list[str], "x"] | None)
    assert not _is_text_list(list[int] | None)
    assert not _is_text_list(str | None)


def test_a_field_of_a_list_of_names_is_one_in_each_model() -> None:
    """As an overwrite's field is split by its name, whatever the model it sets."""
    models = (*get_args(CHECK.__value__), _GlobalDefaults, DiagnosticsConfig, AdaptiveThresholdsConfig)
    others = {
        name for model in models for name, field in model.model_fields.items() if not _is_text_list(field.annotation)
    }
    assert not _LIST_FIELDS & others


def test_run_selects_the_tags_an_overwrite_sets(runner: CliRunner, tmp_path: Path) -> None:
    """Https://github.com/ottogroup/koality/issues/636."""
    config_path = tmp_path / "checks.yaml"
    config_path.write_text(VALID_CONFIG)

    result = runner.invoke(
        cli,
        [
            "run",
            "--config_path",
            str(config_path),
            "-o",
            "check_bundles.test_bundle.tags=nightly,slow",
            "--tag",
            "slow",
        ],
    )

    assert result.exit_code == 0, result.output


def test_an_error_names_its_causes_while_they_are_koality_s_with_causes() -> None:
    """E.g. a backend's DatabaseError of DuckDB's that the run wraps (https://github.com/ottogroup/koality/issues/595)."""
    source = DatabaseError("Could not read the source")
    source.__cause__ = duckdb.CatalogException("Table with name missing does not exist")
    error = DatabaseError("Failed to load data for table missing")
    error.__cause__ = source

    assert _with_causes(error) == (
        "Failed to load data for table missing: Could not read the source: Table with name missing does not exist"
    )
    assert _with_causes(ValueError("plain")) == "plain"
    # A chain that comes back to an error ends there
    source.__cause__ = error
    assert _with_causes(error) == "Failed to load data for table missing: Could not read the source"


def test_an_error_ends_with_its_notes() -> None:
    """E.g. the attached databases of a missing table's (https://github.com/ottogroup/koality/issues/659)."""
    error = DatabaseError("Error while executing data check query on orders")
    error.__cause__ = duckdb.CatalogException("Table with name orders does not exist!")
    error.add_note("attached databases: shop")

    assert _with_causes(error) == (
        "Error while executing data check query on orders: Table with name orders does not exist!\n"
        "attached databases: shop"
    )


def test_an_error_leaves_out_a_cause_its_message_ends_with() -> None:
    """E.g. the error naming a check's bundle, which ends with the check's (https://github.com/ottogroup/koality/issues/639)."""
    source = DatabaseError("requires a filter with type='date'")
    error = DatabaseError(f"Bundle 'bad', check 0 (RelCountChangeCheck): {source}")
    error.__cause__ = source

    assert _with_causes(error) == "Bundle 'bad', check 0 (RelCountChangeCheck): requires a filter with type='date'"


def test_run_names_a_checks_creation_error_once(runner: CliRunner, tmp_path: Path) -> None:
    """Https://github.com/ottogroup/koality/issues/639."""
    config_path = tmp_path / "checks.yaml"
    config_path.write_text(
        VALID_CONFIG.replace("check_type: CountCheck", "check_type: RelCountChangeCheck\n        rolling_days: 2"),
    )

    result = runner.invoke(cli, ["run", "--config_path", str(config_path)])

    assert result.exit_code == EXIT_ERROR
    assert result.output.count("requires a filter with type='date'") == 1, result.output


@pytest.mark.parametrize("bundles", ["[]", "[{name: empty, checks: []}]"])
def test_a_configuration_without_checks_is_warned_about(
    runner: CliRunner,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
    bundles: str,
) -> None:
    """By validate and run, whose green run would read as "all checks passed".

    https://github.com/ottogroup/koality/issues/635
    """
    config_path = tmp_path / "checks.yaml"
    config_path.write_text(f"name: x\ncheck_bundles: {bundles}\n")

    result = runner.invoke(cli, ["validate", "--config_path", str(config_path)])
    assert result.exit_code == 0, result.output
    assert "Warning: The configuration has no checks" in result.output

    result = runner.invoke(cli, ["run", "--config_path", str(config_path)])
    assert result.exit_code == 0, result.output
    assert "The configuration has no checks" in caplog.text


@pytest.mark.parametrize(
    ("encoding", "errors", "written"),
    [
        ("cp1252", "strict", b"caf\\udce9 \\u65e5 \xf6\n"),
        ("utf-8", "strict", b"caf\\udce9 \xe6\x97\xa5 \xc3\xb6\n"),
        # A path's byte as Python reads it in a C locale is written back as the byte
        ("utf-8", "surrogateescape", b"caf\xe9 \xe6\x97\xa5 \xc3\xb6\n"),
    ],
)
def test_echo_escaped_escapes_what_standard_output_cant_write(
    monkeypatch: pytest.MonkeyPatch,
    encoding: str,
    errors: str,
    written: bytes,
) -> None:
    """E.g. 日本 in cp1252, or a lone surrogate (https://github.com/ottogroup/koality/issues/598)."""
    output = io.BytesIO()
    monkeypatch.setattr(sys, "stdout", io.TextIOWrapper(output, encoding=encoding, errors=errors, newline="\n"))

    _echo_escaped("caf\udce9 \u65e5 \xf6")
    sys.stdout.flush()

    assert output.getvalue() == written
