# Copyright (c) 2026 koality maintainers
"""Integration tests for the exit codes of `koality run`."""

from pathlib import Path
from textwrap import dedent

import duckdb
import pytest
from click.testing import CliRunner

from koality.cli import EXIT_CHECKS_FAILED, EXIT_ERROR, EXIT_INTERRUPTED, EXIT_OK, cli
from koality.exceptions import DatabaseError

pytestmark = pytest.mark.integration


def _wrapped(error: Exception, cause: BaseException) -> Exception:
    """Return `error` raised from `cause`."""
    error.__cause__ = cause
    return error


@pytest.fixture
def runner() -> CliRunner:
    """Create a CLI test runner."""
    return CliRunner()


@pytest.fixture
def invalid_config_file(tmp_path: Path) -> Path:
    """Create a config file that is missing required fields."""
    config_path = tmp_path / "invalid_config.yaml"
    config_path.write_text("name: missing_required_fields\n")
    return config_path


RUN_SETUP = "CREATE TABLE orders AS SELECT DATE '2024-01-01' AS d, i, 'x' AS name FROM range(5) t(i);"


def _run_config(tmp_path: Path, checks: str, database_setup: str = RUN_SETUP, accessor: str = "memory") -> Path:
    """Write a run config for the `orders` table with the given (indented) check list."""
    config_path = tmp_path / "run_config.yaml"
    config_path.write_text(
        dedent("""\
        name: exit_codes
        database_setup: "{database_setup}"
        database_accessor: "{accessor}"
        defaults:
          filters:
            d:
              column: d
              value: "2024-01-01"
              type: date
        check_bundles:
          - name: orders
            defaults:
              table: orders
            checks:
        """).format(database_setup=database_setup, accessor=accessor)
        + checks,
    )
    return config_path


PASSING = "      - {check_type: CountCheck, check_column: '*', lower_threshold: 1}\n"
FAILING = "      - {check_type: CountCheck, check_column: '*', lower_threshold: 100}\n"
MONITOR_ONLY_FAILING = "      - {check_type: CountCheck, check_column: '*', lower_threshold: 100, monitor_only: true}\n"
ERRORING = "      - {check_type: AverageCheck, check_column: name, lower_threshold: 0}\n"
MONITOR_ONLY_ERRORING = "      - {check_type: AverageCheck, check_column: name, monitor_only: true}\n"


class TestRunExitCodes:
    """Tests for the exit codes of the run command."""

    @pytest.mark.parametrize(
        ("checks", "expected"),
        [
            pytest.param(PASSING, EXIT_OK, id="passed"),
            pytest.param(PASSING + MONITOR_ONLY_FAILING, EXIT_OK, id="monitor-only-failure"),
            pytest.param(PASSING + FAILING, EXIT_CHECKS_FAILED, id="failed"),
            pytest.param(ERRORING, EXIT_ERROR, id="errored"),
            pytest.param(FAILING + ERRORING, EXIT_ERROR, id="error-beats-failure"),
            pytest.param(MONITOR_ONLY_ERRORING, EXIT_ERROR, id="monitor-only-error"),
        ],
    )
    def test_check_outcomes(self, runner: CliRunner, tmp_path: Path, checks: str, expected: int) -> None:
        """Test that check outcomes map to exit codes, with errors taking precedence."""
        result = runner.invoke(cli, ["run", "--config_path", str(_run_config(tmp_path, checks))])
        assert result.exit_code == expected, result.output

    @pytest.mark.parametrize("checks", [FAILING, ERRORING])
    def test_exit_zero(self, runner: CliRunner, tmp_path: Path, checks: str) -> None:
        """Test that --exit-zero ignores failed and errored checks."""
        config_path = _run_config(tmp_path, checks)
        result = runner.invoke(cli, ["run", "--config_path", str(config_path), "--exit-zero"])
        assert result.exit_code == EXIT_OK, result.output

    @pytest.mark.parametrize("checks", [PASSING, MONITOR_ONLY_FAILING])
    def test_missing_data_fails(self, runner: CliRunner, tmp_path: Path, checks: str) -> None:
        """Test that missing data fails the run, also for monitor-only checks (as `check_failed` reports)."""
        config_path = _run_config(tmp_path, checks)
        result = runner.invoke(cli, ["run", "--config_path", str(config_path), "-o", "d=2024-01-02"])
        assert result.exit_code == EXIT_CHECKS_FAILED, result.output

    @pytest.mark.parametrize("accessor", ["memory", ""])
    def test_misspelled_column_is_an_error(self, runner: CliRunner, tmp_path: Path, accessor: str) -> None:
        """Test that a misspelled column exits with 2, not as a missing table, with or without an accessor."""
        checks = "      - {check_type: NullRatioCheck, check_column: typo_col, upper_threshold: 0}\n"
        config_path = _run_config(tmp_path, checks, accessor=accessor)
        result = runner.invoke(cli, ["run", "--config_path", str(config_path)])
        assert result.exit_code == EXIT_ERROR, result.output

    @pytest.mark.parametrize(
        ("database_setup", "accessor", "message"),
        [
            pytest.param("CREATE TABLE broken AS SELEC 1;", "memory", "syntax error", id="database-setup-error"),
            pytest.param("", "memory", "does not exist", id="missing-table"),
            pytest.param("", "unknown_db", "not found in duckdb databases", id="unknown-accessor"),
        ],
    )
    def test_setup_errors(
        self,
        runner: CliRunner,
        tmp_path: Path,
        database_setup: str,
        accessor: str,
        message: str,
    ) -> None:
        """Test that database setup and connection errors exit with 2 and a message instead of a traceback."""
        config_path = _run_config(tmp_path, PASSING, database_setup=database_setup, accessor=accessor)
        result = runner.invoke(cli, ["run", "--config_path", str(config_path), "--exit-zero"])
        assert result.exit_code == EXIT_ERROR, result.output
        assert "Error:" in result.output
        assert message in result.output.lower()
        assert isinstance(result.exception, SystemExit)

    def test_invalid_config(self, runner: CliRunner, invalid_config_file: Path) -> None:
        """Test that an invalid configuration exits with 2."""
        result = runner.invoke(cli, ["run", "--config_path", str(invalid_config_file)])
        assert result.exit_code == EXIT_ERROR
        assert "validation error" in result.output

    def test_config_must_be_a_mapping(self, runner: CliRunner, tmp_path: Path) -> None:
        """Test that a config file that is not a mapping is a clean error, also with overwrites."""
        config_path = tmp_path / "list.yaml"
        config_path.write_text("- foo\n")
        result = runner.invoke(cli, ["run", "--config_path", str(config_path), "-o", "d=2024-01-01"])
        assert result.exit_code == EXIT_ERROR, result.output
        assert "must be a mapping" in result.output
        assert "Traceback" not in result.output

    def test_empty_config(self, runner: CliRunner, tmp_path: Path) -> None:
        """Test that an empty config file is a validation error, not a crash."""
        config_path = tmp_path / "empty.yaml"
        config_path.write_text("")
        result = runner.invoke(cli, ["run", "--config_path", str(config_path)])
        assert result.exit_code == EXIT_ERROR, result.output
        assert "validation error" in result.output

    @pytest.mark.parametrize(
        ("exception", "expected"),
        [
            (RuntimeError("boom"), EXIT_ERROR),
            (KeyboardInterrupt(), EXIT_INTERRUPTED),
            # How DuckDB reports SIGINT during a query
            (RuntimeError("Query interrupted"), EXIT_INTERRUPTED),
            (duckdb.InterruptException("INTERRUPT Error: Interrupted!"), EXIT_INTERRUPTED),
            # How loading data wraps it, which the log_path file reports as INTERRUPTED
            (_wrapped(DatabaseError("Failed to load data"), duckdb.InterruptException()), EXIT_INTERRUPTED),
        ],
    )
    def test_unexpected_exceptions(
        self,
        runner: CliRunner,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        exception: BaseException,
        expected: int,
    ) -> None:
        """Test that crashes exit with 2 and interrupts with 130, never with 1, which means failed checks."""

        def raise_exception(_self: object) -> None:
            raise exception

        monkeypatch.setattr("koality.cli.CheckExecutor.run", raise_exception)
        result = runner.invoke(cli, ["run", "--config_path", str(_run_config(tmp_path, PASSING))])
        assert result.exit_code == expected, result.output

    def test_undefined_variable(self, runner: CliRunner, tmp_path: Path) -> None:
        """Test that an undefined database_setup variable exits with 2."""
        config_path = _run_config(tmp_path, PASSING, database_setup="${UNDEFINED_VAR}")
        result = runner.invoke(cli, ["run", "--config_path", str(config_path)], env={"DATABASE_SETUP_VARIABLES": ""})
        assert result.exit_code == EXIT_ERROR
        assert "UNDEFINED_VAR" in result.output
