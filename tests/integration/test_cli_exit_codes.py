# Copyright (c) 2026 koality maintainers
"""Integration tests for the exit codes of `koality run`."""

import signal
import subprocess
import sys
import time
from pathlib import Path
from textwrap import dedent

import duckdb
import pytest
from click.testing import CliRunner

from koality.cli import EXIT_CHECKS_FAILED, EXIT_ERROR, EXIT_INTERRUPTED, EXIT_OK, EXIT_TERMINATED, cli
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


def _set_log_path(config_path: Path, log_path: Path) -> None:
    """Set the config's `defaults.log_path`, after an earlier run's block written there."""
    log_path.write_text('2020-01-01T00:00:00Z koality "exit_codes": FAIL (1 checks, 1 failed, 0 errored)\n')
    config_path.write_text(config_path.read_text().replace("defaults:\n", f"defaults:\n  log_path: '{log_path}'\n", 1))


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
            pytest.param("", "unknown_db", "isn't an attached database", id="unknown-accessor"),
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

    def test_sigterm(self, runner: CliRunner, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        """Test that SIGTERM stops a run as SIGINT does, but exits with 143 (https://github.com/ottogroup/koality/issues/563)."""
        log_path = tmp_path / "koality.log"

        def terminate(_self: object) -> None:
            # Not sent without the handler, which would end the test session
            assert signal.getsignal(signal.SIGTERM) not in (signal.SIG_DFL, signal.SIG_IGN, None)
            signal.raise_signal(signal.SIGTERM)

        monkeypatch.setattr("koality.cli.CheckExecutor.execute_checks", terminate)
        config_path = _run_config(tmp_path, PASSING)
        _set_log_path(config_path, log_path)
        handler = signal.getsignal(signal.SIGTERM)
        result = runner.invoke(cli, ["run", "--config_path", str(config_path)])
        assert result.exit_code == EXIT_TERMINATED, result.output
        assert "INTERRUPTED: the run was interrupted" in log_path.read_text()
        # Restored after the command
        assert signal.getsignal(signal.SIGTERM) is handler
        # And SIGINT's code again for the next command
        monkeypatch.setattr("koality.cli.CheckExecutor.run", lambda _self: (_ for _ in ()).throw(KeyboardInterrupt))
        assert runner.invoke(cli, ["run", "--config_path", str(config_path)]).exit_code == EXIT_INTERRUPTED

    @pytest.mark.skipif(sys.platform == "win32", reason="no SIGTERM to send to another process")
    def test_sigterm_interrupts_the_query(self, tmp_path: Path) -> None:
        """Test that SIGTERM interrupts a running query: the process exits with 143, not killed by the signal."""
        log_path = tmp_path / "koality.log"
        slow = (
            "      - check_type: CustomSqlCheck\n"
            "        name: slow\n"
            "        sql: SELECT COUNT(*) FROM range(1000000000000) r WHERE hash(r.range) = 1"
            " AND (SELECT COUNT(*) FROM {table}) > 0\n"
            "        upper_threshold: 0\n"
        )
        config_path = _run_config(tmp_path, slow)
        _set_log_path(config_path, log_path)
        process = subprocess.Popen(  # noqa: S603 - the test's own interpreter
            [
                sys.executable,
                "-c",
                "from koality.cli import cli; cli()",
                "run",
                "--config_path",
                str(config_path),
                # Not a terminal, where it's drawn by default
                "--progress",
            ],
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            # The progress bar is drawn as the checks start, so the slow query runs then (its line ends at the end)
            stderr = ""
            while "check/s]" not in stderr and (char := process.stderr.read(1)):
                stderr += char
            time.sleep(0.5)
            process.send_signal(signal.SIGTERM)
            stderr += process.communicate(timeout=60)[1]
        finally:
            process.kill()
        assert process.returncode == EXIT_TERMINATED, stderr
        assert "INTERRUPTED: the run was interrupted" in log_path.read_text()

    def test_interrupted_command_without_its_own_handling(
        self,
        runner: CliRunner,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Test that a command that doesn't handle an interruption exits with 130, not Click's 1 ("Aborted!")."""

        def interrupted(*_args: object, **_kwargs: object) -> None:
            raise KeyboardInterrupt

        monkeypatch.setattr("koality.cli._load_config_with_overwrites", interrupted)
        result = runner.invoke(cli, ["print", "--config_path", str(_run_config(tmp_path, PASSING))])
        assert result.exit_code == EXIT_INTERRUPTED, result.output
        assert "Aborted!" not in result.output

    def test_interrupted_query_of_another_command(
        self,
        runner: CliRunner,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Test that a query a stop signal interrupted exits with 130, not as the command's error (2)."""

        def interrupted(*_args: object, **_kwargs: object) -> None:
            msg = "INTERRUPT Error: Interrupted!"
            raise duckdb.InterruptException(msg)

        monkeypatch.setattr("koality.cli._find_missing_columns", interrupted)
        config_path = str(_run_config(tmp_path, PASSING))
        result = runner.invoke(cli, ["validate", "--config_path", config_path, "--connect"])
        assert result.exit_code == EXIT_INTERRUPTED, result.output
        monkeypatch.setattr("koality.cli.connect", interrupted)
        result = runner.invoke(cli, ["extensions", "list"])
        assert result.exit_code == EXIT_INTERRUPTED, result.output

    def test_undefined_variable(self, runner: CliRunner, tmp_path: Path) -> None:
        """Test that an undefined database_setup variable exits with 2."""
        config_path = _run_config(tmp_path, PASSING, database_setup="${UNDEFINED_VAR}")
        result = runner.invoke(cli, ["run", "--config_path", str(config_path)], env={"DATABASE_SETUP_VARIABLES": ""})
        assert result.exit_code == EXIT_ERROR
        assert "UNDEFINED_VAR" in result.output


@pytest.mark.parametrize("lower_threshold", [1, 5], ids=["passing", "failing"])
def test_a_run_closes_its_connection(tmp_path: Path, lower_threshold: int) -> None:
    """So that a second run in the same process attaches the same file, also after a failed run's SystemExit.

    https://github.com/ottogroup/koality/issues/736
    """
    database = (tmp_path / "shop.duckdb").as_posix()
    with duckdb.connect(database) as connection:
        connection.execute("CREATE TABLE orders AS SELECT 1 AS id")
    config_path = tmp_path / "config.yaml"
    config_path.write_text(
        dedent(f"""
        name: c
        database_setup: "ATTACH '{database}' AS shop"
        database_accessor: shop
        check_bundles:
          - name: b
            checks: [{{check_type: CountCheck, table: orders, check_column: "*", lower_threshold: {lower_threshold}}}]
        """),
    )
    expected = EXIT_OK if lower_threshold == 1 else EXIT_CHECKS_FAILED

    # CliRunner keeps a failed run's exception, and with it the run's frame
    results = [CliRunner().invoke(cli, ["run", "--config_path", str(config_path)]) for _ in range(2)]

    assert [result.exit_code for result in results] == [expected, expected], results[1].output
