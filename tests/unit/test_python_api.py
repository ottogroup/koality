# Copyright (c) 2026 koality maintainers
"""The Python API: closing an executor, its progress bar, and the exceptions a caller catches."""

import pickle
from pathlib import Path
from typing import Any

import duckdb
import pydantic
import pytest
import yaml
from click.testing import CliRunner

from koality import CheckExecutor
from koality.cli import cli
from koality.exceptions import (
    ConfigError,
    ConfigSyntaxError,
    ConfigValidationError,
    DatabaseError,
    DatabaseSetupError,
    KoalityError,
)
from koality.models import Config

pytestmark = pytest.mark.unit

COUNT = {"check_type": "CountCheck", "table": "orders", "check_column": "*", "lower_threshold": 1}


def _config(**fields: Any) -> Config:  # noqa: ANN401
    return Config.model_validate(
        {
            "name": "shop",
            "database_setup": "CREATE TABLE orders AS SELECT 1 AS amount;",
            "check_bundles": [{"name": "orders", "checks": [COUNT]}],
            **fields,
        },
    )


def test_close_closes_the_executors_own_connection() -> None:
    """Also at the end of a with block; closing again does nothing (https://github.com/ottogroup/koality/issues/691)."""
    with CheckExecutor(_config(), send_alerts=False) as executor:
        assert executor.run()[0]["RESULT"] == "SUCCESS"

    with pytest.raises(duckdb.ConnectionException):
        executor.duckdb_client.sql("SELECT 1")
    executor.close()
    # Not a table's error
    with pytest.raises(KoalityError, match="The executor is closed"):
        executor.run()


def test_a_closed_executor_s_entry_points_refuse_it() -> None:
    """Not a closed connection as a check's problem or a table's error (https://github.com/ottogroup/koality/issues/764)."""
    with CheckExecutor(_config(), send_alerts=False) as executor:
        executor.run()

    for call in (
        executor.execute_checks,
        executor.find_missing_columns,
        lambda: executor.fetch_data_into_memory(executor.get_data_requirements()),
        executor.load_to_database,
        executor.write_failing_keys,
    ):
        with pytest.raises(KoalityError, match="The executor is closed"):
            call()
    # Not the earlier run's clean state
    assert (executor.check_failed, executor.check_errored) == (True, True)


def test_close_leaves_an_assigned_connection_open() -> None:
    """It closes the connection the executor created, not one assigned to `duckdb_client` afterwards."""
    connection = duckdb.connect()
    with CheckExecutor(_config(), send_alerts=False) as executor:
        created = executor.duckdb_client
        executor.duckdb_client = connection

    assert connection.sql("SELECT 1").fetchall() == [(1,)]
    with pytest.raises(duckdb.ConnectionException):
        created.sql("SELECT 1")


def test_close_leaves_a_passed_connection_open() -> None:
    """The caller's connection stays the caller's."""
    connection = duckdb.connect()
    connection.sql("CREATE TABLE orders AS SELECT 1 AS amount")
    with CheckExecutor(_config(database_setup=""), connection, send_alerts=False) as executor:
        executor.run()

    assert connection.sql("SELECT COUNT(*) FROM orders").fetchall() == [(1,)]


@pytest.mark.parametrize(
    ("progress", "environment", "options"),
    [
        (None, {}, {"disable": None}),
        (None, {"TQDM_DISABLE": "1"}, {"disable": True}),
        (None, {"TQDM_DISABLE": "0"}, {"disable": True}),
        (True, {"TQDM_DISABLE": "1"}, {"disable": False}),
        (False, {}, {"disable": True}),
    ],
)
def test_progress_options(
    monkeypatch: pytest.MonkeyPatch,
    progress: bool | None,  # noqa: FBT001
    environment: dict[str, str],
    options: dict[str, bool | None],
) -> None:
    """By default only on a terminal (tqdm's None), or as tqdm's own TQDM_DISABLE says."""
    monkeypatch.delenv("TQDM_DISABLE", raising=False)
    for name, value in environment.items():
        monkeypatch.setenv(name, value)
    with CheckExecutor(_config(), send_alerts=False, progress=progress) as executor:
        assert executor._progress_options() == options  # noqa: SLF001


@pytest.mark.parametrize(("arguments", "shown"), [([], False), (["--progress"], True), (["--no-progress"], False)])
def test_progress_bar_only_on_a_terminal(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    arguments: list[str],
    shown: bool,  # noqa: FBT001
) -> None:
    """Not into a log (here, the runner's stderr) unless asked for (https://github.com/ottogroup/koality/issues/692)."""
    monkeypatch.delenv("TQDM_DISABLE", raising=False)
    config_path = tmp_path / "checks.yaml"
    config_path.write_text(yaml.safe_dump(_config().model_dump(mode="json", exclude_defaults=True)), encoding="utf-8")

    result = CliRunner().invoke(cli, ["run", "--config_path", str(config_path), "--no-alerts", *arguments])

    assert result.exit_code == 0, result.output
    assert ("Executing checks" in result.stderr) is shown


def test_a_failing_database_setup_is_a_database_error() -> None:
    """And DuckDB's error as before, which is its cause (https://github.com/ottogroup/koality/issues/693)."""
    with pytest.raises(DatabaseSetupError) as excinfo:
        CheckExecutor(_config(database_setup="SELEC 1;"), send_alerts=False)

    assert isinstance(excinfo.value, DatabaseError)
    # DuckDB's own type, so that code catching it still does
    assert isinstance(excinfo.value, duckdb.ParserException)
    assert isinstance(excinfo.value.__cause__, duckdb.ParserException)
    assert str(excinfo.value) == str(excinfo.value.__cause__)
    # As it is, e.g. from a worker process
    unpickled = pickle.loads(pickle.dumps(excinfo.value))  # noqa: S301 - its own
    assert type(unpickled) is type(excinfo.value)
    assert str(unpickled) == str(excinfo.value)


@pytest.mark.parametrize("last", ["SELECT error('boom')", "SELECT CAST('x' AS INTEGER) FROM range(3)"])
def test_a_database_setup_ending_in_a_failing_select_fails(last: str) -> None:
    """Its last statement runs too, also a SELECT (https://github.com/ottogroup/koality/issues/728)."""
    with pytest.raises(DatabaseSetupError):
        CheckExecutor(_config(database_setup=f"CREATE TABLE orders AS SELECT 1 AS amount; {last}"), send_alerts=False)


def test_a_database_setup_ending_in_a_select_runs() -> None:
    """Its result isn't left unfinished on the connection, which the checks then use."""
    executor = CheckExecutor(
        _config(database_setup="CREATE TABLE orders AS SELECT 1 AS amount; SELECT * FROM range(10000)"),
        send_alerts=False,
    )

    assert [result["RESULT"] for result in executor()] == ["SUCCESS"]


def test_an_include_matching_no_file_is_a_config_error() -> None:
    """A ValueError too, as it was."""
    with pytest.raises(ConfigError, match=r"include 'nope/\*\.yaml' matches no file") as excinfo:
        Config.from_yaml("name: x\ninclude: [nope/*.yaml]\ncheck_bundles: []\n")

    assert isinstance(excinfo.value, ValueError)


def test_text_that_isnt_yaml_is_a_config_syntax_error() -> None:
    """A yaml.YAMLError too, with PyYAML's as its cause."""
    with pytest.raises(ConfigSyntaxError) as excinfo:
        Config.from_yaml("name: [x\n")

    assert isinstance(excinfo.value, KoalityError)
    # PyYAML's own type, with where the error is
    assert isinstance(excinfo.value, yaml.MarkedYAMLError)
    assert type(excinfo.value.__cause__) in type(excinfo.value).__mro__
    assert excinfo.value.problem_mark.line == 1
    assert str(excinfo.value) == str(excinfo.value.__cause__)
    # As it is, e.g. from a worker process
    unpickled = pickle.loads(pickle.dumps(excinfo.value))  # noqa: S301 - its own
    assert type(unpickled) is type(excinfo.value)
    assert str(unpickled) == str(excinfo.value)


def test_bundles_that_arent_a_list_are_a_config_validation_error() -> None:
    """Not a TypeError of the defaults' propagation."""
    with pytest.raises(ConfigValidationError, match="check_bundles"):
        Config.from_yaml("name: x\ncheck_bundles: 5\n")


def test_a_value_that_cant_be_read_is_a_config_error() -> None:
    """E.g. a date that doesn't exist, which PyYAML raises as a ValueError."""
    with pytest.raises(ConfigError):
        Config.from_yaml("name: x\nday: 2023-02-30\ncheck_bundles: []\n")


def test_a_config_that_doesnt_validate_is_a_config_validation_error() -> None:
    """Pydantic's ValidationError too, with the same errors and message."""
    text = "name: x\ncheck_bundles: [{name: b, checks: [{check_type: CountChek, table: t}]}]\n"

    with pytest.raises(ConfigValidationError) as excinfo:
        Config.from_yaml(text)

    assert isinstance(excinfo.value, pydantic.ValidationError)
    assert isinstance(excinfo.value, KoalityError)
    cause = excinfo.value.__cause__
    assert isinstance(cause, pydantic.ValidationError)
    assert str(excinfo.value) == str(cause)
    assert excinfo.value.errors() == cause.errors()
    # koality's message of a misspelled name, as Config.model_validate's
    assert "Did you mean 'CountCheck'?" in str(excinfo.value)
