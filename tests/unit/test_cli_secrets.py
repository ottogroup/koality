# Copyright (c) 2026 koality maintainers
"""Unit tests: values passed as database_setup variables must not leak into CLI output."""

from pathlib import Path
from textwrap import dedent

import pytest
from click.testing import CliRunner

from koality.cli import _mask_variables, cli

pytestmark = pytest.mark.unit

SECRET = "ya29.super-secret-token"  # noqa: S105 -- fake token for the tests


def _config(tmp_path: Path, database_setup: str) -> Path:
    config_path = tmp_path / "config.yaml"
    config_path.write_text(
        dedent(f"""\
        name: secrets
        database_setup: "{database_setup}"
        database_accessor: ""
        defaults: {{}}
        check_bundles: []
        """),
    )
    return config_path


@pytest.fixture
def config_path(tmp_path: Path) -> Path:
    """Create a config whose database_setup uses a TOKEN variable."""
    return _config(tmp_path, "CREATE SECRET s (TYPE bigquery, ACCESS_TOKEN '${TOKEN}');")


@pytest.mark.parametrize("output_format", ["yaml", "json", "model"])
def test_print_does_not_show_variable_values(config_path: Path, output_format: str) -> None:
    """Test that print shows database_setup as written, with the placeholder instead of the value."""
    result = CliRunner().invoke(
        cli,
        ["print", "--config_path", str(config_path), "--format", output_format, "-dsv", f"TOKEN={SECRET}"],
    )

    assert result.exit_code == 0, result.output
    assert SECRET not in result.output
    assert "${TOKEN}" in result.output


def test_print_does_not_show_values_from_environment(config_path: Path) -> None:
    """Test that values from DATABASE_SETUP_VARIABLES are not shown either."""
    result = CliRunner().invoke(
        cli,
        ["print", "--config_path", str(config_path)],
        env={"DATABASE_SETUP_VARIABLES": f"TOKEN={SECRET}"},
    )

    assert result.exit_code == 0, result.output
    assert SECRET not in result.output


def test_print_show_secrets(config_path: Path) -> None:
    """Test that --show-secrets prints database_setup with the variables substituted."""
    result = CliRunner().invoke(
        cli,
        ["print", "--config_path", str(config_path), "--show-secrets", "-dsv", f"TOKEN={SECRET}"],
    )

    assert result.exit_code == 0, result.output
    assert SECRET in result.output


def test_print_still_reports_undefined_variables(config_path: Path) -> None:
    """Undefined variables are a warning, the placeholders printed; an error where they'd be filled in.

    https://github.com/ottogroup/koality/issues/916
    """
    env = {"DATABASE_SETUP_VARIABLES": ""}
    result = CliRunner().invoke(cli, ["print", "--config_path", str(config_path)], env=env)

    assert result.exit_code == 0
    assert "Warning: database_setup's ${TOKEN} isn't given" in result.output

    result = CliRunner().invoke(cli, ["print", "--config_path", str(config_path), "--show-secrets"], env=env)

    assert result.exit_code != 0
    assert "TOKEN" in result.output


def test_run_masks_variable_values_in_errors(tmp_path: Path) -> None:
    """Test that a failing database_setup, which DuckDB echoes in its error, does not leak the value."""
    config_path = _config(tmp_path, "SELEC '${TOKEN}';")

    result = CliRunner().invoke(cli, ["run", "--config_path", str(config_path), "-dsv", f"TOKEN={SECRET}"])

    assert result.exit_code == 2
    assert SECRET not in result.output
    assert "***" in result.output


def test_a_variable_without_a_name_isnt_repeated(tmp_path: Path) -> None:
    """It may be the secret itself (https://github.com/ottogroup/koality/issues/810)."""
    config_path = _config(tmp_path, "SELECT 1;")

    result = CliRunner().invoke(cli, ["run", "--config_path", str(config_path), "-dsv", SECRET])

    assert result.exit_code == 2
    assert "VAR_NAME=value" in result.output
    assert SECRET not in result.output


def test_mask_variables_skips_short_values() -> None:
    """Test that values are masked longest first and very short values are kept, so messages stay readable."""
    text = "project dev-project-1 in dev with token abcd1234"
    variables = {"ENV": "dev", "PROJECT": "dev-project-1", "TOKEN": "abcd1234"}

    assert _mask_variables(text, variables) == "project *** in dev with token ***"


@pytest.mark.parametrize("line", [0, 1, 2])
@pytest.mark.parametrize(
    "command",
    [["run"], ["run", "-v"], ["validate", "--connect"], ["explain", "--connect"], ["init"]],
)
def test_no_line_of_a_variable_value_is_shown(tmp_path: Path, command: list[str], line: int) -> None:
    """DuckDB's error quotes one line of database_setup (https://github.com/ottogroup/koality/issues/810)."""
    lines = ["one-aaaa", "two-bbbb", "three-cccc"]
    # A syntax error in the line: a quote that ends the string
    value = "\n".join(f"{text}' {text}x" if index == line else text for index, text in enumerate(lines))
    setup = "SELECT '${KEY}';"
    if command == ["init"]:
        arguments = [*command, "--table", "t", "--database_setup", setup]
    else:
        arguments = [*command, "--config_path", str(_config(tmp_path, setup))]

    result = CliRunner().invoke(cli, [*arguments, "-dsv", f"KEY={value}"])

    assert result.exit_code == 2
    assert "Parser Error" in result.output
    assert not any(part in result.output for part in ("aaaa", "bbbb", "cccc")), result.output


@pytest.mark.parametrize("command", [["run"], ["validate", "--connect"]])
def test_run_masks_a_sql_escaped_variable_value_duckdb_shows_unescaped(tmp_path: Path, command: list[str]) -> None:
    """A value passed with '' for a SQL string, which DuckDB's error shows with ' (https://github.com/ottogroup/koality/issues/625)."""
    config_path = _config(tmp_path, "ATTACH '/nonexistent/${TOKEN}/x.db' AS src (READ_ONLY);")

    result = CliRunner().invoke(cli, [*command, "--config_path", str(config_path), "-dsv", "TOKEN=Pa55''wordQuoteXY"])

    assert result.exit_code != 0
    # DuckDB on Windows writes the path with backslashes
    assert "/nonexistent/***/x.db" in result.output.replace("\\", "/")
    assert "wordQuoteXY" not in result.output


def test_mask_variables_masks_a_quote_escaped_or_not() -> None:
    """Each value with a ' is masked as given, with '' read as ' and with ' doubled (https://github.com/ottogroup/koality/issues/625)."""
    text = "a'bcd, a''bcd, x''yz'q and x'yz'q"

    assert _mask_variables(text, {"A": "a'bcd", "X": "x''yz'q"}) == "***, ***, *** and ***"


def test_mask_variables_masks_a_double_quote_escaped_or_not() -> None:
    """A value for a quoted identifier, "" read as " and the reverse (https://github.com/ottogroup/koality/issues/625)."""
    text = 'schema "Pa55"wordx" and Pa55""wordx'

    assert _mask_variables(text, {"A": 'Pa55""wordx'}) == 'schema "***" and ***'
    assert _mask_variables(text, {"A": 'Pa55"wordx'}) == 'schema "***" and ***'


def test_mask_variables_keeps_a_short_value_in_any_spelling() -> None:
    """A value too short to mask isn't masked doubled either, e.g. an empty SQL string."""
    text = "x = '''' and ab''"

    assert _mask_variables(text, {"Q": "''", "X": "ab'"}) == text


@pytest.mark.parametrize("command", ["print", "run"])
def test_validation_errors_do_not_show_variable_values(tmp_path: Path, command: str) -> None:
    """Test that a validation error, which echoes the (truncated) input, doesn't contain the value."""
    config_path = tmp_path / "config.yaml"
    config_path.write_text(
        "database_accessor: ''\ndefaults: {}\ncheck_bundles: []\ndatabase_setup: \"SET x='${TOKEN}'\"\n",
    )

    result = CliRunner().invoke(cli, [command, "--config_path", str(config_path), "-dsv", f"TOKEN={SECRET}"])

    assert result.exit_code != 0
    assert "name" in result.output
    assert SECRET[-8:] not in result.output


def test_run_masks_truncated_variable_values_in_errors(tmp_path: Path) -> None:
    """Test that a value DuckDB truncates in a parser error is masked too."""
    secret = SECRET + "x" * 200
    config_path = _config(tmp_path, "SET x = '${TOKEN}' SELEC;")

    result = CliRunner().invoke(cli, ["run", "--config_path", str(config_path), "-dsv", f"TOKEN={secret}"])

    assert result.exit_code == 2
    assert "xxxx" not in result.output


def test_invalid_environment_variables_are_not_shown(config_path: Path) -> None:
    """Test that a malformed DATABASE_SETUP_VARIABLES entry, e.g. part of a value with a comma, is not echoed."""
    result = CliRunner().invoke(
        cli,
        ["run", "--config_path", str(config_path)],
        env={"DATABASE_SETUP_VARIABLES": "TOKEN=abc,secret-part"},
    )

    assert result.exit_code == 2
    assert "Invalid variable format" in result.output
    assert "secret-part" not in result.output


def test_run_masks_variable_values_in_a_checks_error(tmp_path: Path) -> None:
    """A query's error repeating a value, in the log and the report (https://github.com/ottogroup/koality/issues/434)."""
    config_path = tmp_path / "config.yaml"
    config_path.write_text(
        dedent("""\
        name: secrets
        database_setup: "CREATE TABLE t AS SELECT '${TOKEN}' AS n"
        database_accessor: ""
        defaults: {lower_threshold: 0}
        check_bundles:
          - name: b
            checks:
              - {check_type: CustomSqlCheck, table: t, name: v, sql: "SELECT CAST(n AS INT) AS v FROM {table}"}
        """),
    )

    result = CliRunner().invoke(
        cli,
        ["run", "--config_path", str(config_path), "--format", "json", "-dsv", f"TOKEN={SECRET}"],
    )

    assert result.exit_code == 2
    assert "Could not convert string '***'" in result.output
    assert SECRET not in result.output


def test_run_doesnt_mask_a_common_value_in_other_messages(tmp_path: Path) -> None:
    """Only errors: a variable `data` would garble "No data in ..." and break its grouping."""
    config_path = tmp_path / "config.yaml"
    config_path.write_text(
        dedent("""\
        name: secrets
        database_setup: "CREATE TABLE t (n INT) -- ${DATASET}"
        database_accessor: ""
        defaults: {lower_threshold: 1}
        check_bundles:
          - name: b
            checks:
              - {check_type: CountCheck, table: t, check_column: n}
        """),
    )

    result = CliRunner().invoke(
        cli,
        ["run", "--config_path", str(config_path), "--format", "json", "-dsv", "DATASET=data"],
    )

    assert "No data in t" in result.output


@pytest.mark.parametrize(
    ("command", "module"),
    [
        (["validate", "--connect"], "koality.cli"),
        (["explain", "--connect"], "koality.cli"),
        (["init", "--table", "t"], "koality.init"),
    ],
)
def test_other_commands_executors_mask_variable_values(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    command: list[str],
    module: str,
) -> None:
    """As `koality run`'s, in what they log (https://github.com/ottogroup/koality/issues/469)."""
    from koality.executor import CheckExecutor  # noqa: PLC0415

    masked: list[tuple[str, ...]] = []

    class Spy(CheckExecutor):
        def __init__(self, *args: object, **kwargs: object) -> None:
            super().__init__(*args, **kwargs)  # ty: ignore[invalid-argument-type]
            masked.append(self.masked_values)

    monkeypatch.setattr(f"{module}.CheckExecutor", Spy)
    monkeypatch.delenv("DATABASE_SETUP_VARIABLES", raising=False)
    setup = "CREATE TABLE t AS SELECT 1 AS n, '${TOKEN}' AS s"
    if command[0] == "init":
        arguments = [*command, "--database_setup", setup, "--output", str(tmp_path / "out.yaml")]
    else:
        config_path = tmp_path / "config.yaml"
        config_path.write_text(
            dedent(f"""\
            name: secrets
            database_setup: "{setup}"
            database_accessor: ""
            defaults: {{lower_threshold: 0}}
            check_bundles:
              - name: b
                checks:
                  - {{check_type: CountCheck, table: t, check_column: n}}
            """),
        )
        arguments = [*command, "--config_path", str(config_path)]

    result = CliRunner().invoke(cli, [*arguments, "-dsv", f"TOKEN={SECRET}"])

    assert result.exit_code == 0, result.output
    assert masked == [(SECRET,)]


def test_run_masks_variable_values_in_a_failed_checks_query_error() -> None:
    """A failed check's diagnostics (e.g. its keys query's error) are masked too."""
    from koality.executor import _masked_errors  # noqa: PLC0415

    diagnostics = {"rows": [{"value": SECRET}], "keys_error": f"Could not convert string '{SECRET}'"}

    assert _masked_errors(diagnostics, (SECRET,)) == {
        "rows": [{"value": SECRET}],
        "keys_error": "Could not convert string '***'",
    }
