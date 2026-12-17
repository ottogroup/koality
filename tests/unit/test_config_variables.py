# Copyright (c) 2026 koality maintainers
"""The configuration's `variables` in tables, results and filters (https://github.com/ottogroup/koality/issues/628)."""

from collections.abc import Iterable
from datetime import date
from pathlib import Path
from textwrap import dedent
from typing import Any

import pytest
import yaml
from click.testing import CliRunner
from pydantic import ValidationError

from koality.cli import cli
from koality.exceptions import ConfigError
from koality.models import (
    _CHECK_FIELDS,
    _SQL_EXPRESSIONS,
    VARIABLE_KEYS,
    Config,
    OverwrittenFilterValue,
    _GlobalDefaults,
)

pytestmark = pytest.mark.unit

SECRET = "ya29.super-secret-token"  # noqa: S105 -- fake token for the tests


def _config(variables: object = None, **check: Any) -> dict[str, Any]:  # noqa: ANN401
    data: dict[str, Any] = {
        "name": "v",
        "database_setup": "CREATE SCHEMA ${SCHEMA}; SELECT '${TOKEN}'",
        "database_accessor": "${DB}",
        "defaults": {
            "result_table": "${SCHEMA}.results",
            "keys_table": "${SCHEMA}.keys",
            "schema_table": "${SCHEMA}.schemas",
            "log_path": "logs/${SCHEMA}.log",
            "filters": {"day": {"column": "day", "value": "${DAY}", "type": "date"}},
        },
        "check_bundles": [
            {
                "name": "orders",
                "defaults": {
                    "table": "${SCHEMA}.orders",
                    "filters": {"shop": {"column": "shop", "value": ["${SHOP}"], "operator": "IN"}},
                },
                "checks": [
                    {"check_type": "CountCheck", "check_column": "*", "lower_threshold": 1, **check},
                    {
                        "check_type": "ReconciliationCheck",
                        "left_table": "${SCHEMA}.orders",
                        "right_table": "${SCHEMA}.payments",
                        "right_accessor": "${DB}",
                        "name": "amount",
                        "aggregate": "SUM(amount)",
                        "upper_threshold": 0,
                    },
                ],
            },
        ],
    }
    if variables is not None:
        data["variables"] = variables
    return data


VARIABLES = {"SCHEMA": "analytics", "DAY": "2024-01-02", "SHOP": "EC01", "DB": "warehouse"}


def test_variables_are_substituted_where_they_apply() -> None:
    """Tables, accessors, result_table, keys_table, log_path and filter values take the variables."""
    config = Config.model_validate(_config(VARIABLES))
    count, reconciliation = config.check_bundles[0].checks

    assert config.variables == VARIABLES
    assert config.database_accessor == "warehouse"
    assert config.defaults.result_table == "analytics.results"
    assert config.defaults.keys_table == "analytics.keys"
    assert config.defaults.schema_table == "analytics.schemas"
    assert config.defaults.log_path == "logs/analytics.log"
    assert count.table == "analytics.orders"
    assert count.filters["day"].value == "2024-01-02"
    assert count.filters["shop"].value == ["EC01"]
    assert (reconciliation.left_table, reconciliation.right_table) == ("analytics.orders", "analytics.payments")
    assert reconciliation.right_accessor == "warehouse"


def test_every_key_of_a_table_database_or_path_takes_the_variables() -> None:
    """A new one isn't forgotten in VARIABLE_KEYS nor in the docs (https://github.com/ottogroup/koality/issues/856)."""

    def named(keys: Iterable[str]) -> set[str]:
        parts = {"table", "accessor", "path", "directory", "file", "database", "catalog", "schema"}
        return {key for key in keys if parts & set(key.split("_"))}

    docs = (Path(__file__).parents[2] / "docs" / "configuration.md").read_text(encoding="utf-8")
    listed = docs[docs.index("in these keys of the defaults") : docs.index("Other keys are left\nas they are.")]

    assert named({*_CHECK_FIELDS, *_GlobalDefaults.model_fields}) | set(_SQL_EXPRESSIONS) == VARIABLE_KEYS
    # `koality setup` installs the extensions without the variables' values
    assert named(Config.model_fields) == {"database_accessor", "database_setup", "extension_directory"}
    assert {key for key in VARIABLE_KEYS | {"database_accessor", "database_setup"} if f"`{key}`" not in listed} == set()


@pytest.mark.parametrize(
    ("settings", "overwrite", "value"),
    [
        ({"type": "identifier", "each": True}, "[${SHOP}, B]", ["EC01", "B"]),
        ({"operator": "IN"}, "[A, B]", ["A", "B"]),
        ({"operator": "IN"}, "${SHOP}", ["EC01"]),
        ({}, "[A, B]", "[A, B]"),
        # A variable's value isn't read as YAML, as in a list of the configuration's file
        ({"operator": "IN"}, "[${LIST}, 'x${QUOTE}y']", ["A, [B", "xO'Brien: #1y"]),
        ({"operator": "IN"}, "${LIST}", ["A, [B"]),
        ({"type": "identifier", "each": True}, "${LIST}", "A, [B"),
        ({}, "[${LIST}]", "[A, [B]"),
    ],
)
def test_an_overwritten_value_is_still_read_as_the_filter_takes_it(
    settings: dict[str, Any],
    overwrite: str,
    value: object,
) -> None:
    """A list where it takes one, as without `variables` (https://github.com/ottogroup/koality/issues/855)."""
    data = _config({**VARIABLES, "LIST": "A, [B", "QUOTE": "O'Brien: #1"})
    shop = {"column": "shop", "value": OverwrittenFilterValue(overwrite), **settings}
    data["check_bundles"][0]["defaults"]["filters"] = {"shop": shop}

    assert Config.model_validate(data).check_bundles[0].checks[0].filters["shop"].value == value


def test_an_ambiguous_overwrite_is_an_error() -> None:
    """As without `variables` (https://github.com/ottogroup/koality/issues/763)."""
    data = _config(VARIABLES)
    data["check_bundles"][0]["defaults"]["filters"]["shop"]["value"] = OverwrittenFilterValue("A,B")

    with pytest.raises(ValidationError, match="from -o is ambiguous"):
        Config.model_validate(data)


def test_database_setup_takes_the_declared_variables_and_keeps_the_others() -> None:
    """Its other placeholders are its secret variables (-dsv), which the CLI substitutes."""
    config = Config.model_validate(_config(VARIABLES))

    assert config.database_setup == "CREATE SCHEMA analytics; SELECT '${TOKEN}'"


def test_a_configuration_without_variables_is_left_as_it_is() -> None:
    """Existing configurations behave as before: a ${NAME} outside database_setup is text."""
    data = _config()
    data["defaults"]["filters"]["day"]["value"] = "2024-01-02"
    config = Config.model_validate(data)

    assert config.variables == {}
    assert config.check_bundles[0].checks[0].table == "${SCHEMA}.orders"
    assert config.defaults.result_table == "${SCHEMA}.results"


@pytest.mark.parametrize("variables", [None, {}])
def test_empty_variables_are_none(variables: object) -> None:
    """`variables:` (null) or `{}`, which a dumped configuration has, are read as without them: as before."""
    data = _config()
    data["defaults"]["filters"]["day"]["value"] = "2024-01-02"
    config = Config.model_validate({**data, "variables": variables})

    assert config.variables == {}
    assert config.check_bundles[0].checks[0].table == "${SCHEMA}.orders"
    assert Config.model_validate(config.model_dump()) == config


def test_an_undeclared_variable_is_an_error_naming_where() -> None:
    """The error names the key and the declared variables."""
    with pytest.raises(ValidationError) as error:
        Config.model_validate(_config({"SCHEMA": "a", "DAY": "today", "DB": "w"}))

    assert "check_bundles['orders'].defaults.filters.shop.value[0]: ${SHOP} isn't" in str(error.value)
    assert "declared: SCHEMA, DAY, DB" in str(error.value)


def test_a_variable_without_value_is_an_error() -> None:
    """A variable declared without a default (null) needs one, e.g. from --var."""
    with pytest.raises(ValidationError, match=r"variables SHOP have no value: .*--var SHOP=<value>"):
        Config.model_validate(_config({**VARIABLES, "SHOP": None}))


def test_a_value_with_a_placeholder_is_rejected() -> None:
    """A value isn't substituted again, so that a printed configuration validates to the same."""
    with pytest.raises(ValidationError, match="can't hold a"):
        Config.model_validate(_config({**VARIABLES, "SHOP": "${DAY}"}))


@pytest.mark.parametrize("value", [2024, date(2024, 1, 31), ["a"]])
def test_a_value_is_text(value: object) -> None:
    """E.g. YAML's unquoted date isn't, and would be substituted as Python writes it."""
    with pytest.raises(ValidationError, match=r"variables DAY: a variable's value is text: quote it"):
        Config.model_validate(_config({**VARIABLES, "DAY": value}))


@pytest.mark.parametrize("name", ["1X", "A-B", ""])
def test_a_variable_name_is_an_identifier(name: str) -> None:
    """Only names that a ${NAME} placeholder can have."""
    with pytest.raises(ValidationError, match="variables"):
        Config.model_validate({**_config(), "variables": {name: "x"}})


def test_a_printed_configuration_validates_to_the_same() -> None:
    """Validating the model's dump again (e.g. `koality print`'s output) doesn't change it."""
    config = Config.model_validate(_config(VARIABLES))

    # Without the variables, whose values are in place
    assert Config.model_validate(config.model_dump()) == config.model_copy(update={"variables": {}})


def test_a_printed_configuration_refuses_var(tmp_path: Path) -> None:
    """Its placeholders are substituted already: a --var would change nothing, so it's an error."""
    printed = CliRunner().invoke(cli, ["print", "--config_path", str(_config_file(tmp_path)), "-dsv", "TOKEN=x"])
    path = tmp_path / "printed.yaml"
    path.write_text(printed.stdout, encoding="utf-8")

    result = CliRunner().invoke(cli, ["explain", "--config_path", str(path), "--var", "SCHEMA=prod", "-dsv", "TOKEN=x"])

    assert result.exit_code == 2, result.output
    assert "declares no variable SCHEMA under `variables` (declared: none)" in result.output


def test_the_short_form_and_the_sides_filters_take_variables() -> None:
    """A filter written as its value, and a two-table check's filters_left and filters_right."""
    data = _config(VARIABLES)
    count, reconciliation = data["check_bundles"][0]["checks"]
    count["filters"] = {"shop": ("${SHOP}", "x")}
    reconciliation["filters_left"] = {"shop": {"value": ["${SHOP}"]}}
    reconciliation["filters_right"] = {"shop": {"value": ["${SHOP}", "${DB}"]}}

    count, reconciliation = Config.model_validate(data).check_bundles[0].checks

    assert count.filters["shop"].value == ["EC01", "x"]
    assert reconciliation.filters_left is not None
    assert reconciliation.filters_right is not None
    assert reconciliation.filters_left["shop"].value == ["EC01"]
    assert reconciliation.filters_right["shop"].value == ["EC01", "warehouse"]


@pytest.mark.parametrize("variable", ["1000", "0123", "1.10", "EC01"])
def test_a_filter_value_stays_text(variable: str) -> None:
    """As a quoted value in YAML, e.g. a code compared with a text column (DuckDB casts the text for a number's)."""
    data = _config({**VARIABLES, "CODE": variable})
    data["check_bundles"][0]["checks"][0]["filters"] = {"code": {"column": "c", "value": "${CODE}"}}

    assert Config.model_validate(data).check_bundles[0].checks[0].filters["code"].value == variable


def test_a_checks_sql_takes_variables() -> None:
    """E.g. a CustomSqlCheck joining a table of the environment's schema."""
    data = _config(VARIABLES)
    data["check_bundles"][0]["checks"][0] = {
        "check_type": "CustomSqlCheck",
        "name": "orphans",
        "sql": "SELECT COUNT(*) AS value FROM {table} JOIN ${SCHEMA}.customers USING (id)",
        "upper_threshold": 0,
    }

    assert Config.model_validate(data).check_bundles[0].checks[0].sql == (
        "SELECT COUNT(*) AS value FROM {table} JOIN analytics.customers USING (id)"
    )


def test_other_texts_are_left_as_they_are() -> None:
    """E.g. a check's extra_info, which isn't one of the keys that take variables."""
    config = Config.model_validate(_config(VARIABLES, extra_info="see ${SCHEMA}"))

    assert config.check_bundles[0].checks[0].extra_info == "see ${SCHEMA}"


def _config_file(tmp_path: Path) -> Path:
    path = tmp_path / "checks.yaml"
    path.write_text(
        dedent("""\
        name: v
        variables:
          SCHEMA: analytics_dev
        database_setup: "CREATE SCHEMA ${SCHEMA}; SELECT '${TOKEN}'"
        defaults:
          result_table: ${SCHEMA}.results
        check_bundles:
          - name: orders
            defaults:
              table: ${SCHEMA}.orders
            checks:
              - {check_type: CountCheck, check_column: "*", lower_threshold: 1}
        """),
        encoding="utf-8",
    )
    return path


def test_print_shows_the_values_of_var_and_hides_the_secrets(tmp_path: Path) -> None:
    """--var replaces a default; print shows the substituted values, but not database_setup's secret ones."""
    result = CliRunner().invoke(
        cli,
        ["print", "--config_path", str(_config_file(tmp_path)), "--var", "SCHEMA=analytics", "-dsv", f"TOKEN={SECRET}"],
    )

    assert result.exit_code == 0, result.output
    printed = yaml.safe_load(result.output)
    # Substituted: a --var for the printed configuration would change nothing, so it's refused there
    assert "variables" not in printed
    assert printed["defaults"]["result_table"] == "analytics.results"
    assert printed["check_bundles"][0]["checks"][0]["table"] == "analytics.orders"
    assert printed["database_setup"] == "CREATE SCHEMA analytics; SELECT '${TOKEN}'"
    assert SECRET not in result.output


def test_print_shows_the_defaults_without_var(tmp_path: Path) -> None:
    """Without --var, the variables' defaults."""
    result = CliRunner().invoke(cli, ["print", "--config_path", str(_config_file(tmp_path)), "-dsv", "TOKEN=x"])

    assert result.exit_code == 0, result.output
    assert yaml.safe_load(result.output)["check_bundles"][0]["checks"][0]["table"] == "analytics_dev.orders"


@pytest.mark.parametrize("command", ["run", "validate", "explain", "print"])
def test_var_needs_a_declared_variable(tmp_path: Path, command: str) -> None:
    """A mistyped --var is an error naming the declared variables, not ignored."""
    result = CliRunner().invoke(
        cli,
        [command, "--config_path", str(_config_file(tmp_path)), "--var", "SCHEME=analytics", "-dsv", "TOKEN=x"],
    )

    assert result.exit_code == 2, result.output
    assert "--var: the configuration declares no variable SCHEME under `variables` (declared: SCHEMA)" in result.output


def test_var_needs_the_name_value_format(tmp_path: Path) -> None:
    """As -dsv."""
    result = CliRunner().invoke(cli, ["print", "--config_path", str(_config_file(tmp_path)), "--var", "SCHEMA"])

    assert result.exit_code == 2, result.output
    assert "Expected format: VAR_NAME=value" in result.output


def test_a_secret_variable_of_a_declared_name_is_an_error(tmp_path: Path) -> None:
    """A declared variable is printed and written as substituted: -dsv can't set it."""
    result = CliRunner().invoke(
        cli,
        ["print", "--config_path", str(_config_file(tmp_path)), "-dsv", "TOKEN=x", "-dsv", "SCHEMA=prod"],
    )

    assert result.exit_code == 2, result.output
    assert "SCHEMA is one of the configuration's `variables`, which aren't secret" in result.output
    assert "--var SCHEMA=<value>" in result.output


def test_the_environments_variable_of_a_declared_name_is_left_out(tmp_path: Path) -> None:
    """DATABASE_SETUP_VARIABLES may hold it for another configuration: the declared one's value is used, unmasked."""
    result = CliRunner().invoke(
        cli,
        ["validate", "--config_path", str(_config_file(tmp_path)), "--var", "SCHEMA=analytics"],
        env={"DATABASE_SETUP_VARIABLES": "SCHEMA=elsewhere,TOKEN=x"},
    )
    printed = CliRunner().invoke(
        cli,
        ["print", "--config_path", str(_config_file(tmp_path)), "--show-secrets"],
        env={"DATABASE_SETUP_VARIABLES": "SCHEMA=elsewhere,TOKEN=xyzw"},
    )

    assert result.exit_code == 0, result.output
    assert printed.exit_code == 0, printed.output
    assert "DATABASE_SETUP_VARIABLES sets SCHEMA, which the configuration declares under `variables`" in result.stderr
    assert yaml.safe_load(printed.stdout)["database_setup"] == "CREATE SCHEMA analytics_dev; SELECT 'xyzw'"


def test_a_filter_named_variables_can_still_be_overwritten(tmp_path: Path) -> None:
    """-o refuses only a declared variable's name."""
    path = _config_file(tmp_path)
    text = path.read_text(encoding="utf-8").replace(
        "  result_table: ${SCHEMA}.results\n",
        "  result_table: ${SCHEMA}.results\n  filters:\n    variables: {column: v, value: a}\n",
    )
    path.write_text(text, encoding="utf-8")

    result = CliRunner().invoke(cli, ["print", "--config_path", str(path), "-dsv", "TOKEN=x", "-o", "variables=b"])

    assert result.exit_code == 0, result.output
    assert yaml.safe_load(result.stdout)["defaults"]["filters"]["variables"]["value"] == "b"


def test_overwrites_cant_set_a_variable(tmp_path: Path) -> None:
    """--var does, -o would read it as one of the defaults."""
    result = CliRunner().invoke(
        cli,
        ["print", "--config_path", str(_config_file(tmp_path)), "-dsv", "TOKEN=x", "-o", "variables.SCHEMA=b"],
    )

    assert result.exit_code == 2, result.output
    assert "-o can't set a variable of `variables`: set it with --var NAME=value" in result.output


def test_setup_takes_var(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """And doesn't need a value of a variable without a default (https://github.com/ottogroup/koality/issues/628)."""
    path = _config_file(tmp_path)
    path.write_text(path.read_text(encoding="utf-8").replace("SCHEMA: analytics_dev", "SCHEMA:"), encoding="utf-8")
    installed = []
    monkeypatch.setattr("koality.cli._install_extensions", lambda *args, **_: installed.append(args))
    text = path.read_text(encoding="utf-8").replace("name: v\n", "name: v\nextensions: [json]\n")
    # A date filter's value too, which an empty one isn't
    text = text.replace(
        "  result_table: ${SCHEMA}.results\n",
        "  result_table: ${SCHEMA}.results\n  filters:\n    day: {column: d, value: '${DAY}', type: date}\n",
    ).replace("  SCHEMA:\n", "  SCHEMA:\n  DAY:\n")
    path.write_text(text, encoding="utf-8")

    without = CliRunner().invoke(cli, ["setup", "--config_path", str(path)])
    with_var = CliRunner().invoke(
        cli,
        ["setup", "--config_path", str(path), "--var", "SCHEMA=prod", "--var", "DAY=2024-01-31"],
    )
    mistyped = CliRunner().invoke(cli, ["setup", "--config_path", str(path), "--var", "SCHEME=prod"])

    # The extensions don't take variables: one without a value doesn't need one there
    assert without.exit_code == 0, without.output
    assert with_var.exit_code == 0, with_var.output
    assert len(installed) == 2
    assert mistyped.exit_code == 2, mistyped.output
    assert "declares no variable SCHEME" in mistyped.output


def test_from_yaml_takes_variables(tmp_path: Path) -> None:
    """As --var, an undeclared one is a ConfigError."""
    path = _config_file(tmp_path)
    text = path.read_text(encoding="utf-8")

    config = Config.from_yaml(text, path, variables={"SCHEMA": "prod"})

    assert config.check_bundles[0].checks[0].table == "prod.orders"
    with pytest.raises(ConfigError, match="declares no variable SCHEME"):
        Config.from_yaml(text, path, variables={"SCHEME": "prod"})


def test_validate_reports_an_undeclared_variable(tmp_path: Path) -> None:
    """A clear configuration error, exit code 2."""
    path = _config_file(tmp_path)
    path.write_text(path.read_text(encoding="utf-8").replace("${SCHEMA}.orders", "${SCHEMAS}.orders"), encoding="utf-8")
    result = CliRunner().invoke(cli, ["validate", "--config_path", str(path), "-dsv", "TOKEN=x"])

    assert result.exit_code == 2, result.output
    assert "check_bundles['orders'].defaults.table: ${SCHEMAS} isn't one of the configuration's variables" in (
        result.output
    )


def test_model_instances_of_a_configuration_built_in_code() -> None:
    """Defaults take the variables; a bundle, validated with its checks, can't: an error rather than ignored."""
    from koality.models import _CheckBundle, _GlobalDefaults, _LocalDefaults  # noqa: PLC0415

    check = {"check_type": "CountCheck", "check_column": "*", "lower_threshold": 1}
    config = Config.model_validate(
        {
            "name": "v",
            "variables": {"S": "prod"},
            "defaults": _GlobalDefaults(result_table="${S}.results"),
            "check_bundles": [{"name": "b", "defaults": _LocalDefaults(table="${S}.t"), "checks": [check]}],
        },
    )
    bundle = _CheckBundle.model_validate({"name": "b", "checks": [{**check, "table": "${S}.t"}]})

    assert config.defaults.result_table == "prod.results"
    assert config.check_bundles[0].checks[0].table == "prod.t"
    with pytest.raises(ValidationError, match=r"check_bundles\[0\]\.checks\[0\] is a model instance with a"):
        Config.model_validate({"name": "v", "variables": {"S": "prod"}, "check_bundles": [bundle]})


def test_model_instances_without_placeholders_are_left_as_they_are() -> None:
    """A check instance inherits no defaults, as without variables; a placeholder elsewhere (an alert's) is text."""
    from koality.models import _CheckBundle, _CountCheck  # noqa: PLC0415

    check = _CountCheck(check_type="CountCheck", check_column="*", table="t", lower_threshold=1)
    alerts = [{"type": "slack", "url": "${SLACK_WEBHOOK_URL}"}]
    bundle = _CheckBundle.model_validate({"name": "c", "defaults": {"alerts": alerts}, "checks": [check]})
    data = {
        "name": "v",
        "defaults": {"filters": {"d": {"column": "d", "value": "2024-01-01", "type": "date"}}},
        "check_bundles": [{"name": "b", "checks": [check]}, bundle],
    }

    without = Config.model_validate(data)
    with_variables = Config.model_validate({**data, "variables": {"S": "x"}})

    assert with_variables.check_bundles == without.check_bundles
    assert with_variables.check_bundles[0].checks[0].filters == {}
