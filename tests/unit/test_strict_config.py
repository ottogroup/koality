# Copyright (c) 2026 koality maintainers
"""Unit tests for rejecting unknown configuration keys."""

import re
from pathlib import Path
from random import Random

import pytest
import yaml
from click.testing import CliRunner
from pydantic import ValidationError

from koality.cli import EXIT_ERROR, _apply_overwrites_to_dict, cli
from koality.exceptions import ConfigSyntaxError
from koality.executor import create_checks
from koality.models import Config, _LocalDefaults, load_yaml

pytestmark = pytest.mark.unit


def _config(
    *,
    check: dict | None = None,
    bundle: dict | None = None,
    defaults: dict | None = None,
    **root: object,
) -> dict:
    """Return a valid config dict with one CountCheck, patched at the check, bundle, defaults or root level.

    The defaults give every check a lower_threshold: a check without thresholds is rejected.
    """
    check_dict = {"check_type": "CountCheck", "table": "orders", "check_column": "*"} | (check or {})
    bundle_dict = {"name": "orders", "checks": [check_dict]} | (bundle or {})
    return {
        "name": "strict",
        "database_setup": "",
        "database_accessor": "",
        "defaults": {"lower_threshold": 0} | (defaults or {}),
        "check_bundles": [bundle_dict],
        **root,
    }


def _unknown_key_locations(config: dict) -> list[tuple]:
    with pytest.raises(ValidationError) as exc_info:
        Config.model_validate(config)
    return [error["loc"] for error in exc_info.value.errors() if error["type"] == "extra_forbidden"]


@pytest.mark.parametrize(
    ("config", "location"),
    [
        pytest.param(
            _config(check={"uper_threshold": 5}),
            ("check_bundles", 0, "checks", 0, "CountCheck", "uper_threshold"),
            id="check",
        ),
        pytest.param(
            _config(check={"filters": {"d": {"colum": "d", "value": "2024-01-01"}}}),
            ("check_bundles", 0, "checks", 0, "CountCheck", "filters", "d", "colum"),
            id="filter",
        ),
        pytest.param(_config(bundle={"description": "x"}), ("check_bundles", 0, "description"), id="bundle"),
        pytest.param(_config(databse_setup="x"), ("databse_setup",), id="root"),
    ],
)
def test_unknown_keys_are_rejected(config: dict, location: tuple) -> None:
    """Test that a typo anywhere is reported at its location, including the check type, instead of ignored."""
    assert _unknown_key_locations(config) == [location]


def test_errors_name_only_the_actual_check_type() -> None:
    """Test that checks are matched on check_type, so errors are not repeated for every check type."""
    with pytest.raises(ValidationError) as exc_info:
        Config.model_validate(_config(check={"uper_threshold": 5}))
    assert exc_info.value.error_count() == 1


def test_run_level_defaults_are_not_merged_into_checks() -> None:
    """Test that settings like result_table stay in the global defaults and don't fail the checks."""
    config = Config.model_validate(
        _config(
            defaults={
                "result_table": "dqm_results",
                "log_path": "dqm.log",
                "verbose": True,
                "identifier_format": "identifier",
                "identifier_placeholder": "ALL",
                "monitor_only": True,
            },
        ),
    )
    check = config.check_bundles[0].checks[0]
    assert config.defaults.result_table == "dqm_results"
    assert check.monitor_only is True


def test_log_mode_is_a_run_level_setting() -> None:
    """Test that log_mode defaults to overwrite, takes append, and is rejected otherwise or in a bundle's defaults."""
    assert Config.model_validate(_config()).defaults.log_mode == "overwrite"
    assert Config.model_validate(_config(defaults={"log_mode": "append"})).defaults.log_mode == "append"
    with pytest.raises(ValidationError):
        Config.model_validate(_config(defaults={"log_mode": "rotate"}))
    with pytest.raises(ValidationError, match="Unknown key\\(s\\): 'log_mode'"):
        Config.model_validate(_config(bundle={"defaults": {"log_mode": "append"}}))


@pytest.mark.parametrize(
    ("config", "location"),
    [
        pytest.param(_config(defaults={"uper_threshold": 5}), ("defaults",), id="global-defaults"),
        pytest.param(
            _config(bundle={"defaults": {"uper_threshold": 5}}),
            ("check_bundles", 0, "defaults"),
            id="bundle-defaults",
        ),
        pytest.param(
            _config(bundle={"defaults": {"uper_threshold": 5}, "checks": []}),
            ("check_bundles", 0, "defaults"),
            id="bundle-without-checks",
        ),
    ],
)
def test_unknown_default_keys_are_reported_once_where_written(config: dict, location: tuple) -> None:
    """Test that a typo in defaults is one error at the defaults, with a hint, not one per check."""
    with pytest.raises(ValidationError) as exc_info:
        Config.model_validate(config)
    errors = exc_info.value.errors()
    assert [error["loc"] for error in errors] == [location]
    assert "'uper_threshold' (did you mean 'upper_threshold'?)" in errors[0]["msg"]


def test_run_level_settings_in_bundle_defaults_are_rejected() -> None:
    """Test that a run-level setting in a bundle's defaults is reported; it only applies to the whole run."""
    with pytest.raises(ValidationError) as exc_info:
        Config.model_validate(_config(bundle={"defaults": {"result_table": "dqm_results"}}))
    assert [error["loc"] for error in exc_info.value.errors()] == [("check_bundles", 0, "defaults")]
    assert "'result_table'" in exc_info.value.errors()[0]["msg"]


def test_defaults_apply_only_to_check_types_with_that_argument() -> None:
    """Test that a default is not applied to check types without that argument, e.g. `table` to MatchRateCheck."""
    config = Config.model_validate(
        _config(
            defaults={"table": "orders", "regex_to_match": "^S"},
            bundle={
                "checks": [
                    {"check_type": "CountCheck", "check_column": "*"},
                    {"check_type": "RegexMatchCheck", "check_column": "shop"},
                    {
                        "check_type": "MatchRateCheck",
                        "left_table": "orders",
                        "right_table": "shops",
                        "check_column": "shop",
                        "join_columns": ["shop"],
                    },
                ],
            },
        ),
    )
    count, regex, match_rate = config.check_bundles[0].checks
    assert (count.table, regex.table, regex.regex_to_match) == ("orders", "orders", "^S")
    assert not hasattr(count, "regex_to_match")
    assert not hasattr(match_rate, "table")


def test_bundle_null_unsets_global_default() -> None:
    """Test that a bundle can unset a global default with null."""
    config = Config.model_validate(
        _config(defaults={"extra_info": "global"}, bundle={"defaults": {"extra_info": None}}),
    )
    assert config.check_bundles[0].checks[0].extra_info is None


def test_extra_info_and_date_info_are_check_fields() -> None:
    """Test that extra_info and date_info can be set from YAML, also through bundle defaults."""
    config = Config.model_validate(
        _config(bundle={"defaults": {"date_info": "daily load"}}, check={"extra_info": "Ask the data team."}),
    )
    check = config.check_bundles[0].checks[0]
    assert (check.extra_info, check.date_info) == ("Ask the data team.", "daily load")


def test_validate_names_unknown_key_and_check(tmp_path: Path) -> None:
    """Test that `koality validate` fails and names the unknown key and the check type."""
    config_path = tmp_path / "config.yaml"
    config_path.write_text(yaml.safe_dump(_config(check={"uper_threshold": 5})))

    result = CliRunner().invoke(cli, ["validate", "--config_path", str(config_path)])

    assert result.exit_code == 2
    assert "check_bundles.0.checks.0.CountCheck.uper_threshold" in result.output
    assert (
        "Bundle 'orders', check 0 (CountCheck): unknown option 'uper_threshold'. Did you mean 'upper_threshold'?"
        in result.output
    )


@pytest.mark.parametrize(
    ("patch", "location", "message"),
    [
        (
            {"check": {"check_type": "CountChek"}},
            "check_bundles.0.checks.0",
            (
                "Bundle 'orders', check 0: unknown check_type 'CountChek'. Did you mean 'CountCheck'? (All check "
                "types: https://ottogroup.github.io/koality/checks/)"
            ),
        ),
        # Ignoring case and _, and not the deprecated ValuesInSetCheck
        (
            {"check": {"check_type": "value_set"}},
            "check_bundles.0.checks.0",
            "unknown check_type 'value_set'. Did you mean 'ValueSetCheck'?",
        ),
        (
            {"check": {"column": "id"}},
            "check_bundles.0.checks.0.CountCheck.column",
            "Bundle 'orders', check 0 (CountCheck): unknown option 'column'. Did you mean 'check_column'?",
        ),
        ({"check_bundle": []}, "check_bundle", "Unknown key 'check_bundle'. Did you mean 'check_bundles'?"),
        ({"default": {}}, "default", "Unknown key 'default'. Did you mean 'defaults'?"),
        (
            {"defaults": {"filters": {"day": {"column": "d", "val": "2024-01-01", "type": "date"}}}},
            "defaults.filters.day.val",
            "Unknown key 'val'. Did you mean 'value'?",
        ),
        (
            {"bundle": {"defualts": {}}},
            "check_bundles.0.defualts",
            "Unknown key 'defualts'. Did you mean 'defaults'?",
        ),
        # No suggestion without a close name
        ({"bundle": {"xyz": 1}}, "check_bundles.0.xyz", "Unknown key 'xyz'. ["),
        # Of a union's member
        (
            {"check": {"diagnostics": {"sample_sise": 3}}},
            "check_bundles.0.checks.0.CountCheck.diagnostics.DiagnosticsConfig.sample_sise",
            "Bundle 'orders', check 0 (CountCheck): unknown key 'sample_sise'. Did you mean 'sample_size'?",
        ),
    ],
    ids=[
        "check type",
        "check type's spelling",
        "option",
        "root key",
        "defaults",
        "filter key",
        "bundle key",
        "far",
        "union member",
    ],
)
def test_unknown_names_suggest_the_closest(patch: dict, location: str, message: str) -> None:
    """A misspelled check_type or key names the closest valid name (https://github.com/ottogroup/koality/issues/654).

    Instead of pydantic's list of all check types, resp. "Extra inputs are not permitted", and its link.
    """
    config = _config(**{key: value for key, value in patch.items() if key in ("check", "bundle", "defaults")})
    config |= {key: value for key, value in patch.items() if key not in ("check", "bundle", "defaults")}

    with pytest.raises(ValidationError) as excinfo:
        Config.model_validate(config)

    text = str(excinfo.value)
    assert f"{location}\n  " in text
    assert message in text
    assert "errors.pydantic.dev" not in text.split(location)[1].split("\n")[1]
    assert location in [".".join(map(str, error["loc"])) for error in excinfo.value.errors()]
    assert any(message.removesuffix(" [") in error["msg"] for error in excinfo.value.errors())


@pytest.mark.parametrize(
    "config",
    [
        _config(defaults={"check_type": "NullRatioChek"}),
        _config(bundle={"defaults": {"check_type": "NullRatioChek"}}),
    ],
    ids=["defaults", "bundle defaults"],
)
def test_an_unknown_check_type_of_the_defaults_suggests_the_closest(config: dict) -> None:
    """As a check's (https://github.com/ottogroup/koality/issues/654)."""
    with pytest.raises(ValidationError) as excinfo:
        Config.model_validate(config)

    assert (
        "Unknown check_type 'NullRatioChek'. Did you mean 'NullRatioCheck'? (All check types: "
        "https://ottogroup.github.io/koality/checks/)"
    ) in str(excinfo.value)
    assert "'AverageCheck'" not in str(excinfo.value)


def test_unknown_names_keep_the_other_errors() -> None:
    """The other errors stay as pydantic writes them, with their type."""
    with pytest.raises(ValidationError) as excinfo:
        Config.model_validate(_config(check={"uper_threshold": 5, "lower_threshold": "x"}))

    assert [error["type"] for error in excinfo.value.errors()] == ["float_parsing", "extra_forbidden"]
    assert "Input should be a valid number" in str(excinfo.value)


def test_shorthand_filter_values_stay_per_check() -> None:
    """Test that `filters: {shop_id: X}` on one check doesn't leak into sibling checks via shared defaults."""
    config = Config.model_validate(
        _config(
            bundle={
                "defaults": {"filters": {"shop_id": {"column": "shop_code", "type": "identifier"}}},
                "checks": [
                    {
                        "check_type": "CountCheck",
                        "table": "orders",
                        "check_column": "*",
                        "filters": {"shop_id": "SHOP001"},
                    },
                    {
                        "check_type": "CountCheck",
                        "table": "orders",
                        "check_column": "*",
                        "filters": {"shop_id": "SHOP002"},
                    },
                ],
            },
        ),
    )
    assert [check.filters["shop_id"].value for check in config.check_bundles[0].checks] == ["SHOP001", "SHOP002"]
    assert config.check_bundles[0].defaults.filters["shop_id"].value is None


def test_printed_config_validates_again() -> None:
    """Test that `koality print` output (a full dump, with None defaults and persist_results) validates again."""
    config = Config.model_validate(_config(defaults={"result_table": "dqm_results"}))
    dumped = config.model_dump()
    assert Config.model_validate(dumped) == config


@pytest.mark.parametrize("level", ["root", "bundle"])
def test_null_defaults_are_no_defaults(level: str) -> None:
    """An empty `defaults:` is none, rather than crashing the merge (https://github.com/ottogroup/koality/issues/550)."""
    config = _config(check={"lower_threshold": 1})
    if level == "root":
        config["defaults"] = None
    else:
        config["check_bundles"][0]["defaults"] = None
    validated = Config.model_validate(config)
    assert validated.check_bundles[0].defaults.filters == {}
    assert validated.check_bundles[0].checks[0].lower_threshold == 1

    # An overwrite of the bundle's defaults applies to an empty one too
    _apply_overwrites_to_dict(config, [("check_bundles.orders.monitor_only", "true")])
    assert Config.model_validate(config).check_bundles[0].checks[0].monitor_only


def test_persist_results_must_match_result_table() -> None:
    """Test that persist_results, a derived field, can't silently disagree with result_table."""
    with pytest.raises(ValidationError, match="persist_results is derived from result_table"):
        Config.model_validate(_config(defaults={"result_table": "dqm_results", "persist_results": False}))


def test_result_table_overwrite_on_printed_config() -> None:
    """Test that `-o result_table=...` on `koality print` output (with persist_results: false) validates."""
    dumped = Config.model_validate(_config()).model_dump()
    _apply_overwrites_to_dict(dumped, [("result_table", "dqm_results")])
    assert Config.model_validate(dumped).defaults.persist_results is True


def test_string_overwrites_stay_strings() -> None:
    """Test that digit-only overwrites of string fields are not converted to int."""
    config = _config()
    _apply_overwrites_to_dict(config, [("identifier_placeholder", "0")])
    assert Config.model_validate(config).defaults.identifier_placeholder == "0"


def test_unknown_keys_of_mixed_types_are_a_validation_error() -> None:
    """Test that non-string unknown keys are reported, not a TypeError while sorting them."""
    with pytest.raises(ValidationError, match="Unknown key"):
        Config.model_validate(_config(defaults={1: "a", "tabel": "x"}))


def test_bundle_defaults_model_instance_keeps_check_keys() -> None:
    """Test that a bundle defaults model built in code still passes keys like `table` to its checks."""
    config = _config(bundle={"defaults": _LocalDefaults.model_validate({"table": "orders_archive"})})
    del config["check_bundles"][0]["checks"][0]["table"]
    assert Config.model_validate(config).check_bundles[0].checks[0].table == "orders_archive"


@pytest.mark.parametrize(
    ("config", "message"),
    [
        pytest.param(
            _config(bundle={"defaults": {"join_columns": ["id"]}}),
            "bundle 'orders' defaults ['join_columns']",
            id="bundle",
        ),
        pytest.param(_config(defaults={"iqr_factor": 1.5}), "defaults ['iqr_factor']", id="global"),
    ],
)
def test_default_used_by_no_check_is_rejected(config: dict, message: str) -> None:
    """Test that a type-specific default none of its checks accepts is an error instead of silently dropped."""
    with pytest.raises(ValidationError, match=re.escape(message)):
        Config.model_validate(config)


def test_global_default_used_by_a_check_in_another_bundle_is_accepted() -> None:
    """Test that a global default only needs one check in the whole config to apply to."""
    config = _config(defaults={"regex_to_match": "^S"})
    config["check_bundles"].append(
        {"name": "regex", "checks": [{"check_type": "RegexMatchCheck", "table": "orders", "check_column": "shop"}]},
    )
    assert Config.model_validate(config).check_bundles[1].checks[0].regex_to_match == "^S"


def test_filter_typo_in_defaults_is_reported_once() -> None:
    """Test that a typo inside a default filter is one error at the defaults, not one more per check."""
    config = _config(defaults={"filters": {"d": {"colum": "d", "value": "2024-01-01"}}})
    config["check_bundles"][0]["checks"].append({"check_type": "CountCheck", "table": "orders", "check_column": "*"})
    with pytest.raises(ValidationError) as exc_info:
        Config.model_validate(config)
    assert [error["loc"] for error in exc_info.value.errors()] == [("defaults", "filters", "d", "colum")]


@pytest.mark.parametrize(
    "patch",
    [
        pytest.param({"check": {"check_type": ["CountCheck"]}}, id="unhashable-check-type"),
        pytest.param({"bundle": {"checks": None}}, id="null-checks"),
    ],
)
def test_malformed_checks_are_a_validation_error(patch: dict) -> None:
    """Test that malformed checks are reported as a validation error rather than crashing the merge."""
    with pytest.raises(ValidationError):
        Config.model_validate(_config(**patch))


@pytest.mark.parametrize("filters", [5, [1], "abc"])
@pytest.mark.parametrize(
    ("level", "location"),
    [
        ("check", ("check_bundles", 0, "checks", 0, "CountCheck", "filters")),
        ("bundle", ("check_bundles", 0, "defaults", "filters")),
        ("defaults", ("defaults", "filters")),
    ],
)
def test_filters_that_arent_a_mapping_are_a_validation_error(filters: object, level: str, location: tuple) -> None:
    """Not an AttributeError of the defaults' merge (https://github.com/ottogroup/koality/issues/727)."""
    patch = {"defaults": {"filters": filters}} if level == "bundle" else {"filters": filters}
    with pytest.raises(ValidationError) as exc_info:
        Config.model_validate(_config(**{level: patch}))
    assert [(error["loc"], error["type"]) for error in exc_info.value.errors()] == [(location, "dict_type")]


@pytest.mark.parametrize("filters", [None, [], ""])
def test_empty_filters_of_a_check_take_the_defaults(filters: object) -> None:
    """As before https://github.com/ottogroup/koality/issues/727."""
    config = Config.model_validate(
        _config(defaults={"filters": {"d": {"column": "d", "value": "x"}}}, check={"filters": filters}),
    )
    assert list(config.check_bundles[0].checks[0].filters) == ["d"]


def test_persist_results_overwrite_on_check_is_unknown_key() -> None:
    """Test that `-o check_bundles.<b>.0.persist_results=...` is set as a field, not treated as a filter."""
    config = _config()
    _apply_overwrites_to_dict(config, [("check_bundles.orders.0.persist_results", "true")])
    assert config["check_bundles"][0]["checks"][0]["persist_results"] == "true"


def test_a_check_without_check_column_is_a_validation_error() -> None:
    """Every check reads a column, so a missing check_column is reported when the config is validated."""
    with pytest.raises(ValidationError, match=r"checks\.0\.RelCountChangeCheck\.check_column"):
        Config.model_validate(
            _config(bundle={"checks": [{"check_type": "RelCountChangeCheck", "table": "orders", "rolling_days": 7}]}),
        )


def test_check_column_from_the_bundle_defaults_is_enough() -> None:
    """check_column may come from the defaults, which are merged into each check before validation."""
    config = Config.model_validate(
        _config(
            bundle={
                "defaults": {"check_column": "*"},
                "checks": [{"check_type": "RelCountChangeCheck", "table": "orders", "rolling_days": 7}],
            },
        ),
    )
    assert config.check_bundles[0].checks[0].check_column == "*"


def test_an_empty_check_column_is_a_validation_error() -> None:
    """An empty check_column names no column, like a missing one."""
    with pytest.raises(ValidationError, match="check_column is required"):
        Config.model_validate(
            _config(bundle={"checks": [{"check_type": "NullRatioCheck", "table": "orders", "check_column": " "}]}),
        )


def test_check_column_star_is_rejected_for_a_check_reading_column_values() -> None:
    """Only the checks that count rows accept "*"; for any other check it would build invalid SQL."""
    with pytest.raises(ValidationError, match=r"only supported by CountCheck, RelCountChangeCheck and RelChangeCheck"):
        Config.model_validate(
            _config(bundle={"checks": [{"check_type": "NullRatioCheck", "table": "orders", "check_column": "*"}]}),
        )


@pytest.mark.parametrize(
    ("text", "value"),
    [
        ("NO", "NO"),
        ("off", "off"),
        ("Yes", "Yes"),
        ("12:30", "12:30"),
        ("010", 10),
        ("0x1F", 31),
        ("true", True),
        ("False", False),
        ("1.5", 1.5),
        ("1e3", 1000.0),
        ("~", None),
        ("!!int 0b101", 5),
    ],
)
def test_yaml_is_read_with_yaml_1_2_booleans_and_numbers(text: str, value: object) -> None:
    """Unquoted yes/no/on/off and 12:30 stay text, 010 is decimal; only true/false are booleans (YAML 1.2)."""
    assert load_yaml(f"value: {text}") == {"value": value}


def test_config_from_yaml_keeps_a_filter_value_like_no_as_text() -> None:
    """A filter value NO (e.g. Norway) is the text "NO", not False (0), as PyYAML's YAML 1.1 would read it."""
    text = """
name: x
database_setup: ""
database_accessor: ""
defaults:
  filters:
    country: {column: country, value: NO}
check_bundles:
  - name: b
    checks:
      - {check_type: NullRatioCheck, table: t, check_column: c, upper_threshold: 0.1}
"""
    assert Config.from_yaml(text).check_bundles[0].checks[0].filters["country"].value == "NO"


def test_an_explicit_int_that_is_no_integer_is_a_yaml_error() -> None:
    """A YAMLError is reported as an invalid configuration, not with a traceback."""
    with pytest.raises(yaml.YAMLError, match="expected an integer"):
        load_yaml('value: !!int ""')


@pytest.mark.parametrize(
    ("text", "line"),
    [
        pytest.param("checks: [a]\nchecks: [b]", 2, id="top level"),
        pytest.param("bundle:\n  checks: [a]\n  name: b\n  checks: [b]", 4, id="nested"),
        pytest.param("check: {lower_threshold: 1, lower_threshold: 0}", 1, id="flow mapping"),
        pytest.param("value: 1\n'value': 2", 2, id="quoted"),
        pytest.param("a: &a {x: 1}\nb: &b {x: 2}\nc:\n  <<: *a\n  <<: *b", 5, id="merge"),
    ],
)
def test_a_key_written_twice_is_a_yaml_error(text: str, line: int) -> None:
    """Naming the key and its line, not the last one kept (https://github.com/ottogroup/koality/issues/634)."""
    with pytest.raises(yaml.YAMLError, match=r"found duplicate key '(\w+|<<)'") as error:
        load_yaml(text)
    assert error.value.problem_mark.line + 1 == line  # ty:ignore[unresolved-attribute]


def test_keys_equal_in_python_are_written_twice() -> None:
    """Such as true and 1, which a dict keeps one of; a key `=` is text, as PyYAML reads it."""
    with pytest.raises(yaml.YAMLError, match="found duplicate key 1"):
        load_yaml("true: a\n1: b")
    assert load_yaml("=: a\nb: 1") == {"=": "a", "b": 1}


def test_a_key_of_a_merge_can_be_written_again() -> None:
    """Which overrides the merged one, as YAML's merge keys do."""
    assert load_yaml("base: &base {a: 1, b: 2}\ncheck:\n  <<: *base\n  b: 3")["check"] == {"a": 1, "b": 3}
    # Also in a mapping merged into another one before its own construction, which flattens it then
    text = "other: &other {a: 1}\nouter: {inner: &base {<<: *other, a: 2}}\nz: {<<: *base}"
    assert load_yaml(text) == {"other": {"a": 1}, "outer": {"inner": {"a": 2}}, "z": {"a": 2}}
    with pytest.raises(yaml.YAMLError, match="found duplicate key 'a'"):
        load_yaml("other: &other {a: 1}\nouter: {inner: &base {<<: *other, a: 2, a: 3}}\nz: {<<: *base}")


def test_a_key_written_twice_in_an_included_file_is_an_error(tmp_path: Path) -> None:
    """Which names the file (https://github.com/ottogroup/koality/issues/634)."""
    (tmp_path / "bundle.yaml").write_text("name: b\nchecks: []\nchecks: []\n")
    config_path = tmp_path / "checks.yaml"
    config_path.write_text("name: x\ninclude: bundle.yaml\n")

    result = CliRunner().invoke(cli, ["validate", "--config_path", str(config_path)])

    assert result.exit_code == EXIT_ERROR
    assert "bundle.yaml' is invalid" in result.output
    # Without the key, which may be a secret's of a file in the tree (https://github.com/ottogroup/koality/issues/777)
    assert "found duplicate key (line 3, column 1)" in result.output


def test_an_explicit_bool_that_is_no_boolean_is_a_yaml_error() -> None:
    """PyYAML fails an explicit !!bool that is no boolean with a KeyError; koality reports it as a YAMLError."""
    with pytest.raises(yaml.YAMLError, match="expected a boolean"):
        load_yaml("value: !!bool maybe")


def test_print_reports_a_yaml_error_as_an_invalid_configuration(tmp_path: Path) -> None:
    """`koality print` reports a YAML error as an invalid configuration, not with a traceback."""
    config_path = tmp_path / "checks.yaml"
    config_path.write_text('value: !!int ""')

    result = CliRunner().invoke(cli, ["print", "--config_path", str(config_path)])

    assert result.exit_code == EXIT_ERROR
    assert "is invalid" in result.output
    assert "expected an integer" in result.output


def test_print_quotes_text_that_would_be_read_back_as_another_type(tmp_path: Path) -> None:
    """`koality print` output reads back as the same config, e.g. a filter value '1E5' stays text."""
    config_path = tmp_path / "checks.yaml"
    # PyYAML's YAML 1.1 dumper doesn't quote 1E5
    text = yaml.safe_dump(_config(defaults={"filters": {"code": {"column": "code", "value": "1E5"}}}))
    config_path.write_text(text.replace("value: 1E5", "value: '1E5'"))

    result = CliRunner().invoke(cli, ["print", "--config_path", str(config_path), "--format", "yaml"])

    assert result.exit_code == 0, result.output
    assert load_yaml(result.output)["defaults"]["filters"]["code"]["value"] == "1E5"


@pytest.mark.parametrize(("text", "literal"), [("true", "TRUE"), ("false", "FALSE")])
def test_a_boolean_filter_value_stays_a_boolean(text: str, literal: str) -> None:
    """A filter value true/false stays a boolean (not 1/0) and is written TRUE/FALSE, which BigQuery compares too."""
    config = Config.from_yaml(
        f"""
name: x
database_setup: ""
database_accessor: ""
defaults:
  filters:
    active: {{column: active, value: {text}}}
check_bundles:
  - name: b
    checks:
      - {{check_type: CountCheck, table: t, check_column: "*", lower_threshold: 1}}
""",
    )
    value = config.check_bundles[0].checks[0].filters["active"].value
    [check] = create_checks(config)

    assert value is (text == "true")
    assert f"active = {literal}" in check.query


def _diagnostics_config(**levels: object) -> dict:
    """Return a config with one NullRatioCheck, with `diagnostics` set at the given levels (global, bundle, check)."""
    check = {"check_type": "NullRatioCheck", "check_column": "c", "upper_threshold": 0.1}
    bundle_defaults: dict = {"table": "t"}
    defaults: dict = {}
    if "global_" in levels:
        defaults["diagnostics"] = levels["global_"]
    if "bundle" in levels:
        bundle_defaults["diagnostics"] = levels["bundle"]
    if "check" in levels:
        check["diagnostics"] = levels["check"]
    return {
        "name": "x",
        "database_setup": "",
        "database_accessor": "",
        "defaults": defaults,
        "check_bundles": [{"name": "b", "defaults": bundle_defaults, "checks": [check]}],
    }


@pytest.mark.parametrize(
    ("levels", "sample_size"),
    [
        ({}, 10),
        ({"global_": False}, None),
        ({"global_": {"sample_size": 3}}, 3),
        ({"global_": {"sample_size": 3}, "bundle": {"enabled": False}}, None),
        ({"global_": False, "check": True}, 10),
        ({"check": {"enabled": False, "sample_size": 5}}, None),
    ],
    ids=["default", "global-off", "global-size", "bundle-overrides", "check-shorthand", "check-off"],
)
def test_diagnostics_are_configured_like_other_check_options(levels: dict, sample_size: int | None) -> None:
    """`diagnostics` propagates from the global and bundle defaults; a bool is the short form of `enabled`."""
    check = create_checks(Config.model_validate(_diagnostics_config(**levels)))[0]

    assert check.diagnostics_sample_size == sample_size


def test_diagnostics_key_columns_propagate() -> None:
    """`key_columns` from the defaults; a check's `diagnostics` replaces the defaults' as a whole."""
    check = create_checks(Config.model_validate(_diagnostics_config(global_={"key_columns": ["order_id"]})))[0]
    assert check.diagnostics_key_columns == ["order_id"]

    config = _diagnostics_config(global_={"key_columns": ["order_id"]}, check={"sample_size": 3})
    assert create_checks(Config.model_validate(config))[0].diagnostics_key_columns == []


@pytest.mark.parametrize(
    "diagnostics",
    [
        {"sample_sise": 3},
        {"sample_size": 0},
        "yes please",
        {"key_columns": []},
        {"key_columns": [" "]},
        {"key_columns": ["*"]},
    ],
)
def test_invalid_diagnostics_are_rejected(diagnostics: object) -> None:
    """A typo, a sample size below 1 or a value of the wrong type is a config error."""
    with pytest.raises(ValidationError):
        Config.model_validate(_diagnostics_config(check=diagnostics))


def test_bundles_need_their_own_names() -> None:
    """Two bundles of one name merged in reports (one JUnit test suite), so a name is used once.

    https://github.com/ottogroup/koality/issues/213
    """
    check = {"check_type": "CountCheck", "table": "orders", "check_column": "*", "lower_threshold": 1}
    bundle = {"name": "orders", "checks": [check]}
    config = {
        "name": "bundles",
        "database_setup": "",
        "database_accessor": "",
        "defaults": {},
        "check_bundles": [bundle, {**bundle, "name": "returns"}, bundle],
    }

    with pytest.raises(ValidationError, match="check_bundles 0 and 2 are both named 'orders'"):
        Config.model_validate(config)
    config["check_bundles"] = config["check_bundles"][:2]
    assert [bundle.name for bundle in Config.model_validate(config).check_bundles] == ["orders", "returns"]


@pytest.mark.parametrize(
    ("defaults", "error"),
    [
        ({"keys_table": "dqm.results", "result_table": "DQM.RESULTS"}, "keys_table can't be result_table"),
        ({"keys_table": "dqm.keys", "keys_limit": 0}, "keys_limit"),
        ({"keys_table": "dqm.keys", "keys_limit": True}, "keys_limit"),
    ],
)
def test_invalid_keys_table_settings_are_rejected(defaults: dict, error: str) -> None:
    """keys_table has its own columns, and keys_limit is a count (https://github.com/ottogroup/koality/issues/368)."""
    with pytest.raises(ValidationError, match=error):
        Config.model_validate(_config(defaults=defaults))


@pytest.mark.parametrize(
    ("defaults", "error"),
    [
        ({"result_accessor": "", "result_table": "dqm_results"}, "result_accessor can't be empty"),
        ({"result_accessor": " ", "result_table": "dqm_results"}, "result_accessor can't be empty"),
        ({"result_accessor": "results"}, "set one of them"),
    ],
)
def test_invalid_result_accessor_is_rejected(defaults: dict, error: str) -> None:
    """Empty, or without a table to put there (https://github.com/ottogroup/koality/issues/561)."""
    with pytest.raises(ValidationError, match=error):
        Config.model_validate(_config(defaults=defaults))
    assert Config.model_validate(_config(defaults={"result_accessor": "results", "keys_table": "k"}))


def test_validate_rejects_a_malformed_keys_table(tmp_path: Path) -> None:
    """As `koality run` does, before connecting (https://github.com/ottogroup/koality/issues/368)."""
    config_path = tmp_path / "config.yaml"
    config_path.write_text(yaml.safe_dump(_config(defaults={"keys_table": "a..b"})))

    result = CliRunner().invoke(cli, ["validate", "--config_path", str(config_path)])

    assert result.exit_code != 0
    assert "keys_table" in result.output


@pytest.mark.parametrize(
    "text",
    [
        pytest.param("", id="left out"),
        pytest.param("database_setup:\ndatabase_accessor:\ndefaults:\n", id="empty"),
    ],
)
def test_database_setup_accessor_and_defaults_are_optional(text: str, tmp_path: Path) -> None:
    """Each has an empty default, also for an empty YAML key (https://github.com/ottogroup/koality/issues/550)."""
    check = "{check_type: CountCheck, table: t, check_column: '*', lower_threshold: 1}"
    checks = f"check_bundles:\n  - {{name: b, checks: [{check}]}}\n"
    config = Config.from_yaml(f"name: minimal\n{text}{checks}")
    assert (config.database_setup, config.database_accessor) == ("", "")
    assert config.defaults.filters == {}
    assert config.defaults.result_table is None
    config_path = tmp_path / "checks.yaml"
    config_path.write_text(f"name: minimal\n{text}{checks}")
    # The overwrites of the defaults apply, also to an empty `defaults:`
    overwrites = [
        "-o",
        "monitor_only=true",
        "-o",
        "defaults.result_table=res",
        "-o",
        "filters.day=2024-01-10",
        "-o",
        "filters.day.column=d",
    ]
    result = CliRunner().invoke(cli, ["print", "--config_path", str(config_path), *overwrites])
    assert result.exit_code == 0, result.output
    defaults = load_yaml(result.output)["defaults"]
    day = defaults["filters"]["day"]
    assert (defaults["monitor_only"], defaults["result_table"], str(day["value"]), day["column"]) == (
        True,
        "res",
        "2024-01-10",
        "d",
    )


@pytest.mark.parametrize("command", ["run", "validate", "print", "explain", "setup"])
def test_a_yaml_syntax_error_names_the_file(tmp_path: Path, command: str) -> None:
    """Not "<unicode string>", and `run` too says which file (https://github.com/ottogroup/koality/issues/661)."""
    config_path = tmp_path / "checks.yaml"
    config_path.write_text("name: t\ncheck_bundles:\n  - name: b\n    checks: [\n", encoding="utf-8")

    result = CliRunner().invoke(cli, [command, "--config_path", str(config_path)])

    assert result.exit_code == EXIT_ERROR, result.output
    assert f"Configuration '{config_path}' is invalid:\n" in result.output
    assert f'in "{config_path}", line ' in result.output
    assert "<unicode string>" not in result.output
    assert "Hint" not in result.output


@pytest.mark.parametrize("included", [False, True], ids=["own file", "included file"])
def test_an_unquoted_star_explains_yaml_s_alias(tmp_path: Path, included: bool) -> None:  # noqa: FBT001
    """A CountCheck's check_column: * without its quotes (https://github.com/ottogroup/koality/issues/661)."""
    bundle = "  - name: b\n    checks:\n      - check_type: CountCheck\n        check_column: *\n"
    if included:
        (tmp_path / "bundle.yaml").write_text(bundle.replace("\n    ", "\n  ").replace("  - name", "- name"))
        text = "name: t\ninclude: bundle.yaml\n"
    else:
        text = f"name: t\ncheck_bundles:\n{bundle}"
    config_path = tmp_path / "checks.yaml"
    config_path.write_text(text, encoding="utf-8")

    result = CliRunner().invoke(cli, ["run", "--config_path", str(config_path)])

    assert result.exit_code == EXIT_ERROR, result.output
    assert "while scanning an alias" in result.output
    if included:
        # Without the quote of its line (https://github.com/ottogroup/koality/issues/777)
        assert f"Included file '{tmp_path / 'bundle.yaml'}' is invalid: " in result.output
        assert "(line 4, column " in result.output
    else:
        assert f'in "{config_path}", line ' in result.output
    assert 'Hint: YAML reads an unquoted * as an alias (*name); quote it, e.g. check_column: "*"' in result.output


def test_load_yaml_names_the_path() -> None:
    """In the error's location (https://github.com/ottogroup/koality/issues/661), also of a control character."""
    with pytest.raises(yaml.YAMLError, match=r'in "checks\.yaml", line 1, column 7'):
        load_yaml("name: [a", "checks.yaml")
    with pytest.raises(yaml.YAMLError, match=r'(?s)unacceptable character #x0007.*in "checks\.yaml", position 3'):
        load_yaml("a: \x07b\n", "checks.yaml")
    with pytest.raises(yaml.YAMLError, match=r'in "<unicode string>"'):
        load_yaml("name: [a")


def _nested_aliases(levels: int) -> str:
    """Return a list of aliases of aliases, whose last, `*l<levels - 1>`, is 4 ** (levels - 1) lists written out."""
    return "[&l0 [a], " + ", ".join(f"&l{i} [{', '.join([f'*l{i - 1}'] * 4)}]" for i in range(1, levels)) + "]"


@pytest.mark.parametrize("variables", ["{}", "{A: b}"], ids=["no variables", "variables"])
@pytest.mark.parametrize(
    ("defaults", "bundle"),
    [
        ("{}", "{name: b, checks: [{check_type: NEST}]}"),
        ("{}", "{name: b, checks: [{check_type: {a: NEST}}]}"),
        ("{check_type: NEST}", "{name: b, checks: [{table: t}]}"),
        ("{}", "{name: NEST, checks: [CHECK]}"),
        ("{}", "{name: NEST, defaults: {drop_filters: [x]}, checks: [CHECK]}"),
        ("{filters: {s: NEST}}", "{name: b, checks: [CHECK]}"),
        ("{filters: {s: {column: s, operator: IN, value: NEST}}}", "{name: b, checks: [CHECK]}"),
        ("{filters: {d: {column: d, type: date, value: NEST}}}", "{name: b, checks: [CHECK]}"),
    ],
)
def test_nested_aliases_arent_written_out(defaults: str, bundle: str, variables: str) -> None:
    """Which takes four times as long with each level, here forever (https://github.com/ottogroup/koality/issues/814)."""
    levels = 40
    check = "{check_type: CountCheck, table: t, check_column: '*', lower_threshold: 1}"
    text = (
        f"name: x\nextensions: {_nested_aliases(levels)}\nvariables: {variables}\ndefaults: {defaults}\n"
        f"check_bundles: [{bundle.replace('CHECK', check)}]\n"
    ).replace("NEST", f"*l{levels - 1}")
    data = load_yaml(text)
    # Only there to define the aliases
    del data["extensions"]

    with pytest.raises(ValidationError) as raised:
        Config.model_validate(data)

    assert len(str(raised.value)) < 20_000


def test_a_check_type_that_isnt_text_is_named() -> None:
    """With its check and bundle, by its index if it has no name (https://github.com/ottogroup/koality/issues/814)."""
    for name, label in (("orders", "bundle 'orders'"), ([], "bundle 0")):
        bundle = {"name": name, "checks": [{"check_type": "CountCheck"}, {"check_type": ["CountCheck"]}]}
        with pytest.raises(
            ValidationError,
            match=f"The check_type of check 1 of {label} is a list, not a check type's",
        ):
            Config.model_validate({"name": "x", "check_bundles": [bundle]})


def test_merges_of_merges_dont_double_their_keys() -> None:
    """Each level did, here forever (https://github.com/ottogroup/koality/issues/814)."""
    levels = 60
    merges = "".join(f"l{i}: &l{i} {{<<: [*l{i - 1}, *l{i - 1}], k{i}: {i}}}\n" for i in range(1, levels))

    data = load_yaml(f"l0: &l0 {{k0: 0}}\n{merges}")

    assert data[f"l{levels - 1}"] == {f"k{i}": i for i in range(levels)}


@pytest.mark.parametrize(
    ("text", "last"),
    [
        ("a: &a {x: 1, y: 2}\nb: {<<: *a, y: 3, z: 4}", {"x": 1, "y": 3, "z": 4}),
        (
            "a: &a {x: 1, y: 2}\nb: &b {y: 5, w: 6}\nc: {z: 0, <<: [*a, *b], w: 7}",
            {"y": 2, "w": 7, "x": 1, "z": 0},
        ),
        ("a: &a {x: 1, y: 2}\nb: &b {<<: *a, y: 5}\nc: {<<: [*a, *b, *a]}", {"x": 1, "y": 2}),
        # A mapping merged directly and by way of another one
        ("a: &a {x: 1, y: 2}\nb: &b {<<: *a, y: 5}\nc: {<<: [*b, *a]}", {"x": 1, "y": 5}),
        ("a: &a {x: 1, y: 2}\nb: &b {<<: *a, y: 5}\nc: {<<: [*b, *a], x: 9}", {"x": 9, "y": 5}),
        ("a: &a {1: x, two: y}\nb: {true: z, <<: *a}", {1: "z", "two": "y"}),
        ("a: &a [1, 2]\nb: {c: *a, d: [*a, *a]}", {"c": [1, 2], "d": [[1, 2], [1, 2]]}),
    ],
)
def test_aliases_and_merges(text: str, last: dict) -> None:
    """Its own keys win, then the first merged mapping that has one; not as PyYAML, whose versions differ.

    https://github.com/ottogroup/koality/issues/814 and https://github.com/ottogroup/koality/issues/880.
    """
    # Their order too
    assert str(list(load_yaml(text).values())[-1]) == str(last)


def test_merges_follow_yamls_rule_whatever_pyyaml_does(monkeypatch: pytest.MonkeyPatch) -> None:
    """Random mappings that merge each other, some by several routes (https://github.com/ottogroup/koality/issues/880)."""

    def fail(*_: object) -> None:
        pytest.fail("PyYAML's flatten_mapping changes with its versions")

    monkeypatch.setattr(yaml.SafeLoader, "flatten_mapping", fail)
    random = Random(880)  # noqa: S311
    for _ in range(300):
        expected: dict[str, dict[str, int]] = {}
        lines = []
        for i in range(5):
            own = {key: random.randint(0, 99) for key in random.sample("vwxyz", random.randint(0, 3))}
            merged = random.choices(list(expected), k=random.randint(1, 3)) if expected else []
            items = [f"{key}: {value}" for key, value in own.items()]
            if merged:
                items.insert(random.randint(0, len(items)), f"<<: [{', '.join(f'*{name}' for name in merged)}]")
            lines.append(f"m{i}: &m{i} {{{', '.join(items)}}}")
            values = dict(own)
            for name in merged:
                values = {**expected[name], **values}
            expected[f"m{i}"] = values
        text = "\n".join(lines)
        assert load_yaml(text) == expected, text


@pytest.mark.parametrize("merge", ["1", "[*a, 1]"])
def test_a_merge_of_something_else_is_an_error(merge: str) -> None:
    """As PyYAML's."""
    with pytest.raises(ConfigSyntaxError, match="expected a mapping for merging, but found scalar"):
        Config.from_yaml(f"a: &a {{x: 1}}\nb: {{<<: {merge}}}", path="checks.yaml")


@pytest.mark.parametrize(
    ("text", "position"),
    [("value: &a [1, *a]", "line 1, column 15"), ("a: &a\n  <<: *a", "line 2, column 7"), ("&a {x: [*a]}", "column 9")],
)
def test_an_alias_inside_what_it_names_is_an_error(text: str, position: str) -> None:
    """Such a value has no end (https://github.com/ottogroup/koality/issues/814)."""
    with pytest.raises(ConfigSyntaxError, match="found the alias 'a' inside what it names") as raised:
        Config.from_yaml(text, path="checks.yaml")
    assert position in str(raised.value)
