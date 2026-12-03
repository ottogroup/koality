# Copyright (c) 2026 koality maintainers
"""Unit tests for rejecting unknown configuration keys."""

import re
from pathlib import Path

import pytest
import yaml
from click.testing import CliRunner
from pydantic import ValidationError

from koality.cli import _apply_overwrites_to_dict, cli
from koality.models import Config, _LocalDefaults

pytestmark = pytest.mark.unit


def _config(
    *,
    check: dict | None = None,
    bundle: dict | None = None,
    defaults: dict | None = None,
    **root: object,
) -> dict:
    """Return a valid config dict with one CountCheck, patched at the check, bundle, defaults or root level."""
    check_dict = {"check_type": "CountCheck", "table": "orders", "check_column": "*"} | (check or {})
    bundle_dict = {"name": "orders", "checks": [check_dict]} | (bundle or {})
    return {
        "name": "strict",
        "database_setup": "",
        "database_accessor": "",
        "defaults": defaults or {},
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

    assert result.exit_code == 1
    assert "check_bundles.0.checks.0.CountCheck.uper_threshold" in result.output
    assert "Extra inputs are not permitted" in result.output


def test_shorthand_filter_values_stay_per_check() -> None:
    """Test that `filters: {shop_id: X}` on one check doesn't leak into sibling checks via shared defaults."""
    config = Config.model_validate(
        _config(
            bundle={
                "defaults": {"filters": {"shop_id": {"column": "shop_code", "type": "identifier"}}},
                "checks": [
                    {"check_type": "CountCheck", "table": "orders", "filters": {"shop_id": "SHOP001"}},
                    {"check_type": "CountCheck", "table": "orders", "filters": {"shop_id": "SHOP002"}},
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
def test_null_defaults_are_a_validation_error(level: str) -> None:
    """Test that an empty `defaults:` is reported as a validation error rather than crashing the merge."""
    config = _config()
    if level == "root":
        config["defaults"] = None
    else:
        config["check_bundles"][0]["defaults"] = None
    with pytest.raises(ValidationError):
        Config.model_validate(config)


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


def test_persist_results_overwrite_on_check_is_unknown_key() -> None:
    """Test that `-o check_bundles.<b>.0.persist_results=...` is set as a field, not treated as a filter."""
    config = _config()
    _apply_overwrites_to_dict(config, [("check_bundles.orders.0.persist_results", "true")])
    assert config["check_bundles"][0]["checks"][0]["persist_results"] == "true"


ROLLING = {"check_type": "RollingValuesInSetCheck", "value_set": ["a"], "check_column": "c"}
REL_COUNT = {"check_type": "RelCountChangeCheck", "rolling_days": 7}


def _first_check(check: dict) -> object:
    return Config.model_validate(_config(check=check)).check_bundles[0].checks[0]


def test_rolling_values_in_set_check_takes_rolling_days() -> None:
    """rolling_days defaults to 14 and can be set."""
    assert _first_check(ROLLING).rolling_days == 14
    assert _first_check(ROLLING | {"rolling_days": 7}).rolling_days == 7


def test_rolling_days_of_a_rolling_values_in_set_check_must_be_positive() -> None:
    """A zero window is refused."""
    with pytest.raises(ValidationError):
        _first_check(ROLLING | {"rolling_days": 0})


def test_rel_count_change_check_takes_distinct() -> None:
    """Distinct defaults to true and can be turned off."""
    assert _first_check(REL_COUNT).distinct is True
    assert _first_check(REL_COUNT | {"distinct": False}).distinct is False
