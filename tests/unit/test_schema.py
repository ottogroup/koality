# Copyright (c) 2026 koality maintainers
"""Tests for the configuration's JSON Schema: it's current where the docs publish it, and accepts valid configs."""

import copy
import json
from pathlib import Path

import pytest
import yaml
from click.testing import CliRunner

from koality.cli import cli
from koality.init import TEMPLATE
from koality.models import BUNDLE_SCHEMA_URL, SCHEMA_URL, Config, bundle_json_schema, config_json_schema, load_yaml

pytestmark = pytest.mark.unit

# A dev dependency: the job testing the lowest runtime dependencies doesn't install it
jsonschema = pytest.importorskip("jsonschema")

PUBLISHED = Path(__file__).parents[2] / "docs" / "schema.json"
PUBLISHED_BUNDLE = Path(__file__).parents[2] / "docs" / "bundle-schema.json"
VALIDATOR = jsonschema.Draft202012Validator(config_json_schema())
BUNDLE_VALIDATOR = jsonschema.Draft202012Validator(bundle_json_schema())


def _config(**bundle: object) -> dict:
    return {
        "name": "x",
        "database_setup": "",
        "database_accessor": "",
        "defaults": {},
        "check_bundles": [{"name": "b", **bundle}],
    }


def test_the_published_schema_is_current() -> None:
    """docs/schema.json, which the docs publish, is the schema of this version; regenerate it after a model change."""
    assert json.loads(PUBLISHED.read_text()) == config_json_schema(), (
        "docs/schema.json is out of date: run `uv run koality schema > docs/schema.json`"
    )


def test_koality_schema_prints_the_schema() -> None:
    """`koality schema` prints the schema as JSON, with its published URL as `$id`."""
    result = CliRunner().invoke(cli, ["schema"])

    assert result.exit_code == 0, result.output
    assert json.loads(result.output) == config_json_schema()
    assert json.loads(result.output)["$id"] == SCHEMA_URL


def test_the_schema_is_a_valid_json_schema() -> None:
    """The schema itself is valid JSON Schema (draft 2020-12) in strict JSON (no Infinity), as editors expect."""
    jsonschema.Draft202012Validator.check_schema(config_json_schema())
    json.dumps(config_json_schema(), allow_nan=False)


@pytest.mark.parametrize(
    "config",
    [
        yaml.safe_load(TEMPLATE),
        # A check's table and other fields may come from the bundle's defaults, as koality merges them in
        _config(
            defaults={"table": "orders", "check_column": "amount", "upper_threshold": 0.1},
            checks=[{"check_type": "NullRatioCheck"}, {"check_type": "RelCountChangeCheck", "rolling_days": 7}],
        ),
        _config(
            defaults={"left_table": "a", "right_table": "b", "check_column": "id", "lower_threshold": 0.9},
            checks=[{"check_type": "MatchRateCheck", "join_columns": ["id"]}],
        ),
        {**_config(defaults={"table": "t"}, checks=[]), "extensions": ["httpfs", {"name": "bigquery"}]},
        {**_config(defaults={"table": "t"}, checks=[]), "extensions": None},
        # The defaults' window_days is a DateGapCheck's (from 1 day), not a column check's own
        # (https://github.com/ottogroup/koality/issues/479)
        _config(
            defaults={
                "table": "t",
                "window_days": 1,
                "filters": {"day": {"column": "d", "value": "today", "type": "date"}},
            },
            checks=[{"check_type": "DateGapCheck", "upper_threshold": 0}],
        ),
        # A check's filter may be just its value
        _config(
            defaults={"table": "t", "filters": {"day": {"column": "d", "value": "today", "type": "date"}}},
            checks=[
                {
                    "check_type": "CountCheck",
                    "check_column": "*",
                    "filters": {"day": "yesterday"},
                    "lower_threshold": 1,
                },
            ],
        ),
        # An empty `filters:`
        _config(
            defaults={"table": "t"},
            checks=[{"check_type": "CountCheck", "check_column": "*", "filters": None, "lower_threshold": 1}],
        ),
        _config(
            defaults={"table": "t"},
            checks=[
                {
                    "check_type": "ValueSetCheck",
                    "direction": "values_in_set",
                    "check_column": "s",
                    "value_set": ["a", "a"],
                    "lower_threshold": 1,
                },
            ],
        ),
    ],
    ids=[
        "template",
        "fields-from-defaults",
        "match-rate-from-defaults",
        "extension-names",
        "no-extensions",
        "date-gap-window-from-defaults",
        "filter-shorthand",
        "no-filters",
        "repeated-set-value",
    ],
)
def test_valid_configurations_pass_the_schema(config: dict) -> None:
    """Configurations koality accepts pass the schema too, so editors don't flag them."""
    # A copy, as validation merges the defaults into the checks of the dict it's given
    Config.model_validate(copy.deepcopy(config))  # koality accepts it

    assert not list(VALIDATOR.iter_errors(config))


@pytest.mark.parametrize(
    "check",
    [
        {"check_type": "CountCheck", "check_column": "*", "lower_treshold": 1},  # a typo
        {"check_type": "CountChek", "check_column": "*"},  # an unknown check type
        {"check_column": "*"},  # no check type
        {"check_type": "CountCheck", "check_column": "*", "lower_threshold": "one"},  # a wrong type
    ],
    ids=["typo", "unknown-type", "no-type", "wrong-type"],
)
def test_invalid_checks_fail_the_schema(check: dict) -> None:
    """The mistakes an editor should point out fail the schema."""
    assert list(VALIDATOR.iter_errors(_config(defaults={"table": "t"}, checks=[check])))


@pytest.mark.parametrize("defaults", [{"uper_threshold": 1}, {"table": 1}], ids=["typo", "wrong-type"])
def test_invalid_defaults_fail_the_schema(defaults: dict) -> None:
    """Global and bundle defaults with an unknown key or a wrong type fail the schema, as koality rejects them."""
    config = _config(checks=[{"check_type": "CountCheck", "check_column": "*", "table": "t"}])

    assert list(VALIDATOR.iter_errors({**config, "defaults": defaults}))
    assert list(
        VALIDATOR.iter_errors({**config, "check_bundles": [{**config["check_bundles"][0], "defaults": defaults}]}),
    )


def test_an_unknown_check_type_in_bundle_defaults_fails_the_schema() -> None:
    """A bundle's defaults accept only known check types, as koality does."""
    config = _config(defaults={"check_type": "CountChek"}, checks=[{"check_type": "CountCheck", "check_column": "*"}])

    with pytest.raises(ValueError, match="Unknown check_type"):
        Config.model_validate(copy.deepcopy(config))
    assert list(VALIDATOR.iter_errors(config))


def test_the_published_bundle_schema_is_current() -> None:
    """docs/bundle-schema.json, the schema of an included file (https://github.com/ottogroup/koality/issues/641)."""
    assert json.loads(PUBLISHED_BUNDLE.read_text()) == bundle_json_schema(), (
        "docs/bundle-schema.json is out of date: run `uv run koality schema --included > docs/bundle-schema.json`"
    )


def test_koality_schema_bundle_prints_the_bundle_schema() -> None:
    """`koality schema --included` prints it, with its published URL as `$id`, a valid JSON Schema."""
    result = CliRunner().invoke(cli, ["schema", "--included"])

    assert result.exit_code == 0, result.output
    assert json.loads(result.output) == bundle_json_schema()
    assert json.loads(result.output)["$id"] == BUNDLE_SCHEMA_URL
    jsonschema.Draft202012Validator.check_schema(bundle_json_schema())


BUNDLE = """
name: orders
defaults:
  table: orders
checks:
  - {check_type: CountCheck, check_column: "*", lower_threshold: 100}
"""


@pytest.mark.parametrize(
    "content",
    [
        pytest.param(BUNDLE, id="a bundle"),
        pytest.param(
            f"- {BUNDLE.strip().replace(chr(10), chr(10) + '  ')}\n- {{name: other, checks: []}}",
            id="a list",
        ),
    ],
)
def test_an_included_file_passes_the_bundle_schema(tmp_path: Path, content: str) -> None:
    """A bundle or a list of bundles, as `include` reads them, and not the configuration's."""
    (tmp_path / "orders.yaml").write_text(content)
    config_path = tmp_path / "checks.yaml"
    config_path.write_text("name: x\ninclude: orders.yaml\n")
    Config.from_yaml(config_path.read_text(), path=config_path)  # koality accepts it

    assert not list(BUNDLE_VALIDATOR.iter_errors(load_yaml(content)))
    assert list(VALIDATOR.iter_errors(load_yaml(content)))


@pytest.mark.parametrize(
    "content",
    [
        pytest.param("[]", id="no bundle"),
        pytest.param("{name: orders}", id="no checks"),
        pytest.param("{name: orders, checks: [{check_type: CountChek}]}", id="unknown check type"),
        pytest.param("{name: orders, checks: [], include: x.yaml}", id="an include"),
        pytest.param("name: x\ncheck_bundles: [{name: b, checks: []}]", id="a configuration"),
    ],
)
def test_what_include_rejects_fails_the_bundle_schema(content: str) -> None:
    """https://github.com/ottogroup/koality/issues/641."""
    assert list(BUNDLE_VALIDATOR.iter_errors(load_yaml(content)))
