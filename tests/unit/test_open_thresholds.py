# Copyright (c) 2026 koality maintainers
"""A check without thresholds would pass on every non-NULL value: the config is rejected.

https://github.com/ottogroup/koality/issues/409
"""

import math
from pathlib import Path
from typing import Any

import pytest
import yaml
from click.testing import CliRunner
from pydantic import ValidationError

from koality.cli import cli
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


def _validate(checks: list[dict[str, Any]], defaults: dict[str, Any] | None = None) -> Config:
    return Config.model_validate(_config_dict(checks, defaults))


def test_a_check_without_thresholds_is_rejected() -> None:
    """The error names each check without thresholds by its bundle and index."""
    with pytest.raises(ValidationError) as excinfo:
        _validate([{**COUNT, "lower_threshold": 1}, COUNT, COUNT])

    message = str(excinfo.value)
    assert "2 check(s) without thresholds would pass on every non-NULL value: " in message
    assert "bundle 'b', check 1 (CountCheck); bundle 'b', check 2 (CountCheck)." in message
    assert "check 0" not in message
    assert "monitor_only: true" in message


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
def test_accepted(checks: list[dict[str, Any]], defaults: dict[str, Any] | None) -> None:
    """A threshold, recording on purpose, adaptive thresholds or IqrOutlierCheck's own: the config is valid."""
    _validate(checks, defaults)


def test_validate_rejects_it(tmp_path: Path) -> None:
    """`koality validate` reports the config as invalid (exit code 2)."""
    config_path = tmp_path / "checks.yaml"
    config_path.write_text(yaml.safe_dump(_config_dict([COUNT])))

    result = CliRunner().invoke(cli, ["validate", "--config_path", str(config_path)])

    assert result.exit_code == 2, result.output
    assert "1 check(s) without thresholds would pass on every non-NULL value" in result.output


def test_init_isnt_rejected_for_its_candidates(tmp_path: Path) -> None:
    """`koality init --table` runs its candidate checks without thresholds to measure them, and proposes thresholds."""
    output = tmp_path / "checks.yaml"
    setup = "CREATE TABLE t AS SELECT range AS id FROM range(10)"

    result = CliRunner().invoke(cli, ["init", "--table", "t", "--database_setup", setup, "--output", str(output)])

    assert result.exit_code == 0, result.output
    _validate(yaml.safe_load(output.read_text())["check_bundles"][0]["checks"])


def test_open_thresholds_round_trip_through_json() -> None:
    """A config's JSON reads back as the config: its open thresholds aren't null, which a threshold isn't.

    In a check's and the bundle's defaults (https://github.com/ottogroup/koality/issues/690).
    """
    config = _validate([COUNT | {"lower_threshold": 1}, COUNT | {"monitor_only": True}])

    text = config.model_dump_json()

    assert '"upper_threshold":"Infinity"' in text
    assert '"lower_threshold":"-Infinity"' in text
    assert Config.model_validate_json(text) == config


@pytest.mark.parametrize(
    "fields",
    [
        pytest.param({"defaults": {"upper_threshold": math.inf, "lower_threshold": 1}}, id="global default"),
        pytest.param({"defaults": {"lower_threshold": -math.inf, "upper_threshold": 5}}, id="global default -inf"),
        pytest.param(
            {"checks": [COUNT | {"lower_threshold": 1, "filters": {"f": {"column": "x", "value": math.inf}}}]},
            id="filter value",
        ),
        pytest.param(
            {
                "checks": [
                    COUNT
                    | {
                        "lower_threshold": 1,
                        "filters": {"f": {"column": "x", "value": [-math.inf, "a"], "operator": "IN"}},
                    },
                ],
            },
            id="filter values",
        ),
        pytest.param(
            {
                "checks": [
                    {"check_type": "RangeRatioCheck", "check_column": "x", "lower_threshold": 1}
                    | {"min_value": -math.inf, "max_value": math.inf},
                ],
            },
            id="range bounds",
        ),
        pytest.param(
            {
                "checks": [
                    {"check_type": "ValueSetCheck", "direction": "values_in_set", "check_column": "x"}
                    | {"value_set": [math.inf, 1.5, "a"], "lower_threshold": 1},
                ],
            },
            id="value set",
        ),
        pytest.param(
            {"checks": [COUNT | {"lower_threshold": 1, "adaptive_thresholds": {"factor": math.inf}}]},
            id="adaptive factor",
        ),
    ],
)
def test_infinite_values_round_trip_through_json(fields: dict[str, Any]) -> None:
    """Not only thresholds: also the floats a value of text or a number can be (https://github.com/ottogroup/koality/issues/722)."""
    checks = fields.get("checks", [COUNT])
    config = Config.model_validate(
        {
            "name": "shop",
            "defaults": {"table": "orders", "result_table": "r", **fields.get("defaults", {})},
            "check_bundles": [{"name": "orders", "checks": checks}],
        },
    )

    assert Config.model_validate_json(config.model_dump_json()) == config


def test_text_like_infinity_and_nan_read_back_as_they_are() -> None:
    """Text that names them stays text, a NaN value a float: JSON's Infinity and NaN, not "Infinity" or null."""
    nan_filter = {"f": {"column": "x", "value": math.nan}, "g": {"column": "y", "value": "Infinity"}}
    config = Config.model_validate(
        {
            "name": "shop",
            "check_bundles": [
                {
                    "name": "orders",
                    "checks": [
                        COUNT | {"table": "orders", "lower_threshold": 1, "filters": nan_filter},
                        {"check_type": "ValueSetCheck", "direction": "values_in_set", "table": "orders"}
                        | {"check_column": "x", "value_set": ["Infinity", "-Infinity", math.inf], "lower_threshold": 1},
                    ],
                },
            ],
        },
    )

    again = Config.model_validate_json(config.model_dump_json())

    count, value_set = again.check_bundles[0].checks
    assert math.isnan(count.filters["f"].value)
    assert count.filters["g"].value == "Infinity"
    assert value_set.value_set == {"Infinity", "-Infinity", math.inf}
