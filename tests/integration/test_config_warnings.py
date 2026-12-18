# Copyright (c) 2026 koality maintainers
"""What a configuration likely doesn't mean, which koality warns of.

Thresholds that can't fail (https://github.com/ottogroup/koality/issues/866), and a variable's placeholder where none is
substituted (https://github.com/ottogroup/koality/issues/870).
"""

import logging
import math
from pathlib import Path
from typing import Any

import duckdb
import pytest
import yaml
from click.testing import CliRunner

from koality.cli import EXIT_OK, cli
from koality.executor import CheckExecutor
from koality.models import Config

pytestmark = pytest.mark.integration

ORDERS = """
CREATE TABLE orders AS SELECT DATE '2024-01-10' AS d, i AS id, NULL::VARCHAR AS code, 'x' AS status, 'A' AS good
FROM range(3) t(i);
CREATE TABLE customers AS SELECT DATE '2024-01-10' AS d, i AS id, 'y' AS status FROM range(3) t(i);
"""
DAY = {"day": {"column": "d", "value": "2024-01-10", "type": "date"}}
_JOIN = {"left_table": "orders", "right_table": "customers"}
NULLS = {"check_type": "NullRatioCheck", "check_column": "code"}

# Each check with the least and the greatest value it can have, and whether the data gives it the greatest
CHECKS: list[tuple[dict[str, Any], float, float, bool]] = [
    (NULLS, 0, 1, True),
    ({**NULLS, "check_column": "id"}, 0, 1, False),
    ({"check_type": "RegexMatchCheck", "check_column": "good", "regex_to_match": "A"}, 0, 1, True),
    ({"check_type": "RegexMatchCheck", "check_column": "code", "regex_to_match": "A"}, 0, 1, False),
    (
        {"check_type": "ValueSetCheck", "check_column": "good", "direction": "values_in_set", "value_set": ["A"]},
        0,
        1,
        True,
    ),
    (
        {"check_type": "ValueSetCheck", "check_column": "code", "direction": "set_in_values", "value_set": ["A", "B"]},
        0,
        1,
        False,
    ),
    (
        {"check_type": "ValueSetCheck", "check_column": "good", "direction": "values_in_set", "reference_days": 2},
        0,
        1,
        False,
    ),
    (
        {"check_type": "ValueSetCheck", "check_column": "good", "direction": "set_in_values", "reference_days": 2},
        0,
        1,
        True,
    ),
    (
        {"check_type": "ValueSetCheck", "direction": "values_in_set", "check_column": "code", "value_set": ["A"]},
        0,
        1,
        False,
    ),
    ({"check_type": "RollingValuesInSetCheck", "check_column": "good", "value_set": ["A"]}, 0, 1, True),
    ({"check_type": "RangeRatioCheck", "check_column": "id", "min_value": 0}, 0, 1, True),
    ({"check_type": "RangeRatioCheck", "check_column": "id", "min_value": 5}, 0, 1, False),
    ({"check_type": "ConditionCheck", "name": "c", "condition": "code > 'A'"}, 0, 1, False),
    ({"check_type": "MatchRateCheck", "check_column": "id", "join_columns": ["id"], **_JOIN}, 0, 1, True),
    (
        {
            "check_type": "RowDiffCheck",
            "check_column": "id",
            "join_columns": ["id"],
            "compare_columns": ["status"],
            "count_missing": True,
            **_JOIN,
        },
        0,
        1,
        True,
    ),
    ({"check_type": "CountCheck", "check_column": "code"}, 0, math.inf, False),
    ({"check_type": "DuplicateCheck", "check_column": "id"}, 0, math.inf, False),
    ({"check_type": "SchemaCheck", "expected": {"id": "BIGINT"}}, 0, math.inf, False),
    ({"check_type": "OccurrenceCheck", "check_column": "id", "max_or_min": "max"}, 1, math.inf, False),
    ({"check_type": "DateGapCheck", "window_days": 1}, 0, 1, False),
    ({"check_type": "DateGapCheck", "window_days": 4, "min_rows": 100}, 0, 4, True),
]


def _config(check: dict[str, Any], *, defaults: dict[str, Any] | None = None, **thresholds: Any) -> Config:  # noqa: ANN401
    thresholds = {
        key: value for key, value in thresholds.items() if not isinstance(value, float) or math.isfinite(value)
    }
    table = {} if "left_table" in check else {"table": "orders"}
    return Config.model_validate(
        {
            "name": "thresholds",
            "database_setup": "",
            "defaults": {"filters": DAY, **(defaults or {})},
            "check_bundles": [{"name": "b", "checks": [{**table, **check, **thresholds}]}],
        },
    )


def _result(config: Config) -> dict[str, Any]:
    conn = duckdb.connect()
    conn.execute(ORDERS)
    (result,) = CheckExecutor(config, duckdb_client=conn, send_alerts=False).run()
    return result


@pytest.mark.parametrize(("check", "least", "greatest", "has_greatest"), CHECKS)
def test_thresholds_that_include_every_value_are_warned_of(
    check: dict[str, Any],
    least: float,
    greatest: float,
    has_greatest: bool,  # noqa: FBT001
) -> None:
    """At the end of the check's range, which the data gives it, it passes; within it, it fails without a warning."""
    vacuous = _config(check, lower_threshold=float(least), upper_threshold=float(greatest))
    (warning,) = vacuous.warnings()
    assert f"bundle 'b', check 0 ({check['check_type']}) can't fail, whatever the data's values" in warning
    result = _result(vacuous)
    assert (result["RESULT"], result["VALUE"]) == ("SUCCESS", greatest if has_greatest else least)

    inside = {"upper_threshold": greatest - 0.001} if has_greatest else {"lower_threshold": least + 0.001}
    assert _config(check, **inside).warnings() == []
    assert _result(_config(check, **inside))["RESULT"] == "FAIL"


@pytest.mark.parametrize(
    ("check", "thresholds"),
    [
        # One side of the range is open
        (NULLS, {"upper_threshold": 0}),
        (NULLS, {"lower_threshold": 1}),
        (NULLS, {"lower_threshold": 0, "upper_threshold": 0.99}),
        ({"check_type": "CountCheck", "check_column": "*"}, {"lower_threshold": 1}),
        ({"check_type": "CountCheck", "check_column": "*"}, {"lower_threshold": 0, "upper_threshold": 10}),
        # Recorded on purpose, or set from the history
        (NULLS, {"upper_threshold": 1, "monitor_only": True}),
        # May be NULL, which fails: a column of NULLs, a single row, no key in both tables
        ({"check_type": "DistinctRatioCheck", "check_column": "code"}, {"upper_threshold": 1}),
        ({"check_type": "StringLengthCheck", "check_column": "code", "aggregate": "min"}, {"lower_threshold": 0}),
        ({"check_type": "StddevCheck", "check_column": "id"}, {"lower_threshold": 0}),
        (
            {"check_type": "RowDiffCheck", "join_columns": ["id"], "compare_columns": ["status"], **_JOIN},
            {"upper_threshold": 1},
        ),
        # A change can be above 1 and below 0
        ({"check_type": "RelCountChangeCheck", "check_column": "*", "rolling_days": 7}, {"upper_threshold": 1}),
        ({"check_type": "RelCountChangeCheck", "check_column": "*", "rolling_days": 7}, {"lower_threshold": 0}),
        ({"check_type": "SumCheck", "check_column": "id"}, {"lower_threshold": 0}),
        # Negative for a value in the future, which is an error by another threshold
        ({"check_type": "FreshnessCheck", "check_column": "d", "unit": "days"}, {"lower_threshold": 0}),
        ({"check_type": "FreshnessCheck", "check_column": "d", "unit": "days"}, {"upper_threshold": 1}),
        # NULL without the reference days' values
        (
            {"check_type": "DriftCheck", "check_column": "id", "reference_days": 3, "method": "ks"},
            {"upper_threshold": 1},
        ),
        (
            {"check_type": "DriftCheck", "check_column": "id", "reference_days": 3, "method": "psi"},
            {"lower_threshold": 0, "upper_threshold": 100},
        ),
    ],
)
def test_thresholds_that_can_fail_are_not(check: dict[str, Any], thresholds: dict[str, Any]) -> None:
    """Nor those of a check whose range koality doesn't know."""
    assert _config(check, **thresholds).warnings() == []


def test_adaptive_thresholds_are_not_warned_of() -> None:
    """They replace the configured ones once there's a history."""
    check = {**NULLS, "adaptive_thresholds": {"method": "iqr"}, "upper_threshold": 1}

    assert _config(check, defaults={"result_table": "results"}).warnings() == []


CONFIG: dict[str, Any] = {
    "name": "checks",
    "variables": {"ENV": "dev", "OTHER": "x"},
    "database_setup": ORDERS,
    "defaults": {
        "filters": {"day": {"column": "d", "value": "2024-01-10", "type": "date"}},
        "extra_info": "${ENV}",
    },
    "check_bundles": [
        {
            "name": "b",
            "defaults": {"table": "orders"},
            "checks": [
                {**NULLS, "upper_threshold": 1},
                {
                    "check_type": "ValueSetCheck",
                    "check_column": "good",
                    "direction": "values_in_set",
                    "value_set": ["A", "${ENV}"],
                    "lower_threshold": 1,
                    "filters": {"f": {"column": "replace('${OTHER}', '${OTHER}', 'x')", "value": "${OTHER}"}},
                },
                {
                    "check_type": "ConditionCheck",
                    "name": "c",
                    "condition": "good <> '${ENV}' AND '${NOT_DECLARED' <> ''",
                    "lower_threshold": 1,
                },
            ],
        },
    ],
}


def test_a_variable_where_none_is_substituted_is_warned_of() -> None:
    """Once per key, where it's written; not in an alert's url, which takes environment variables."""
    data = {**CONFIG, "name": "checks-${ENV}"}
    data["defaults"] = {**CONFIG["defaults"], "alerts": [{"type": "webhook", "url": "https://x.example/${ENV}"}]}

    # Another check's and a bundle's own
    bundle = CONFIG["check_bundles"][0]
    code = {**bundle["checks"][1], "check_column": "status"}
    data["check_bundles"] = [bundle, {**bundle, "name": "b-${ENV}", "checks": [code]}]

    warnings = [warning for warning in Config.model_validate(data).warnings() if "can't fail" not in warning]

    assert [warning.split(" stays as it is")[0] for warning in warnings] == [
        "the configuration: ${ENV} in name",
        "defaults: ${ENV} in extra_info",
        "bundle 'b', check 1 (ValueSetCheck): ${OTHER} in filters.f.column",
        "bundle 'b', check 1 (ValueSetCheck): ${ENV} in value_set",
        "bundle 'b-${ENV}': ${ENV} in name",
        "bundle 'b-${ENV}', check 0 (ValueSetCheck): ${OTHER} in filters.f.column",
        "bundle 'b-${ENV}', check 0 (ValueSetCheck): ${ENV} in value_set",
    ]
    assert not any("${" in warning for warning in Config.model_validate({**data, "variables": {}}).warnings())


def test_nested_aliases_in_the_defaults_are_read_once() -> None:
    """As few lines may be endless to read otherwise (https://github.com/ottogroup/koality/issues/814)."""
    nested: list[Any] = ["${ENV}"]
    for _ in range(2000):
        nested = [nested, nested]
    data = {**CONFIG, "defaults": {**CONFIG["defaults"], "value_set": nested}}
    data["check_bundles"] = [{**CONFIG["check_bundles"][0], "checks": CONFIG["check_bundles"][0]["checks"][1:2]}]

    warnings = Config.model_validate(data).warnings()

    assert [warning.split(" stays as it is")[0] for warning in warnings] == [
        "defaults: ${ENV} in extra_info",
        "defaults: ${ENV} in value_set",
        "bundle 'b', check 0 (ValueSetCheck): ${OTHER} in filters.f.column",
    ]


@pytest.mark.parametrize("command", ["run", "validate", "explain"])
def test_the_commands_show_the_warnings(tmp_path: Path, caplog: pytest.LogCaptureFixture, command: str) -> None:
    """On standard error, or in the run's log; the exit code stays."""
    path = tmp_path / "checks.yaml"
    # A configuration of others can't write a line of its own
    bundles = [{**CONFIG["check_bundles"][0], "name": "b\n::error::x\x1b[2J"}]
    path.write_text(yaml.safe_dump({**CONFIG, "check_bundles": bundles}), encoding="utf-8")

    with caplog.at_level(logging.WARNING):
        result = CliRunner().invoke(cli, [command, "--config_path", str(path)])

    assert result.exit_code == EXIT_OK, result.output
    shown = caplog.text if command == "run" else result.stderr
    assert shown.count(r"bundle 'b\n::error::x\x1b[2J', check 0 (NullRatioCheck) can't fail, whatever the data's") == 1
    assert "value is 0 to 1, all within its thresholds (-inf to 1)" in shown
    assert shown.count("${ENV} in value_set stays as it is") == 1
