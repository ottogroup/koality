# Copyright (c) 2026 koality maintainers
"""`diagnostics.key_columns`: a failed check lists the keys of its failing rows (`keys`).

https://github.com/ottogroup/koality/issues/236
"""

import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any

import duckdb
import pytest
import yaml
from click.testing import CliRunner

from koality.cli import EXIT_CHECKS_FAILED, cli
from koality.executor import CheckExecutor
from koality.explain import explain
from koality.models import Config

pytestmark = pytest.mark.integration

ORDERS = """
CREATE TABLE {p}orders AS SELECT * FROM (VALUES
    (DATE '2024-01-10', 4, 1, 'open', 'a', {{'shop': 'S1'}}),
    (DATE '2024-01-10', 1, 1, NULL, 'a', {{'shop': 'S1'}}),
    (DATE '2024-01-10', 3, 2, 'lost', 'b', {{'shop': 'S2'}}),
    (DATE '2024-01-10', 2, 1, 'open', 'c', NULL),
    (DATE '2024-01-09', 9, 1, 'lost', 'a', {{'shop': 'S9'}})
) v(d, order_id, line, status, k, info);
"""


@pytest.fixture(params=["", "src"], ids=["direct", "fetched"])
def accessor(request: pytest.FixtureRequest) -> str:
    """Run without a database_accessor (the checks read DuckDB), and with one (koality fetches the rows)."""
    return request.param


def _config(accessor: str, *checks: dict[str, Any], key_columns: list[str] | None = None) -> Config:
    return Config.model_validate(
        {
            "name": "keys",
            "database_setup": "",
            "database_accessor": accessor,
            "defaults": {
                "table": "orders",
                "filters": {"day": {"column": "d", "value": "2024-01-10", "type": "date"}},
                "diagnostics": {"key_columns": key_columns or ["order_id"]},
            },
            "check_bundles": [{"name": "b", "checks": list(checks)}],
        },
    )


def _run(accessor: str, *checks: dict[str, Any], key_columns: list[str] | None = None) -> list[dict]:
    conn = duckdb.connect()
    if accessor:
        conn.execute(f"ATTACH ':memory:' AS {accessor}")
    conn.execute(ORDERS.format(p=f"{accessor}." if accessor else ""))
    return CheckExecutor(
        _config(accessor, *checks, key_columns=key_columns),
        duckdb_client=conn,
        send_alerts=False,
    ).run()


@pytest.mark.parametrize(
    ("check", "keys"),
    [
        ({"check_type": "NullRatioCheck", "check_column": "status", "upper_threshold": 0}, [1]),
        # Too few NULLs: the non-NULL rows
        ({"check_type": "NullRatioCheck", "check_column": "status", "lower_threshold": 0.5}, [2, 3, 4]),
        (
            {"check_type": "RegexMatchCheck", "check_column": "status", "regex_to_match": "^o", "lower_threshold": 1},
            [1, 3],
        ),
        (
            {
                "check_type": "ValueSetCheck",
                "direction": "values_in_set",
                "check_column": "status",
                "value_set": ["open"],
                "lower_threshold": 1,
            },
            [1, 3],
        ),
        # Too many in the set: those in it
        (
            {
                "check_type": "ValueSetCheck",
                "direction": "values_in_set",
                "check_column": "status",
                "value_set": ["open"],
                "upper_threshold": 0,
            },
            [2, 4],
        ),
        (
            {
                "check_type": "RangeRatioCheck",
                "check_column": "line",
                "min_value": 1,
                "max_value": 1,
                "lower_threshold": 1,
            },
            [3],
        ),
        # A repeated value; with a composite key, a repeated combination
        ({"check_type": "DuplicateCheck", "check_column": "k", "upper_threshold": 0}, [1, 4]),
        ({"check_type": "DuplicateCheck", "check_columns": ["k", "line"], "upper_threshold": 0}, [1, 4]),
        (
            {
                "check_type": "ConditionCheck",
                "name": "first_line",
                "condition": "line = 1",
                "columns": ["line"],
                "lower_threshold": 1,
            },
            [3],
        ),
    ],
    ids=["null", "non-null", "regex", "set", "in-set", "range", "duplicate", "composite", "condition"],
)
def test_a_failed_check_lists_its_failing_rows_keys(accessor: str, check: dict, keys: list[int]) -> None:
    """The keys of the day's failing rows, by key, next to the check's other diagnostics."""
    (result,) = _run(accessor, check)

    assert result["RESULT"] == "FAIL"
    assert result["DIAGNOSTICS"]["keys"] == [{"order_id": key} for key in keys]


def test_the_rolling_window_s_failing_rows(accessor: str) -> None:
    """A RollingValuesInSetCheck's are those of its window, also of the days before."""
    check = {
        "check_type": "RollingValuesInSetCheck",
        "check_column": "status",
        "value_set": ["open"],
        "rolling_days": 1,
        "lower_threshold": 1,
    }

    (result,) = _run(accessor, check)

    assert result["DIAGNOSTICS"]["keys"] == [{"order_id": 1}, {"order_id": 3}, {"order_id": 9}]


def test_composite_and_struct_keys_named_as_configured_at_most_sample_size(accessor: str) -> None:
    """Ordered by the keys, NULL first, and as many as the diagnostics' sample_size."""
    conn = duckdb.connect()
    if accessor:
        conn.execute(f"ATTACH ':memory:' AS {accessor}")
    conn.execute(ORDERS.format(p=f"{accessor}." if accessor else ""))
    check = {
        "check_type": "NullRatioCheck",
        "check_column": "line",
        "lower_threshold": 1,
        "diagnostics": {"key_columns": ["info.shop", "order_id"], "sample_size": 3},
    }
    config = _config(accessor, check)

    (result,) = CheckExecutor(config, duckdb_client=conn, send_alerts=False).run()

    assert result["DIAGNOSTICS"]["keys"] == [
        {"info.shop": None, "order_id": 2},
        {"info.shop": "S1", "order_id": 1},
        {"info.shop": "S1", "order_id": 4},
    ]


def test_checks_without_failing_rows_list_no_keys() -> None:
    """E.g. a CountCheck's value is the rows' count, no row fails on its own."""
    (result,) = _run("", {"check_type": "CountCheck", "check_column": "*", "lower_threshold": 10})

    assert result["RESULT"] == "FAIL"
    assert "DIAGNOSTICS" not in result


def test_a_missing_key_column_is_the_diagnostics_error_not_the_check_s(accessor: str) -> None:
    """The checks run as they would, also those of the fetched table; the diagnostics say why the keys are missing."""
    results = _run(
        accessor,
        {"check_type": "NullRatioCheck", "check_column": "status", "upper_threshold": 0},
        {"check_type": "CountCheck", "check_column": "*", "lower_threshold": 1},
        key_columns=["nope"],
    )

    assert [result["RESULT"] for result in results] == ["FAIL", "SUCCESS"]
    assert "nope" in results[0]["DIAGNOSTICS"]["keys_error"]


def test_a_missing_struct_field_key_is_the_diagnostics_error_not_the_run_s(accessor: str) -> None:
    """A field `info.nope` of a column `info` the table has: fetched without it, as a missing column."""
    (result,) = _run(
        accessor,
        {"check_type": "NullRatioCheck", "check_column": "status", "upper_threshold": 0},
        key_columns=["info.nope"],
    )

    assert result["RESULT"] == "FAIL"
    assert "nope" in result["DIAGNOSTICS"]["keys_error"]


@pytest.mark.parametrize("aggregate_at_source", [False, True], ids=["rows", "aggregated"])
@pytest.mark.parametrize(
    ("column", "key"),
    [
        # Neither field exists, but a column of the flattened name does
        ("info_nope", "info.nope"),
        ("nope_shop", "nope.shop"),
        # No such column, but a field fetched under its name
        ("info.shop", "info_shop"),
        ("info.shop", "INFO_SHOP"),
        ("info.shop", "abs(info_shop)"),
        ("info.shop", "info_shop + 0"),
        ("info.sh$op", "info_sh$op"),
        ('info."a""b"', '"info_a""b"'),
    ],
)
def test_a_key_column_not_fetched_isnt_another_columns_values(
    accessor: str,
    column: str,
    key: str,
    aggregate_at_source: bool,  # noqa: FBT001
) -> None:
    """A `keys_error`, and no rows for keys_table (https://github.com/ottogroup/koality/issues/829)."""
    conn = duckdb.connect()
    table = "src.orders" if accessor else "orders"
    conn.execute(
        "ATTACH ':memory:' AS src; "
        f"CREATE TABLE {table} AS SELECT {{'shop': 20, 'sh$op': 21, 'a\"b': 22}} AS info, "
        "2000 AS info_nope, 3000 AS nope_shop",
    )
    check = {
        "check_type": "RangeRatioCheck",
        "table": "orders",
        "check_column": column,
        "max_value": 1,
        "lower_threshold": 1,
        "diagnostics": {"key_columns": [key]},
    }
    config = Config.model_validate(
        {
            "name": "keys",
            "database_setup": "",
            "database_accessor": accessor,
            "defaults": {"aggregate_at_source": aggregate_at_source, "keys_table": "failing_keys"},
            "check_bundles": [{"name": "b", "checks": [check]}],
        },
    )
    executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)

    (result,) = executor.run()

    assert result["RESULT"] == "FAIL"
    assert "keys" not in result["DIAGNOSTICS"]
    assert result["DIAGNOSTICS"]["keys_error"]
    assert not executor.checks[0].failing_keys


@pytest.mark.parametrize("key", ["info.shop", '"info".shop', "INFO.shop", "abs(info.shop)"])
def test_a_struct_field_key_is_the_fields_values(accessor: str, key: str) -> None:
    """In any spelling, or in an expression, next to a column of its name (https://github.com/ottogroup/koality/issues/829)."""
    conn = duckdb.connect()
    table = "src.orders" if accessor else "orders"
    conn.execute(f"ATTACH ':memory:' AS src; CREATE TABLE {table} AS SELECT {{'shop': 20}} AS info, 2000 AS info_shop")
    checks = [
        {"check_type": "RangeRatioCheck", "check_column": column, "max_value": 1, "lower_threshold": 1}
        for column in ("info.shop", "info_shop")
    ]
    for check, name in zip(checks, ("field", "column"), strict=True):
        check.update(table="orders", metric_name=name, diagnostics={"key_columns": [key]})
    config = Config.model_validate(
        {
            "name": "keys",
            "database_setup": "",
            "database_accessor": accessor,
            "check_bundles": [{"name": "b", "checks": checks}],
        },
    )

    executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)

    # Also with `koality validate --connect`
    assert executor.find_missing_columns() == []
    assert [result["DIAGNOSTICS"]["keys"] for result in executor.run()] == [[{key: 20}], [{key: 20}]]


def test_a_key_column_that_is_an_expression_of_fetched_columns_lists_its_values(accessor: str) -> None:
    """Also an operator's, which isn't fetched (https://github.com/ottogroup/koality/issues/829)."""
    (result,) = _run(
        accessor,
        {"check_type": "DuplicateCheck", "check_columns": ["k", "line"], "upper_threshold": 0},
        key_columns=["k || '-' || line"],
    )

    assert "keys_error" not in result["DIAGNOSTICS"]
    assert len(result["DIAGNOSTICS"]["keys"]) == 2


def test_a_key_column_the_table_lacks_changes_no_other_check() -> None:
    """Its SQL reads a field by the name it's fetched under (https://github.com/ottogroup/koality/issues/829)."""
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src; CREATE TABLE src.orders AS SELECT {'shop': 20} AS info")
    checks = [
        {"check_type": "CustomSqlCheck", "name": "n", "sql": "SELECT MAX(info_shop) FROM {table}"},
        {"check_type": "RangeRatioCheck", "check_column": "info.shop", "max_value": 1},
    ]
    checks[0].update(columns=["info.shop"], monitor_only=True)
    checks[1].update(lower_threshold=1, diagnostics={"key_columns": ["info_shop"]})
    config = Config.model_validate(
        {
            "name": "keys",
            "database_setup": "",
            "database_accessor": "src",
            "defaults": {"table": "orders"},
            "check_bundles": [{"name": "b", "checks": checks}],
        },
    )

    results = CheckExecutor(config, duckdb_client=conn, send_alerts=False).run()

    assert [(result["RESULT"], result["VALUE"]) for result in results] == [("MONITOR_ONLY", 20), ("FAIL", 0)]
    assert "key column info_shop wasn't fetched" in results[1]["DIAGNOSTICS"]["keys_error"]


def test_a_monitor_only_check_fetches_no_key_columns() -> None:
    """It never fails, so it never lists keys."""
    check = {"check_type": "NullRatioCheck", "check_column": "status", "monitor_only": True}
    explanation = explain(_config("src", check, key_columns=["order_id"]))

    assert "order_id" not in explanation["fetch_queries"][0]["query"]


def test_the_key_columns_are_fetched_and_validated() -> None:
    """With an accessor, they're fetched for a check with failing rows; `validate --connect` looks them up."""
    checks = (
        {"check_type": "NullRatioCheck", "check_column": "status", "upper_threshold": 0},
        {"check_type": "CountCheck", "check_column": "*", "lower_threshold": 1, "table": "counts"},
    )
    explanation = explain(_config("src", *checks, key_columns=["order_id"]))
    queries = {entry["table"]: entry["query"] for entry in explanation["fetch_queries"]}
    assert "order_id" in queries["orders"]
    assert "order_id" not in queries["counts"]

    conn = duckdb.connect()
    conn.execute(ORDERS.format(p=""))
    config = _config("", checks[0], key_columns=["nope"])
    problems = CheckExecutor(config, duckdb_client=conn, send_alerts=False).find_missing_columns()
    assert len(problems) == 1
    assert "column 'nope' not found" in problems[0]


def test_the_reports_show_the_keys(tmp_path: Path) -> None:
    """JUnit in the failure's body, Markdown under the failure's message."""
    path = tmp_path / "checks.yaml"
    config = _config("", {"check_type": "NullRatioCheck", "check_column": "status", "upper_threshold": 0})
    path.write_text(
        yaml.safe_dump({**config.model_dump(mode="json", exclude_unset=True), "database_setup": ORDERS.format(p="")}),
    )
    reports = {}
    for report_format in ("junit", "markdown"):
        result = CliRunner().invoke(cli, ["run", "--config_path", str(path), "--format", report_format, "--no-alerts"])
        assert result.exit_code == EXIT_CHECKS_FAILED, result.output
        reports[report_format] = result.stdout

    failure = ET.fromstring(reports["junit"]).find("testsuite/testcase/failure")  # noqa: S314 (koality's own output)
    assert failure.text.endswith("Failing rows' keys:\norder_id=1\n")
    assert "  - Failing rows' keys: order_id=1\n" in reports["markdown"]
