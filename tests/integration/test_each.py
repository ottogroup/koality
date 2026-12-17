# Copyright (c) 2026 koality maintainers
"""An identifier filter's `each`: a result per listed value (https://github.com/ottogroup/koality/issues/538)."""

import json
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any

import duckdb
import pytest
import yaml
from click.testing import CliRunner

from koality.backends import DuckDBBackend
from koality.cli import EXIT_CHECKS_FAILED, cli
from koality.executor import CheckExecutor, aggregate_staging, create_checks
from koality.models import Config
from koality.report import check_records, render

pytestmark = pytest.mark.integration

ORDERS = """
CREATE TABLE {p}orders AS SELECT * FROM (VALUES
    (DATE '2024-01-10', 'A', NULL),
    (DATE '2024-01-10', 'A', 10.0),
    (DATE '2024-01-10', 'B', 30.0),
    (DATE '2024-01-09', 'A', 5.0),
    (DATE '2024-01-09', 'C', 5.0)
) v(d, shop, revenue);
"""
DAY = {"day": {"column": "d", "value": "2024-01-10", "type": "date"}}
SHOPS = {"shop": {"column": "shop", "value": ["A", "B", "C"], "type": "identifier", "each": True}}
NULLS = {"check_type": "NullRatioCheck", "check_column": "revenue", "upper_threshold": 0.4}
ROWS = {"check_type": "CountCheck", "check_column": "*", "lower_threshold": 1}


def _config(*checks: dict[str, Any], accessor: str = "", **defaults: Any) -> Config:  # noqa: ANN401
    return Config.model_validate(
        {
            "name": "each",
            "database_setup": "",
            "database_accessor": accessor,
            "defaults": {"table": "orders", "filters": {**DAY, **SHOPS}, **defaults},
            "check_bundles": [{"name": "b", "checks": list(checks)}],
        },
    )


def _executor(config: Config) -> CheckExecutor:
    conn = duckdb.connect()
    if config.database_accessor:
        conn.execute(f"ATTACH ':memory:' AS {config.database_accessor}")
    conn.execute(ORDERS.format(p=f"{config.database_accessor}." if config.database_accessor else ""))
    return CheckExecutor(config, duckdb_client=conn, send_alerts=False)


def _values(results: list[dict]) -> list[tuple[str, str, Any, Any]]:
    return [(r["IDENTIFIER"], r["METRIC_NAME"], r.get("VALUE"), r.get("RESULT")) for r in results]


def test_a_result_per_listed_value() -> None:
    """Each value is compared to the thresholds alone; one without rows has missing data, as a single value has."""
    executor = _executor(_config(NULLS, {**ROWS, "drop_filters": ["shop"]}))

    results = executor.run()

    assert _values(results) == [
        ("shop=A", "revenue_null_ratio", 0.5, "FAIL"),
        ("shop=B", "revenue_null_ratio", 0.0, "SUCCESS"),
        ("shop=C", "data_exists", None, None),
        ("ALL", "row_count", 3, "SUCCESS"),
    ]
    assert "shop=A: Metric revenue_null_ratio failed" in executor.get_failed_checks_msg()
    assert "No data in orders on 2024-01-10 for: shop=C" in executor.get_failed_checks_msg()


def test_result_table_has_a_row_per_value() -> None:
    """Each value's result is its own row, so adaptive_thresholds and alerts read it as a check of its own."""
    executor = _executor(_config(NULLS, result_table="results"))

    executor.run()

    rows = executor.duckdb_client.sql("SELECT IDENTIFIER, METRIC_NAME FROM results ORDER BY 1").fetchall()
    assert rows == [("shop=A", "revenue_null_ratio"), ("shop=B", "revenue_null_ratio"), ("shop=C", "data_exists")]


def test_report_records_keep_the_check_s_place() -> None:
    """Records of one check share its bundle and index; JUnit names them by their identifier."""
    executor = _executor(_config(ROWS, NULLS))
    executor.run()

    records = check_records(executor)

    assert [(r["bundle"], r["index"], r["identifier"]) for r in records] == [
        ("b", 0, "shop=A"),
        ("b", 0, "shop=B"),
        ("b", 0, "shop=C"),
        ("b", 1, "shop=A"),
        ("b", 1, "shop=B"),
        ("b", 1, "shop=C"),
    ]
    junit = ET.fromstring(render(executor, "junit").encode())  # noqa: S314 (koality's own output)
    names = [case.get("name") for case in junit.iter("testcase")]
    assert names[:3] == [
        "0: CountCheck row_count (shop=A)",
        "0: CountCheck row_count (shop=B)",
        "0: CountCheck data_exists (shop=C)",
    ]


def test_aggregates_at_the_source_are_one_query_with_a_row_per_value() -> None:
    """The values' aggregates are one query (`GROUP BY`); a value without rows has missing data without another."""
    fetched = _executor(_config(NULLS, ROWS, accessor="src")).run()
    executor = _executor(_config(NULLS, ROWS, accessor="src", aggregate_at_source=True))
    queries: list[str] = []
    original = executor.backend.query
    executor.backend.query = lambda sql: queries.append(sql) or original(sql)  # ty: ignore[invalid-assignment]

    results = executor.run()

    assert _values(results) == _values(fetched)
    (aggregates,) = queries
    assert "GROUP BY CASE WHEN (shop = 'A') THEN 0 WHEN (shop = 'B') THEN 1 WHEN (shop = 'C') THEN 2 END" in aggregates


def test_a_value_without_rows_that_passes_fetches_its_rows_for_its_value() -> None:
    """With `missing_data: pass`, a count of no rows is 0 and compared with the thresholds, as without the setting."""
    config = _config(NULLS, {**ROWS, "lower_threshold": 0}, accessor="src", missing_data="pass")
    fetched = _executor(config).run()
    executor = _executor(
        _config(NULLS, {**ROWS, "lower_threshold": 0}, accessor="src", missing_data="pass", aggregate_at_source=True),
    )
    queries: list[str] = []
    original = executor.backend.query
    executor.backend.query = lambda sql: queries.append(sql) or original(sql)  # ty: ignore[invalid-assignment]

    results = executor.run()

    assert _values(results) == _values(fetched)
    assert _values(results)[-1] == ("shop=C", "row_count", 0, "SUCCESS")
    # Only C's count fetches its (no) rows: its NULL ratio has no value without rows
    (fetch,) = [query for query in queries if "koality_rows" not in query]
    assert "shop = 'C'" in fetch
    assert "shop = 'A'" not in fetch
    assert [check.aggregate_table is None for check in executor.checks] == [False] * 5 + [True]


def test_checks_differing_only_in_their_identifier_value_share_the_query() -> None:
    """Also written one by one; other filters or tables keep queries of their own."""
    each_shop = [{**NULLS, "filters": {"shop": {"each": False, "value": shop}}} for shop in ("A", "B")]
    other_day = {**NULLS, "filters": {"day": {"value": "2024-01-09"}, "shop": {"each": False, "value": "A"}}}
    checks = create_checks(_config(*each_shop, other_day, accessor="src", aggregate_at_source=True))

    staging = aggregate_staging(checks, DuckDBBackend(duckdb.connect(), "src", None))

    assert [len(members) for _, members in staging.values()] == [2, 1]
    assert [check.aggregate_segment for check in checks] == [0, 1, None]
    grouped, single = (make_query() for make_query, _ in staging.values())
    assert "koality_segment" in grouped
    assert "koality_segment" not in single
    assert "GROUP BY" not in single


def test_values_a_source_takes_as_one_are_computed_apart(caplog: pytest.LogCaptureFixture) -> None:
    """On a number column, "1" and "01" select the same row, which the `GROUP BY` gives the first: then a query each.

    Said in a warning, as a run of many values may then send many queries (https://github.com/ottogroup/koality/issues/896).
    """
    shops = {"shop": {"column": "shop", "value": ["1", "01", "2"], "type": "identifier", "each": True}}

    def run(*, at_source: bool) -> tuple[CheckExecutor, list[dict]]:
        config = _config(ROWS, accessor="src", aggregate_at_source=at_source, filters={**DAY, **shops})
        conn = duckdb.connect()
        conn.execute("ATTACH ':memory:' AS src")
        conn.execute("CREATE TABLE src.orders AS SELECT DATE '2024-01-10' AS d, i AS shop FROM range(1, 3) t(i)")
        executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)
        return executor, executor.run()

    with caplog.at_level("WARNING"):
        executor, results = run(at_source=True)

    assert "for orders in a query per identifier value, 3 queries instead of one, as its rows match" in caplog.text
    assert _values(results) == _values(run(at_source=False)[1])
    assert [r["VALUE"] for r in results] == [1, 1, 1]
    assert [check.aggregate_table for check in executor.checks] == [
        f"koality_aggregates_0_value_{segment}" for segment in range(3)
    ]


def test_a_value_that_fails_at_the_source_fetches_only_its_rows(caplog: pytest.LogCaptureFixture) -> None:
    """A value whose rows can't be read at the source fails the grouped query: the others are computed there."""
    executor = _executor(_config(NULLS, ROWS, accessor="src", aggregate_at_source=True))
    original = executor.backend.query

    def failing(sql: str) -> duckdb.DuckDBPyRelation:
        if "koality_rows" in sql and "'C'" in sql:
            msg = "Conversion Error: Could not convert string 'C'"
            raise duckdb.ConversionException(msg)
        return original(sql)

    executor.backend.query = failing  # ty: ignore[invalid-assignment]
    with caplog.at_level("WARNING"):
        results = executor.run()

    assert _values(results) == _values(_executor(_config(NULLS, ROWS, accessor="src")).run())
    assert [check.aggregate_table for check in executor.checks] == [
        "koality_aggregates_0_value_0",
        "koality_aggregates_0_value_1",
        None,
    ] * 2
    assert "fetching rows for revenue_null_ratio, row_count:" in caplog.text


def test_a_source_that_can_t_count_isn_t_queried_per_value() -> None:
    """If no rows can be counted (e.g. the source is gone), the values' checks fetch rows without a query each."""
    executor = _executor(_config(NULLS, ROWS, accessor="src", aggregate_at_source=True))
    original = executor.backend.query
    aggregates: list[str] = []

    def failing(sql: str) -> duckdb.DuckDBPyRelation:
        if "koality_rows" in sql:
            aggregates.append(sql)
            msg = "IO Error: connection lost"
            raise duckdb.IOException(msg)
        return original(sql)

    executor.backend.query = failing  # ty: ignore[invalid-assignment]

    results = executor.run()

    assert _values(results) == _values(_executor(_config(NULLS, ROWS, accessor="src")).run())
    # The grouped query, its count, and the count of all values' rows
    assert len(aggregates) == 3
    assert "shop" not in aggregates[-1].split("WHERE")[1]
    assert all(check.aggregate_table is None for check in executor.checks)


def test_values_taken_as_one_are_queried_once_also_after_parts() -> None:
    """A grouped query split into parts by a failing aggregate, whose values overlap: a query per value once."""
    shops = {"shop": {"column": "shop", "value": ["1", "01"], "type": "identifier", "each": True}}
    sums = {"check_type": "SumCheck", "check_column": "label", "upper_threshold": 100}
    config = _config(ROWS, NULLS, sums, accessor="src", aggregate_at_source=True, filters={**DAY, **shops})
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    conn.execute(
        "CREATE TABLE src.orders AS SELECT DATE '2024-01-10' AS d, 1 AS shop, 5.0 AS revenue, 'x' AS label",
    )
    executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)
    queries: list[str] = []
    original = executor.backend.query
    executor.backend.query = lambda sql: queries.append(sql) or original(sql)  # ty: ignore[invalid-assignment]

    results = executor.run()

    assert [r.get("VALUE") for r in results[:4]] == [1, 1, 0, 0]
    per_value = [query for query in queries if "koality_rows" in query and "koality_segment" not in query]
    # A query per value, once (not once per part of the grouped query), of the aggregates that ran
    assert len(per_value) == 2
    assert all("SUM(label)" not in query for query in per_value)
    assert [check.aggregate_table for check in executor.checks[4:]] == [None, None]


def test_a_number_and_its_text_count_the_same_rows() -> None:
    """On a number column, `1` and `"1"` select the same rows, also computed at the source."""
    config = _config(
        {**NULLS, "filters": {"shop": {"each": False, "value": 1}}},
        {**ROWS, "filters": {"shop": {"each": False, "value": "1"}}},
        accessor="src",
        aggregate_at_source=True,
    )
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    conn.execute("CREATE TABLE src.orders AS SELECT DATE '2024-01-10' AS d, 1 AS shop, 5.0 AS revenue")

    results = CheckExecutor(config, duckdb_client=conn, send_alerts=False).run()

    assert _values(results) == [("shop=1", "revenue_null_ratio", 0, "SUCCESS"), ("shop=1", "row_count", 1, "SUCCESS")]


def test_a_failing_grouped_aggregate_falls_back_in_parts(caplog: pytest.LogCaptureFixture) -> None:
    """The other aggregates stay grouped at the source; only the failing one's checks fetch rows."""
    sums = {"check_type": "SumCheck", "check_column": "shop", "upper_threshold": 100}
    executor = _executor(_config(NULLS, sums, accessor="src", aggregate_at_source=True))

    with caplog.at_level("WARNING"):
        results = executor.run()

    assert [r.get("RESULT") for r in results] == ["FAIL", "SUCCESS", None, "ERROR", "ERROR", None]
    assert [check.aggregate_segment for check in executor.checks[:3]] == [0, 1, 2]
    assert [check.aggregate_table is not None for check in executor.checks] == [True] * 3 + [False] * 3
    assert "fetching rows for shop_sum:" in caplog.text


def test_a_missing_column_is_named_once() -> None:
    """`koality validate --connect` lists a check's problem once, not once per value."""
    executor = _executor(_config({**NULLS, "check_column": "missing"}))

    (problem,) = executor.find_missing_columns()
    assert problem.startswith("bundle 'b', check 0 (NullRatioCheck): query errored with Binder Error: ")
    assert 'Referenced column "missing" not found' in problem


def test_a_source_query_s_missing_table_is_named_once() -> None:
    """Named by the check's table, not by its source query's staged table, which differs per value.

    https://github.com/ottogroup/koality/issues/759
    """
    fresh = {
        "check_type": "FreshnessCheck",
        "table": "ordrs",
        "check_column": "d",
        "unit": "days",
        "upper_threshold": 5,
    }
    gaps = {"check_type": "DateGapCheck", "table": "ordrs", "window_days": 3, "upper_threshold": 5}
    executor = _executor(_config(fresh, gaps, accessor="src"))

    problems = executor.find_missing_columns()

    assert [problem.split(": Catalog Error")[0] for problem in problems] == [
        "bundle 'b', check 0 (FreshnessCheck): Failed to load the latest value of ordrs",
        "bundle 'b', check 1 (DateGapCheck): Failed to load the rows per day of ordrs",
    ]


def _write(tmp_path: Path, checks: list[dict[str, Any]]) -> Path:
    path = tmp_path / "checks.yaml"
    path.write_text(
        yaml.safe_dump(
            {
                "name": "each",
                "database_setup": ORDERS.format(p=""),
                "database_accessor": "",
                "defaults": {"table": "orders", "filters": {**DAY, **SHOPS}},
                "check_bundles": [{"name": "b", "checks": checks}, {"name": "other", "checks": [ROWS]}],
            },
        ),
    )
    return path


@pytest.mark.parametrize("variables", ["", "variables: {ENV: dev}\n"])
def test_an_overwrite_lists_the_values(tmp_path: Path, variables: str) -> None:
    """As a YAML list; a comma alone, which may be part of a value, is refused (https://github.com/ottogroup/koality/issues/763).

    Also in a configuration with `variables` (https://github.com/ottogroup/koality/issues/855).
    """
    path = _write(tmp_path, [ROWS])
    path.write_text(variables + path.read_text(encoding="utf-8"), encoding="utf-8")
    runner = CliRunner()

    listed = runner.invoke(
        cli,
        ["run", "--config_path", str(path), "--bundle", "b", "--format", "json", "-o", "shop=[A, B]"],
    )
    ambiguous = runner.invoke(cli, ["run", "--config_path", str(path), "-o", "shop=A,B"])

    assert listed.exit_code == 0, listed.output
    assert [record["identifier"] for record in json.loads(listed.stdout)["checks"]] == ["shop=A", "shop=B"]
    assert ambiguous.exit_code == 2
    assert 'write them as a YAML list, ["A", "B"]' in ambiguous.output


def test_selection_and_days_run_every_value(tmp_path: Path) -> None:
    """`--tag` selects the check with its values, and `--from/--to` runs them per day."""
    path = _write(tmp_path, [{**ROWS, "tags": ["shops"]}])

    result = CliRunner().invoke(
        cli,
        [
            "run",
            "--config_path",
            str(path),
            "--format",
            "json",
            "--tag",
            "shops",
            "--from",
            "2024-01-09",
            "--to",
            "2024-01-10",
        ],
    )

    assert result.exit_code == EXIT_CHECKS_FAILED, result.output
    checks = json.loads(result.stdout)["checks"]
    assert [(c["bundle"], c["index"], c["identifier"], c["date"], c["value"]) for c in checks] == [
        ("b", 0, "shop=A", "2024-01-09", 1),
        ("b", 0, "shop=B", "2024-01-09", None),
        ("b", 0, "shop=C", "2024-01-09", 1),
        ("b", 0, "shop=A", "2024-01-10", 2),
        ("b", 0, "shop=B", "2024-01-10", 1),
        ("b", 0, "shop=C", "2024-01-10", None),
    ]
