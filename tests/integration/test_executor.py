# Copyright (c) 2026 koality maintainers
"""Integration tests for CheckExecutor."""

import datetime as dt
import json
import math
import os
import re
from pathlib import Path
from textwrap import dedent
from unittest.mock import patch

import duckdb
import pytest

from koality.exceptions import DatabaseError, KoalityError
from koality.executor import CheckExecutor
from koality.models import Config, DatabaseProvider
from koality.report import check_records, render
from koality.utils import execute_query

pytestmark = pytest.mark.integration


def track_query(
    query: str,
    client: duckdb.DuckDBPyConnection,
    database_accessor: str,
    provider: DatabaseProvider,
    data_check_query_calls: list[str],
) -> duckdb.DuckDBPyRelation:
    """Track queries that check for data existence."""
    if "IF(COUNT(*) > 0" in query or "IF(COUNTIF" in query:
        data_check_query_calls.append(query)
    return execute_query(query, client, database_accessor, provider)


@pytest.fixture
def duckdb_client() -> duckdb.DuckDBPyConnection:
    """Create an in-memory DuckDB connection with test data."""
    conn = duckdb.connect(":memory:")
    # Create a test table with sample data
    conn.execute("""
        CREATE TABLE dummy_table (
            shop_code VARCHAR,
            DATE DATE,
            value FLOAT,
            product_number VARCHAR
        )
    """)
    # Insert test data for different shops with product numbers matching pattern SHOP001-XXXX
    conn.execute("""
        INSERT INTO dummy_table
        SELECT 'SHOP001', '2023-01-01'::DATE, random(), 'SHOP001-' || LPAD(CAST(i AS VARCHAR), 4, '0')
        FROM range(100) AS t(i)
    """)
    conn.execute("""
        INSERT INTO dummy_table
        SELECT 'SHOP002', '2023-01-01'::DATE, random(), 'SHOP002-' || LPAD(CAST(i AS VARCHAR), 4, '0')
        FROM range(100) AS t(i)
    """)
    return conn


@pytest.fixture
def config_file_success(tmp_path: Path) -> Path:
    """Create a config file with all checks expected to succeed."""
    content = dedent(
        f"""
        name: koality-all-success

        database_setup: ""
        database_accessor: ""

        defaults:
          monitor_only: False
          log_path: {tmp_path}/message.txt

        check_bundles:
          - name: check-bundle-1
            defaults:
              check_type: CountCheck
              filters:
                shop_id:
                  column: shop_code
                  type: identifier
              table: dummy_table
              check_column: "*"
              lower_threshold: 0
              upper_threshold: 1000
            checks:
              - filters:
                  shop_id: SHOP001
              - filters:
                  shop_id: SHOP002

          - name: check-bundle-2
            defaults:
              check_type: CountCheck
              filters:
                shop_id:
                  column: shop_code
                  type: identifier
              table: dummy_table
              check_column: "*"
              lower_threshold: 0
              upper_threshold: 1000
            checks:
              - filters:
                  shop_id: SHOP001
              - filters:
                  shop_id: SHOP002
        """,
    ).strip()
    tmp_file = tmp_path / "koality_config.yaml"
    tmp_file.write_text(content)
    return tmp_file


@pytest.fixture
def config_file_failure(tmp_path: Path) -> Path:
    """Create a config file with a check expected to fail."""
    content = dedent(
        f"""
        name: koality-failure

        defaults:
          monitor_only: False
          result_table: dataquality.data_koality_monitoring
          log_path: {tmp_path}/message.txt

        check_bundles:
          - name: check-bundle-1
            defaults:
              check_type: SuccessCheck
            checks:
              - shop_id: SHOP001
                name_suffix: "1-1"
              - shop_id: SHOP002
                check_type: FailureCheck
                name_suffix: "1-2"
        """,
    ).strip()
    tmp_file = tmp_path / "koality_config.yaml"
    tmp_file.write_text(content)
    return tmp_file


@pytest.fixture
def config_file_failure_v2(tmp_path: Path) -> Path:
    """Config with one successful and one failing check using real check types."""
    content = dedent(
        f"""
        name: koality-failure

        database_setup: ""
        database_accessor: ""

        defaults:
          monitor_only: False
          log_path: {tmp_path}/message.txt

        check_bundles:
          - name: check-bundle-1
            defaults:
              check_type: CountCheck
              filters:
                shop_id:
                  column: shop_code
                  type: identifier
              table: dummy_table
              check_column: "*"
            checks:
              - filters:
                  shop_id: SHOP001
                lower_threshold: 0
                upper_threshold: 1000
              - filters:
                  shop_id: SHOP002
                lower_threshold: 0
                upper_threshold: 10
        """,
    ).strip()
    tmp_file = tmp_path / "koality_config.yaml"
    tmp_file.write_text(content)
    return tmp_file


@pytest.fixture
def config_file_missing_data_v2(tmp_path: Path) -> Path:
    """Config that queries a non-existent table to trigger data_exists failure."""
    content = dedent(
        f"""
        name: koality-missing-data

        database_setup: ""
        database_accessor: ""

        defaults:
          monitor_only: False
          log_path: {tmp_path}/message.txt

        check_bundles:
          - name: check-bundle-1
            defaults:
              check_type: CountCheck
              filters:
                shop_id:
                  column: shop_code
                  type: identifier
              table: empty_table
              check_column: "*"
              lower_threshold: 0
              upper_threshold: 1000
            checks:
              - filters:
                  shop_id: SHOP001
              - filters:
                  shop_id: SHOP002
        """,
    ).strip()
    tmp_file = tmp_path / "koality_config.yaml"
    tmp_file.write_text(content)
    return tmp_file


def test_executor_all_success(config_file_success: Path, duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Test executor passes when all checks succeed."""
    config = Config.from_yaml(config_file_success.read_text())
    executor = CheckExecutor(config=config, duckdb_client=duckdb_client)
    result_dict = executor.run()
    result = {item["METRIC_NAME"] for item in result_dict}
    # CountCheck with check_column="*" produces "row_count" metric name
    expected = {"row_count"}

    assert result == expected
    assert not Path(config_file_success.parent, "message.txt").exists()
    assert not executor.check_failed


def test_calling_the_executor_is_the_same_as_run(
    config_file_success: Path,
    duckdb_client: duckdb.DuckDBPyConnection,
) -> None:
    """`executor()`, from before `run()`, still runs the checks and returns their results."""
    config = Config.from_yaml(config_file_success.read_text())
    executor = CheckExecutor(config=config, duckdb_client=duckdb_client)

    results = executor()

    assert {item["METRIC_NAME"] for item in results} == {"row_count"}
    assert results is executor.result_dicts


def test_executor_failure(config_file_failure_v2: Path, duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Test executor reports failure when a check fails threshold."""
    config = Config.from_yaml(config_file_failure_v2.read_text())
    executor = CheckExecutor(config=config, duckdb_client=duckdb_client)
    result_dict = executor.run()
    result = {item["METRIC_NAME"] for item in result_dict}
    expected = {"row_count"}
    assert result == expected
    message_file = Path(config_file_failure_v2.parent, "message.txt")
    assert message_file.exists()
    check_message = message_file.read_text()
    # SHOP002 has 100 rows but threshold is 0-10, so it should fail
    assert "row_count failed" in check_message
    assert "shop_code=SHOP002" in check_message
    assert "shop_code=SHOP001" not in check_message
    assert executor.check_failed is True


def test_executor_missing_data(config_file_missing_data_v2: Path, duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Test executor reports failure when table has no data."""
    # Create empty table
    duckdb_client.execute("""
        CREATE TABLE empty_table (
            shop_code VARCHAR,
            DATE DATE,
            value FLOAT
        )
    """)

    config = Config.from_yaml(config_file_missing_data_v2.read_text())
    executor = CheckExecutor(config=config, duckdb_client=duckdb_client)
    _ = executor.run()
    message_file = Path(config_file_missing_data_v2.parent, "message.txt")
    assert message_file.exists()
    check_message = message_file.read_text()
    # Empty table should trigger "No data" message
    assert "No data" in check_message or "empty_table" in check_message
    assert executor.check_failed is True


def test_executor_regex_match_check(tmp_path: Path, duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Test executor with RegexMatchCheck validates product_number pattern."""
    content = dedent(
        f"""
        name: koality-regex-check

        database_setup: ""
        database_accessor: ""

        defaults:
          monitor_only: False
          log_path: {tmp_path}/message.txt

        check_bundles:
          - name: regex-bundle
            defaults:
              check_type: RegexMatchCheck
              table: dummy_table
              check_column: product_number
              lower_threshold: 0.99
              upper_threshold: 1.0
              regex_to_match: 'SHOP\\d{{3}}-\\d{{4}}'
              filters:
                date:
                  column: DATE
                  value: "2023-01-01"
                  type: date
            checks:
              - filters:
                  shop_id:
                    column: shop_code
                    value: SHOP001
                    type: identifier
              - filters:
                  shop_id:
                    column: shop_code
                    value: SHOP002
                    type: identifier
        """,
    ).strip()
    tmp_file = tmp_path / "koality_config.yaml"
    tmp_file.write_text(content)

    config = Config.from_yaml(tmp_file.read_text())
    executor = CheckExecutor(config=config, duckdb_client=duckdb_client)
    result_dict = executor.run()
    # All product numbers match pattern SHOPXXX-XXXX
    assert len(result_dict) == 2
    assert all(item["METRIC_NAME"] == "product_number_regex_match_ratio" for item in result_dict)
    assert all(item["VALUE"] == 1.0 for item in result_dict)
    assert not executor.check_failed


def test_data_existence_cache(tmp_path: Path, duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Test that data existence checks are cached for checks on the same dataset."""
    content = dedent(
        f"""
        name: koality-cache-test

        database_setup: ""
        database_accessor: ""

        defaults:
          monitor_only: False
          log_path: {tmp_path}/message.txt

        check_bundles:
          - name: check-bundle-1
            defaults:
              table: dummy_table
              filters:
                date:
                  column: DATE
                  value: "2023-01-01"
                  type: date
                shop:
                  column: shop_code
                  value: SHOP001
                  type: identifier
            checks:
              - check_type: NullRatioCheck
                check_column: value
                lower_threshold: 0
                upper_threshold: 1
              - check_type: CountCheck
                check_column: "*"
                lower_threshold: 0
                upper_threshold: 1000
              - check_type: RegexMatchCheck
                check_column: product_number
                regex_to_match: 'SHOP\\d{{3}}-.*'
                lower_threshold: 0.99
                upper_threshold: 1.0
        """,
    ).strip()

    config = Config.from_yaml(content)
    executor = CheckExecutor(config=config, duckdb_client=duckdb_client)

    # Track data_check calls by patching execute_query
    data_check_query_calls = []

    with patch(
        "koality.checks.execute_query",
        side_effect=lambda query, client, database_accessor, provider: track_query(
            query,
            client,
            database_accessor,
            provider,
            data_check_query_calls,
        ),
    ):
        result_dict = executor.run()

    # All 3 checks are on the same dataset (table, date, filters)
    # So data_check query should only be executed once (cached for subsequent checks)
    assert len(data_check_query_calls) == 1

    # Verify all checks executed successfully
    assert len(result_dict) == 3
    assert not executor.check_failed


def test_data_existence_cache_different_datasets(tmp_path: Path, duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Test that cache is properly partitioned for different datasets."""
    content = dedent(
        f"""
        name: koality-cache-different-datasets

        database_setup: ""
        database_accessor: ""

        defaults:
          monitor_only: False
          log_path: {tmp_path}/message.txt

        check_bundles:
          - name: check-bundle-1
            defaults:
              check_type: CountCheck
              table: dummy_table
              check_column: "*"
              lower_threshold: 0
              upper_threshold: 1000
            checks:
              - filters:
                  date:
                    column: DATE
                    value: "2023-01-01"
                    type: date
                  shop:
                    column: shop_code
                    value: SHOP001
                    type: identifier
              - filters:
                  date:
                    column: DATE
                    value: "2023-01-01"
                    type: date
                  shop:
                    column: shop_code
                    value: SHOP002
                    type: identifier
        """,
    ).strip()

    config = Config.from_yaml(content)
    executor = CheckExecutor(config=config, duckdb_client=duckdb_client)

    # Track data_check calls by patching execute_query
    data_check_query_calls = []

    with patch(
        "koality.checks.execute_query",
        side_effect=lambda query, client, database_accessor, provider: track_query(
            query,
            client,
            database_accessor,
            provider,
            data_check_query_calls,
        ),
    ):
        result_dict = executor.run()

    # Two checks with different shop filters = different datasets
    # So data_check query should be executed twice (once per unique dataset)
    assert len(data_check_query_calls) == 2

    # Verify all checks executed successfully
    assert len(result_dict) == 2
    assert not executor.check_failed


def test_executor_infinite_thresholds(tmp_path: Path, duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Test executor with .inf and -.inf as thresholds."""
    content = dedent(
        f"""
        name: koality-infinite-thresholds

        database_setup: ""
        database_accessor: ""

        defaults:
          monitor_only: False
          log_path: {tmp_path}/message.txt

        check_bundles:
          - name: check-bundle-1
            defaults:
              check_type: CountCheck
              table: dummy_table
              check_column: "*"
            checks:
              - filters:
                  shop:
                    column: shop_code
                    value: SHOP001
                    type: identifier
                lower_threshold: -.inf
                upper_threshold: 1000
              - filters:
                  shop:
                    column: shop_code
                    value: SHOP002
                    type: identifier
                lower_threshold: 0
                upper_threshold: .inf
          - name: check-bundle-2
            defaults:
              check_type: NullRatioCheck
              table: dummy_table
              check_column: value
            checks:
              - filters:
                  shop:
                    column: shop_code
                    value: SHOP001
                    type: identifier
                lower_threshold: -.inf
                upper_threshold: 1.0
        """,
    ).strip()

    config = Config.from_yaml(content)
    executor = CheckExecutor(config=config, duckdb_client=duckdb_client)
    result_dict = executor.run()

    # All checks should pass with infinite thresholds
    assert len(result_dict) == 3
    assert not executor.check_failed

    # Verify thresholds are properly set
    results_by_metric = {item["METRIC_NAME"]: item for item in result_dict}

    # Check that infinite thresholds are handled correctly
    assert "row_count" in results_by_metric
    assert "value_null_ratio" in results_by_metric

    # Verify that infinite thresholds are parsed correctly from YAML
    for item in result_dict:
        if item.get("LOWER_THRESHOLD") == -math.inf or item.get("UPPER_THRESHOLD") == math.inf:
            # At least one threshold is infinite - verify it's truly infinite
            if item.get("LOWER_THRESHOLD") == -math.inf:
                assert item["LOWER_THRESHOLD"] < -1e308  # Verify it's negative infinity
            if item.get("UPPER_THRESHOLD") == math.inf:
                assert item["UPPER_THRESHOLD"] > 1e308  # Verify it's positive infinity


def test_executor_iqr_outlier_check_from_config(tmp_path: Path, duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Test executor runs IqrOutlierCheck when configured via YAML."""
    # Create dummy_table_iqr same as integration fixtures
    duckdb_client.execute("""
        CREATE TABLE dummy_table_iqr (
            BQ_PARTITIONTIME DATE,
            VALUE FLOAT
        )
    """)

    duckdb_client.execute("""
        INSERT INTO dummy_table_iqr VALUES
        ('2023-01-01', 1),
        ('2023-01-02', 2),
        ('2023-01-03', 1),
        ('2023-01-04', 2),
        ('2023-01-05', 1),
        ('2023-01-06', 2),
        ('2023-01-07', 1),
        ('2023-01-08', 2),
        ('2023-01-09', 1),
        ('2023-01-10', 2),
        ('2023-01-11', 101),
        ('2023-01-12', 102),
        ('2023-01-13', 101),
        ('2023-01-14', 102),
        ('2023-01-15', 101)
    """)

    content = dedent(
        f"""
        name: koality-iqr-config

        database_setup: ""
        database_accessor: ""

        defaults:
          monitor_only: False
          log_path: {tmp_path}/message.txt
          lower_threshold: -42
          upper_threshold: 42

        check_bundles:
          - name: iqr-bundle
            defaults:
              check_type: IqrOutlierCheck
              table: dummy_table_iqr
              check_column: VALUE
              interval_days: 14
              how: both
              iqr_factor: 1.5
              min_history: 1
            checks:
              - filters:
                  date:
                    column: BQ_PARTITIONTIME
                    value: "2023-01-15"
                    type: date
        """,
    ).strip()

    tmp_file = tmp_path / "koality_config.yaml"
    tmp_file.write_text(content)

    config = Config.from_yaml(tmp_file.read_text())
    executor = CheckExecutor(config=config, duckdb_client=duckdb_client)
    result_dict = executor.run()

    # Metric name should match VALUE_outlier_iqr_both_1_5
    metric_name = "VALUE_outlier_iqr_both_1_5"
    result_metrics = {item["METRIC_NAME"]: item for item in result_dict}
    assert metric_name in result_metrics
    item = result_metrics[metric_name]
    assert item["VALUE"] == 101.0
    assert item["LOWER_THRESHOLD"] == -111.875
    assert item["UPPER_THRESHOLD"] == 189.125
    assert item["RESULT"] == "SUCCESS"
    assert not executor.check_failed


@pytest.mark.integration
def test_cached_missing_data_marks_every_check_failed(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Checks that reuse a cached missing-data result get status FAIL, not NOT_EXECUTED."""
    duckdb_client.execute("CREATE TABLE t AS SELECT DATE '2024-01-01' AS d, 1 AS id")
    config = Config.model_validate(
        {
            "name": "cache",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {"filters": {"d": {"column": "d", "value": "2024-01-02", "type": "date"}}},
            "check_bundles": [
                {
                    "name": "b",
                    "defaults": {"table": "t"},
                    "checks": [
                        {"check_type": "CountCheck", "check_column": "*", "lower_threshold": 1},
                        {"check_type": "NullRatioCheck", "check_column": "id", "upper_threshold": 0},
                    ],
                },
            ],
        },
    )
    executor = CheckExecutor(config=config, duckdb_client=duckdb_client)
    executor.run()

    assert [check.status for check in executor.checks] == ["FAIL", "FAIL"]


@pytest.mark.integration
def test_data_exists_cache_distinguishes_check_specific_queries(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """An IqrOutlierCheck's result must not be reused for other checks on the same data.

    Of a day of only NULLs, its own: without values the days before, an ERROR
    (https://github.com/ottogroup/koality/issues/886).
    """
    duckdb_client.execute(
        "CREATE TABLE t AS SELECT DATE '2024-01-01' AS d, NULL::DOUBLE AS x, i AS id FROM range(3) t(i)",
    )
    config = Config.model_validate(
        {
            "name": "cache",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {"filters": {"d": {"column": "d", "value": "2024-01-01", "type": "date"}}},
            "check_bundles": [
                {
                    "name": "b",
                    "defaults": {"table": "t"},
                    "checks": [
                        {
                            "check_type": "IqrOutlierCheck",
                            "check_column": "x",
                            "interval_days": 1,
                            "how": "both",
                            "iqr_factor": 1.5,
                            "min_history": 1,
                        },
                        {"check_type": "CountCheck", "check_column": "*", "lower_threshold": 3},
                    ],
                },
            ],
        },
    )
    executor = CheckExecutor(config=config, duckdb_client=duckdb_client)
    executor.run()

    assert [check.status for check in executor.checks] == ["ERROR", "SUCCESS"]


@pytest.mark.integration
def test_extra_info_from_yaml_appears_in_failure_message(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """extra_info and date_info set in YAML are part of the failure message."""
    config = Config.from_yaml(
        dedent(
            """
            name: extra-info
            database_setup: ""
            database_accessor: ""
            defaults: {}
            check_bundles:
              - name: b
                checks:
                  - check_type: CountCheck
                    table: dummy_table
                    check_column: "*"
                    upper_threshold: 10
                    extra_info: "Ask the data team."
                    date_info: "daily load"
            """,
        ),
    )
    executor = CheckExecutor(config=config, duckdb_client=duckdb_client)
    executor.run()

    message = executor.get_failed_checks_msg()
    assert "(daily load)" in message
    assert message.endswith("Ask the data team.")


def test_a_missing_table_is_in_the_failure_messages(tmp_path: Path) -> None:
    """A missing table found by a check's query is logged and written to log_path, grouped by table.

    Here a SchemaCheck's, whose data check doesn't read the table (https://github.com/ottogroup/koality/issues/211).
    """
    conn = duckdb.connect(":memory:")
    conn.execute("CREATE TABLE orders AS SELECT 'S1' AS shop, DATE '2024-01-01' AS d")
    log_path = tmp_path / "failed.log"
    checks = [
        {
            "check_type": "SchemaCheck",
            "table": "returns",
            "expected": {"a": "INTEGER"},
            "upper_threshold": 0,
            "filters": {"shop": {"column": "shop", "value": shop, "type": "identifier"}},
        }
        for shop in ("S1", "S2")
    ]
    config = Config.model_validate(
        {
            "name": "missing-table",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {"log_path": str(log_path), "filters": {"d": {"column": "d", "value": "2024-01-01"}}},
            "check_bundles": [{"name": "b", "checks": checks}],
        },
    )
    executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)

    results = executor.run()

    assert [(result["METRIC_NAME"], result["RESULT"]) for result in results] == [("table_exists", "FAIL")] * 2
    assert executor.get_failed_checks_msg() == "Table returns not found for: shop=S1, shop=S2"
    assert log_path.read_text().splitlines()[1:] == ["Table returns not found for: shop=S1, shop=S2"]


def _count_config(
    log_path: Path,
    lower_threshold: int,
    log_mode: str = "overwrite",
    database_setup: str = "",
) -> Config:
    return Config.model_validate(
        {
            "name": "log-path",
            "database_setup": database_setup,
            "database_accessor": "",
            "defaults": {
                "log_path": str(log_path),
                "log_mode": log_mode,
                "filters": {"d": {"column": "d", "value": "2024-01-01", "type": "date"}},
            },
            "check_bundles": [
                {
                    "name": "b",
                    "checks": [
                        {
                            "check_type": "CountCheck",
                            "table": "orders",
                            "check_column": "*",
                            "lower_threshold": lower_threshold,
                        },
                    ],
                },
            ],
        },
    )


def test_a_run_without_failures_removes_an_earlier_log_file(tmp_path: Path) -> None:
    """The log file exists exactly when the latest run had failures: a run without removes an earlier run's.

    It reported the earlier run's failures as the latest's (https://github.com/ottogroup/koality/issues/198).
    """
    conn = duckdb.connect(":memory:")
    conn.execute("CREATE TABLE orders AS SELECT DATE '2024-01-01' AS d")
    log_path = tmp_path / "failed.log"

    CheckExecutor(_count_config(log_path, 2), duckdb_client=conn, send_alerts=False).run()
    assert "Metric row_count failed" in log_path.read_text()

    CheckExecutor(_count_config(log_path, 1), duckdb_client=conn, send_alerts=False).run()
    assert not log_path.exists()


def test_a_directory_at_log_path_is_refused_and_left(tmp_path: Path) -> None:
    """A directory given as log_path by mistake is refused before the run, not removed by it.

    https://github.com/ottogroup/koality/issues/556
    """
    conn = duckdb.connect(":memory:")
    conn.execute("CREATE TABLE orders AS SELECT DATE '2024-01-01' AS d")

    with pytest.raises(KoalityError, match="it's a directory"):
        CheckExecutor(_count_config(tmp_path, 1), duckdb_client=conn, send_alerts=False)

    assert tmp_path.is_dir()


def _skip_unless_modes_stop_writing(*, of_a_directory: bool) -> None:
    """Skip a test of a mode (chmod) that doesn't stop this user: root, or a directory's on Windows.

    Windows takes a file's read-only attribute (what chmod 0o444 sets), but ignores a directory's for writing in it.
    """
    if os.name == "nt":
        if of_a_directory:
            pytest.skip("Windows ignores a directory's read-only attribute")
    elif os.geteuid() == 0:
        pytest.skip("file modes don't stop root from writing")


@pytest.mark.parametrize(
    "problem",
    ["missing directory", "file as directory", "read-only directory", "read-only file", "locked directory"],
)
def test_a_log_path_that_can_t_be_written_fails_before_the_run(
    tmp_path: Path,
    problem: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Not only when a run with failed checks writes it (https://github.com/ottogroup/koality/issues/556)."""
    if problem in ("read-only directory", "read-only file", "locked directory"):
        _skip_unless_modes_stop_writing(of_a_directory=problem != "read-only file")
    log_path = tmp_path / "missing" / "failed.log"
    if problem == "file as directory":
        log_path = tmp_path / "file" / "failed.log"
        log_path.parent.write_text("not a directory\n")
    elif problem == "read-only file":
        log_path = tmp_path / "failed.log"
        log_path.write_text("the latest run's failures\n")
        log_path.chmod(0o444)
    elif problem == "read-only directory":
        log_path = tmp_path / "readonly" / "failed.log"
        log_path.parent.mkdir()
        log_path.parent.chmod(0o555)
    elif problem == "locked directory":
        # One that can't be searched, whose is_dir() raises before Python 3.14
        log_path = tmp_path / "locked" / "failed.log"
        log_path.parent.mkdir()
        log_path.parent.chmod(0o000)
    try:
        with pytest.raises(KoalityError, match=f"log_path '{re.escape(str(log_path))}' can't be written"):
            CheckExecutor(_count_config(log_path, 1000), send_alerts=False)
    finally:
        if problem in ("read-only directory", "locked directory"):
            log_path.parent.chmod(0o755)
        elif problem == "read-only file":
            log_path.chmod(0o644)
    # Without trying to write the run's error to it
    assert "Could not write the log file" not in caplog.text
    assert CheckExecutor(_count_config(log_path, 1000), send_alerts=False, writes_log=False).log_path is None


def test_a_run_without_failures_removes_an_earlier_log_file_if_persisting_fails(tmp_path: Path) -> None:
    """The log file is written or removed also if persisting the results fails, which is still raised."""
    conn = duckdb.connect(":memory:")
    conn.execute("CREATE TABLE orders AS SELECT DATE '2024-01-01' AS d")
    log_path = tmp_path / "failed.log"
    log_path.write_text("Metric row_count failed")
    config = _count_config(log_path, 1)
    config.defaults.result_table = "results"
    executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)

    def failing() -> None:
        msg = "Could not persist results to missing_catalog.main.results"
        raise DatabaseError(msg)

    executor.load_to_database = failing

    with pytest.raises(DatabaseError, match="missing_catalog"):
        executor.run()

    assert not log_path.exists()


@pytest.mark.parametrize("log_mode", ["overwrite", "append"])
def test_a_writable_log_file_in_a_read_only_directory(tmp_path: Path, log_mode: str) -> None:
    """Overwritten, a run without failures removes the file, which the directory must allow; appended, it needn't."""
    _skip_unless_modes_stop_writing(of_a_directory=True)
    log_path = tmp_path / "logs" / "failed.log"
    log_path.parent.mkdir()
    log_path.write_text("the latest run's failures\n")
    log_path.parent.chmod(0o555)
    try:
        if log_mode == "overwrite":
            with pytest.raises(KoalityError, match=r"its directory .* can't be written"):
                CheckExecutor(_count_config(log_path, 1, log_mode), send_alerts=False)
        else:
            assert CheckExecutor(_count_config(log_path, 1, log_mode), send_alerts=False).log_path == str(log_path)
    finally:
        log_path.parent.chmod(0o755)


def test_a_log_file_that_can_t_be_written_after_persisting_failed_leaves_that_error(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The run raises the persisting error; the log file's is logged (https://github.com/ottogroup/koality/issues/556)."""
    conn = duckdb.connect(":memory:")
    conn.execute("CREATE TABLE orders AS SELECT DATE '2024-01-01' AS d")
    log_path = tmp_path / "failed.log"
    executor = CheckExecutor(_count_config(log_path, 1000), duckdb_client=conn, send_alerts=False)

    def failing() -> None:
        msg = "Could not persist results to dqm_results"
        raise DatabaseError(msg)

    def not_writable(*_: object) -> None:
        raise PermissionError(13, "Permission denied", str(log_path))

    executor.persist_results = True
    executor.load_to_database = failing
    # Not by a mode, which doesn't stop root, nor Windows for a directory
    monkeypatch.setattr("koality.executor._write_log_block", not_writable)

    with pytest.raises(DatabaseError, match="Could not persist results"):
        executor.run()

    assert f"Could not write the log file '{log_path}'" in caplog.text


def test_a_log_file_that_can_t_be_written_fails_a_run_called_while_handling_an_error(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """E.g. a run in a caller's except block: still the log file's error (https://github.com/ottogroup/koality/issues/556)."""
    conn = duckdb.connect(":memory:")
    conn.execute("CREATE TABLE orders AS SELECT DATE '2024-01-01' AS d")
    executor = CheckExecutor(_count_config(tmp_path / "failed.log", 1000), duckdb_client=conn, send_alerts=False)

    def failing(*_: object) -> None:
        raise PermissionError(13, "Permission denied")

    monkeypatch.setattr("koality.executor._write_log_block", failing)
    msg = "the caller's own"
    try:
        raise RuntimeError(msg)  # noqa: TRY301
    except RuntimeError:
        with pytest.raises(KoalityError, match="Could not write the log file"):
            executor.run()


HEADER = re.compile(r'\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ koality "log-path": (.*)')


def _blocks(log_path: Path) -> list[list[str]]:
    """Return the log file's blocks, each as its status (from the header) and the messages after it."""
    blocks = []
    for block in log_path.read_text().split("\n\n"):
        header, *messages = block.strip("\n").splitlines()
        match = HEADER.fullmatch(header)
        assert match, header
        blocks.append([match[1], *messages])
    return blocks


def test_a_failed_run_writes_a_header_and_its_messages(tmp_path: Path) -> None:
    """The block starts with when, which configuration and the run's result, then a line per message."""
    conn = duckdb.connect(":memory:")
    conn.execute("CREATE TABLE orders AS SELECT DATE '2024-01-01' AS d")
    log_path = tmp_path / "failed.log"

    CheckExecutor(_count_config(log_path, 2), duckdb_client=conn, send_alerts=False).run()

    assert log_path.read_text().endswith("\n")
    ((status, message),) = _blocks(log_path)
    assert status == "FAIL (1 checks, 1 failed, 0 errored)"
    assert message.startswith("ALL: Metric row_count failed on 2024-01-01 for orders.")


def test_an_errored_run_overwrites_an_earlier_log_file(tmp_path: Path) -> None:
    """A run that stops before its checks (here: database_setup fails) writes so, with only the error's type.

    An earlier run's file reported its failures as the latest's (https://github.com/ottogroup/koality/issues/301).
    """
    log_path = tmp_path / "failed.log"
    log_path.write_text("an earlier run's failures\n")

    with pytest.raises(duckdb.Error):
        CheckExecutor(_count_config(log_path, 1, database_setup="SELECT secret FROM nowhere"), send_alerts=False)

    ((status,),) = _blocks(log_path)
    assert status == ("ERROR: the run failed with CatalogException before its checks had results (see the run's log)")
    assert "secret" not in log_path.read_text()


def test_append_mode_adds_a_block_per_run(tmp_path: Path) -> None:
    """With log_mode append, every run adds its block, also one without failures, and an errored one."""
    conn = duckdb.connect(":memory:")
    conn.execute("CREATE TABLE orders AS SELECT DATE '2024-01-01' AS d")
    log_path = tmp_path / "runs.log"

    CheckExecutor(_count_config(log_path, 2, "append"), duckdb_client=conn, send_alerts=False).run()
    CheckExecutor(_count_config(log_path, 1, "append"), duckdb_client=conn, send_alerts=False).run()
    with pytest.raises(duckdb.Error):
        CheckExecutor(_count_config(log_path, 1, "append", database_setup="SELECT 1 FROM nowhere"), send_alerts=False)

    blocks = _blocks(log_path)
    assert [block[0] for block in blocks] == [
        "FAIL (1 checks, 1 failed, 0 errored)",
        "PASS (1 checks)",
        "ERROR: the run failed with CatalogException before its checks had results (see the run's log)",
    ]
    assert blocks[0][1].startswith("ALL: Metric row_count failed")


def test_append_mode_starts_a_block_after_a_file_without_a_final_newline(tmp_path: Path) -> None:
    """A file written before (e.g. by an older koality, without a final newline) is kept apart by a blank line."""
    conn = duckdb.connect(":memory:")
    conn.execute("CREATE TABLE orders AS SELECT DATE '2024-01-01' AS d")
    log_path = tmp_path / "runs.log"
    log_path.write_text("an older run's failure")

    CheckExecutor(_count_config(log_path, 1, "append"), duckdb_client=conn, send_alerts=False).run()

    earlier, block = log_path.read_text().split("\n\n")
    assert earlier == "an older run's failure"
    assert HEADER.fullmatch(block.strip("\n"))[1] == "PASS (1 checks)"


def test_an_interrupted_setup_writes_so(tmp_path: Path) -> None:
    """Ctrl+C before the checks had results writes INTERRUPTED, not an earlier run's failures or an ERROR."""
    log_path = tmp_path / "failed.log"
    log_path.write_text("an earlier run's failures\n")

    with patch("koality.executor.load_extensions", side_effect=KeyboardInterrupt), pytest.raises(KeyboardInterrupt):
        CheckExecutor(_count_config(log_path, 1), send_alerts=False)

    assert _blocks(log_path) == [["INTERRUPTED: the run was interrupted before its checks had results"]]


def test_an_executor_without_writes_log_keeps_the_log_file(tmp_path: Path) -> None:
    """One not created to run the checks (e.g. for find_missing_columns) leaves the run's file, setup failing or not.

    Its failing setup replaced it (https://github.com/ottogroup/koality/issues/303).
    """
    log_path = tmp_path / "failed.log"
    log_path.write_text("the latest run's failures\n")
    conn = duckdb.connect(":memory:")
    conn.execute("CREATE TABLE orders AS SELECT DATE '2024-01-01' AS d")

    with pytest.raises(duckdb.Error):
        CheckExecutor(_count_config(log_path, 1, database_setup="SELECT 1 FROM nowhere"), writes_log=False)
    CheckExecutor(_count_config(log_path, 1), duckdb_client=conn, send_alerts=False, writes_log=False).run()
    executor = CheckExecutor(_count_config(log_path, 1), duckdb_client=conn, send_alerts=False, writes_log=False)
    with patch.object(executor, "execute_checks", side_effect=RuntimeError), pytest.raises(RuntimeError):
        executor.run()

    assert log_path.read_text() == "the latest run's failures\n"


def test_the_log_file_is_written_to_the_executors_log_path(tmp_path: Path) -> None:
    """`executor.log_path` set after creating it is where its run writes, also its run error, or None for nowhere.

    The block went to `defaults.log_path`, or a file named `None` without one
    (https://github.com/ottogroup/koality/issues/309).
    """
    conn = duckdb.connect(":memory:")
    conn.execute("CREATE TABLE orders AS SELECT DATE '2024-01-01' AS d")
    config_path, mine, errors = tmp_path / "config.log", tmp_path / "mine.log", tmp_path / "errors.log"

    executor = CheckExecutor(_count_config(config_path, 2), duckdb_client=conn, send_alerts=False)
    executor.log_path = str(mine)
    executor.run()
    executor = CheckExecutor(_count_config(config_path, 2), duckdb_client=conn, send_alerts=False)
    executor.log_path = str(errors)
    with patch.object(executor, "execute_checks", side_effect=RuntimeError), pytest.raises(RuntimeError):
        executor.run()
    executor = CheckExecutor(_count_config(config_path, 2), duckdb_client=conn, send_alerts=False)
    executor.log_path = None
    with patch.object(executor, "execute_checks", side_effect=RuntimeError), pytest.raises(RuntimeError):
        executor.run()

    assert sorted(path.name for path in tmp_path.iterdir()) == ["errors.log", "mine.log"]
    assert _blocks(mine)[0][0] == "FAIL (1 checks, 1 failed, 0 errored)"
    assert _blocks(errors) == [
        ["ERROR: the run failed with RuntimeError before its checks had results (see the run's log)"],
    ]


def test_a_second_run_of_an_executor_writes_its_log_file(tmp_path: Path) -> None:
    """A second run's log file has its own block: one check, not the first run's again."""
    conn = duckdb.connect(":memory:")
    conn.execute("CREATE TABLE orders AS SELECT DATE '2024-01-01' AS d")
    log_path = tmp_path / "failed.log"
    executor = CheckExecutor(_count_config(log_path, 2), duckdb_client=conn, send_alerts=False)

    executor.run()
    executor.run()

    assert _blocks(log_path)[0][0] == "FAIL (1 checks, 1 failed, 0 errored)"


def test_an_executor_runs_again_afresh() -> None:
    """A second run has this run's checks, results and data only (https://github.com/ottogroup/koality/issues/212).

    Its checks were added to the first run's, so they counted twice, the report raised, and alerts weren't sent; its
    missing data was the first run's.
    """
    conn = duckdb.connect(":memory:")
    conn.execute("CREATE TABLE orders (d DATE)")
    executor = CheckExecutor(
        _count_config(Path("unused.log"), 1),
        duckdb_client=conn,
        send_alerts=False,
        writes_log=False,
    )

    executor.run()
    first = render(executor, "json")
    conn.execute("INSERT INTO orders VALUES (DATE '2024-01-01')")
    executor.run()

    assert len(executor.checks) == len(executor.result_dicts) == 1
    assert (executor.check_failed, executor.check_errored) == (False, False)
    assert executor.result_dicts[0]["METRIC_NAME"] == "row_count"
    assert json.loads(first)["checks"][0]["metric"] == "data_exists"
    assert json.loads(render(executor, "json"))["checks"][0]["result"] == "SUCCESS"


@pytest.mark.parametrize("step", ["_instantiate_checks", "fetch_data_into_memory", "_run_checks"])
def test_a_run_that_raises_is_errored(step: str) -> None:
    """A run that raises before its checks have results reads as errored, also after a clean run.

    Its flags used to read False, as for a clean run (https://github.com/ottogroup/koality/issues/322).
    """
    conn = duckdb.connect(":memory:")
    conn.execute("ATTACH ':memory:' AS src")
    conn.execute("CREATE TABLE src.orders AS SELECT DATE '2024-01-01' AS d")
    config = _count_config(Path("unused.log"), 1).model_copy(update={"database_accessor": "src"})
    executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False, writes_log=False)
    executor.run()
    assert (executor.check_failed, executor.check_errored) == (False, False)

    with patch.object(CheckExecutor, step, side_effect=RuntimeError("boom")), pytest.raises(RuntimeError):
        executor.run()

    assert (executor.check_failed, executor.check_errored) == (True, True)
    assert executor.result_dicts == []


def test_a_run_has_the_day_it_started(monkeypatch: pytest.MonkeyPatch) -> None:
    """A run's relative dates, results' DATE, missing data messages, adaptive history and report have one day.

    The run's, not the clock's when each is asked for (https://github.com/ottogroup/koality/issues/464). The run's days
    are long past, so anything that took today again would show today's date.
    """
    client = duckdb.connect(":memory:")
    client.execute("CREATE TABLE orders AS SELECT DATE '2024-01-09' AS d, i FROM range(3) t(i)")
    config = Config.model_validate(
        {
            "name": "one_day",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {"result_table": "dqm_results", "lower_threshold": 1},
            "check_bundles": [
                {
                    "name": "orders",
                    "defaults": {"table": "orders", "check_column": "*"},
                    "checks": [
                        {"check_type": "CountCheck", "adaptive_thresholds": {"min_history": 3}},
                        {
                            "check_type": "CountCheck",
                            "metric_name": "yesterdays_count",
                            "filters": {"d": {"column": "d", "type": "date", "value": "yesterday"}},
                        },
                        {
                            "check_type": "CountCheck",
                            "metric_name": "todays_count",
                            "filters": {"d": {"column": "d", "type": "date", "value": "today"}},
                        },
                    ],
                },
            ],
        },
    )
    executor = CheckExecutor(config, duckdb_client=client, writes_log=False, send_alerts=False)
    # The history: a count of 3 on each of the three days before
    for day in (7, 8, 9):
        monkeypatch.setattr("koality.executor.run_day", lambda day=day: dt.date(2024, 1, day))
        executor.run()

    monkeypatch.setattr("koality.executor.run_day", lambda: dt.date(2024, 1, 10))
    executor.run()

    records = check_records(executor)
    assert [record["date"] for record in records] == ["2024-01-10", "2024-01-09", "2024-01-10"]
    assert [record["result"] for record in records] == ["SUCCESS", "SUCCESS", "FAIL"]
    # From the history of the days before the run's day
    assert (records[0]["lower_threshold"], records[0]["upper_threshold"]) == (3, 3)
    assert records[2]["message"].startswith("No data in orders on 2024-01-10 for:")
    # Each run's rows (a check without data as data_exists), also if two runs got the same INSERT_TIMESTAMP
    persisted = client.execute("SELECT CAST(DATE AS VARCHAR) FROM dqm_results").fetchall()
    expected = [(f"2024-01-{run - offset:02}",) for run in (7, 8, 9, 10) for offset in (0, 1, 0)]
    assert sorted(persisted) == sorted(expected)
