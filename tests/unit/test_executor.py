# Copyright (c) 2026 koality maintainers
"""Unit tests for CheckExecutor."""

import logging
import math
from pathlib import Path
from textwrap import dedent
from typing import Any

import duckdb
import pytest

from koality.backends import DuckDBBackend
from koality.checks import CountCheck, NullRatioCheck
from koality.exceptions import DatabaseError
from koality.executor import CheckExecutor, _filter_key, aggregate_staging, create_checks
from koality.models import Config


@pytest.fixture
def minimal_config(tmp_path: Path) -> Config:
    """Create a minimal config for testing."""
    content = dedent(
        f"""
        name: minimal-config

        database_setup: ""
        database_accessor: ""

        defaults:
          monitor_only: False
          log_path: {tmp_path}/message.txt

        check_bundles:
          - name: bundle-1
            defaults:
              check_type: CountCheck
              filters:
                shop_id:
                  column: shop_code
                  type: identifier
              table: test_table
              check_column: "*"
              lower_threshold: 0
              upper_threshold: 1000
            checks:
              - filters:
                  shop_id: SHOP001
              - filters:
                  shop_id: SHOP002
              - filters:
                  shop_id: SHOP003
        """,
    ).strip()
    return Config.from_yaml(content)


@pytest.mark.unit
def test_cache_key_generation() -> None:
    """Test that cache keys are generated correctly for check instances."""
    # Create two check instances with same parameters
    check1 = NullRatioCheck(
        database_accessor="project.dataset",
        database_provider=None,
        table="test_table",
        check_column="value",
        filters={
            "date": {"column": "DATE", "value": "2023-01-01", "type": "date"},
            "shop": {"column": "shop_code", "value": "SHOP001", "type": "identifier"},
        },
    )

    check2 = NullRatioCheck(
        database_accessor="project.dataset",
        database_provider=None,
        table="test_table",
        check_column="other_value",  # Different column, but same dataset
        filters={
            "date": {"column": "DATE", "value": "2023-01-01", "type": "date"},
            "shop": {"column": "shop_code", "value": "SHOP001", "type": "identifier"},
        },
    )

    # Create a check with different date
    check3 = NullRatioCheck(
        database_accessor="project.dataset",
        database_provider=None,
        table="test_table",
        check_column="value",
        filters={
            "date": {"column": "DATE", "value": "2023-01-02", "type": "date"},
            "shop": {"column": "shop_code", "value": "SHOP001", "type": "identifier"},
        },
    )

    # Generate cache keys
    key1 = CheckExecutor._get_dataset_cache_key(check1)  # noqa: SLF001
    key2 = CheckExecutor._get_dataset_cache_key(check2)  # noqa: SLF001
    key3 = CheckExecutor._get_dataset_cache_key(check3)  # noqa: SLF001

    # Checks 1 and 2 should have the same cache key (same dataset)
    assert key1 == key2

    # Check 3 should have a different cache key (different date)
    assert key1 != key3


@pytest.mark.unit
def test_cache_key_with_no_filters() -> None:
    """Test cache key generation when no filters are present."""
    check = CountCheck(
        database_accessor="project.dataset",
        database_provider=None,
        table="test_table",
        check_column="*",
        filters={},
    )

    key = CheckExecutor._get_dataset_cache_key(check)  # noqa: SLF001

    # Should return a valid tuple
    assert isinstance(key, tuple)
    assert key[0] == "test_table"
    assert key[1] == "project.dataset"
    assert key[2] is None  # No date filter
    assert key[3] == frozenset()  # Empty filters


@pytest.mark.unit
def test_yaml_parsing_infinite_thresholds(tmp_path: Path) -> None:
    """Test that YAML parsing correctly handles .inf and -.inf threshold values."""
    content = dedent(
        f"""
        name: test-infinite-thresholds

        database_setup: ""
        database_accessor: ""

        defaults:
          monitor_only: False
          log_path: {tmp_path}/message.txt

        check_bundles:
          - name: test-bundle
            defaults:
              check_type: CountCheck
              filters:
                shop_id:
                  column: shop_code
                  type: identifier
              table: test_table
              check_column: "*"
            checks:
              - filters:
                  shop_id: TEST001
                lower_threshold: -.inf
                upper_threshold: .inf
              - filters:
                  shop_id: TEST002
                lower_threshold: 0
                upper_threshold: .inf
              - filters:
                  shop_id: TEST003
                lower_threshold: -.inf
                upper_threshold: 100
        """,
    ).strip()

    config = Config.from_yaml(content)

    # Verify that the config was parsed successfully
    assert config.name == "test-infinite-thresholds"
    assert len(config.check_bundles) == 1
    bundle = config.check_bundles[0]
    assert len(bundle.checks) == 3

    # Verify first check has both infinite thresholds
    check1 = bundle.checks[0]
    assert check1.lower_threshold == -math.inf
    assert check1.upper_threshold == math.inf

    # Verify second check has infinite upper threshold
    check2 = bundle.checks[1]
    assert check2.lower_threshold == 0
    assert check2.upper_threshold == math.inf

    # Verify third check has infinite lower threshold
    check3 = bundle.checks[2]
    assert check3.lower_threshold == -math.inf


@pytest.mark.unit
def test_bundle_monitor_only_propagation() -> None:
    """Test that monitor_only set in bundle defaults is applied to checks."""
    content = dedent(
        """
        name: test-monitor-only

        database_setup: ""
        database_accessor: ""

        defaults:
          monitor_only: False

        check_bundles:
          - name: bundle-monitor
            defaults:
              check_type: CountCheck
              filters:
                shop_id:
                  column: shop_code
                  type: identifier
              table: test_table
              check_column: "*"
              monitor_only: True
            checks:
              - filters:
                  shop_id: TEST001
        """,
    ).strip()

    config = Config.from_yaml(content)
    bundle = config.check_bundles[0]
    # bundle default should be True
    assert bundle.defaults.monitor_only is True
    # check should inherit monitor_only from bundle defaults
    check = bundle.checks[0]
    assert check.monitor_only is True


@pytest.mark.unit
def test_check_level_monitor_only_overrides_bundle() -> None:
    """Test that a check-level monitor_only setting overrides bundle defaults."""
    content = dedent(
        """
        name: test-check-monitor-only

        database_setup: ""
        database_accessor: ""

        defaults:
          monitor_only: False

        check_bundles:
          - name: bundle-monitor-override
            defaults:
              check_type: CountCheck
              filters:
                shop_id:
                  column: shop_code
                  type: identifier
              table: test_table
              check_column: "*"
              monitor_only: False
            checks:
              - filters:
                  shop_id: TEST001
                monitor_only: True
        """,
    ).strip()

    config = Config.from_yaml(content)
    bundle = config.check_bundles[0]
    assert bundle.defaults.monitor_only is False
    check = bundle.checks[0]
    assert check.monitor_only is True


@pytest.mark.unit
def test_verbose_mode_logs_query(caplog: pytest.LogCaptureFixture) -> None:
    """Test that verbose=True causes the SQL query to be logged at DEBUG level."""
    content = dedent(
        """
        name: test-verbose

        database_setup: ""
        database_accessor: ""

        defaults:
          monitor_only: True

        check_bundles:
          - name: bundle-verbose
            checks:
              - check_type: CountCheck
                table: test_table
                check_column: "*"
                lower_threshold: 0
                upper_threshold: 1000
        """,
    ).strip()

    config = Config.from_yaml(content)
    conn = duckdb.connect(":memory:")
    conn.execute("CREATE TABLE test_table (id INTEGER)")
    conn.execute("INSERT INTO test_table VALUES (1), (2), (3)")

    with caplog.at_level(logging.DEBUG, logger="koality.executor"):
        executor = CheckExecutor(config=config, duckdb_client=conn, verbose=True)
        executor.run()

    query_logs = [r.message for r in caplog.records if "Query" in r.message]
    assert query_logs, "Expected at least one DEBUG log containing the SQL query"
    assert any("SELECT" in msg for msg in query_logs)


@pytest.mark.unit
def test_verbose_mode_off_does_not_log_query(caplog: pytest.LogCaptureFixture) -> None:
    """Test that verbose=False (default) does not emit DEBUG query logs."""
    content = dedent(
        """
        name: test-no-verbose

        database_setup: ""
        database_accessor: ""

        defaults:
          monitor_only: True

        check_bundles:
          - name: bundle-no-verbose
            checks:
              - check_type: CountCheck
                table: test_table
                check_column: "*"
                lower_threshold: 0
                upper_threshold: 1000
        """,
    ).strip()

    config = Config.from_yaml(content)
    conn = duckdb.connect(":memory:")
    conn.execute("CREATE TABLE test_table (id INTEGER)")
    conn.execute("INSERT INTO test_table VALUES (1)")

    with caplog.at_level(logging.DEBUG, logger="koality.executor"):
        executor = CheckExecutor(config=config, duckdb_client=conn)
        executor.run()

    query_logs = [r.message for r in caplog.records if "Query" in r.message]
    assert not query_logs, "Expected no DEBUG query logs when verbose=False"


@pytest.mark.unit
def test_config_verbose_mode_logs_query(caplog: pytest.LogCaptureFixture) -> None:
    """Test that defaults.verbose=True enables query logging without a CLI flag override."""
    content = dedent(
        """
        name: test-config-verbose

        database_setup: ""
        database_accessor: ""

        defaults:
          monitor_only: True
          verbose: True

        check_bundles:
          - name: bundle-config-verbose
            checks:
              - check_type: CountCheck
                table: test_table
                check_column: "*"
                lower_threshold: 0
                upper_threshold: 1000
        """,
    ).strip()

    config = Config.from_yaml(content)
    conn = duckdb.connect(":memory:")
    conn.execute("CREATE TABLE test_table (id INTEGER)")
    conn.execute("INSERT INTO test_table VALUES (1), (2), (3)")

    with caplog.at_level(logging.DEBUG, logger="koality.executor"):
        executor = CheckExecutor(config=config, duckdb_client=conn)
        executor.run()

    query_logs = [r.message for r in caplog.records if "Query" in r.message]
    assert query_logs, "Expected DEBUG query logs when defaults.verbose=True"


@pytest.mark.unit
def test_filter_key_is_hashable_for_list_values() -> None:
    """IN / NOT IN filters have list values; their key must still be hashable (and equal for equal filters)."""
    filters = {"shop": {"column": "shop", "value": ["O'Brien", "B"], "operator": "IN", "type": "other"}}

    key = _filter_key(filters)

    assert {key} == {_filter_key({"shop": {**filters["shop"], "value": ["O'Brien", "B"]}})}
    assert dict(dict(key)["shop"])["value"] == ("O'Brien", "B")


@pytest.mark.unit
def test_missing_data_messages_are_grouped_by_table_and_date() -> None:
    """Missing data (and missing table) messages are grouped, also with a colon in the table or date; others stay."""
    executor = CheckExecutor.__new__(CheckExecutor)  # The grouping needs no config or connection
    messages = [
        "No data in orders on 2024-01-01 for: shop=S2",
        "No data in orders on 2024-01-01 for: shop=S1",
        "No data in orders on 2024-01-02 for: shop=S1",
        # A timestamp's colons (https://github.com/ottogroup/koality/issues/287)
        "No data in events on 2024-01-01 00:00 for: shop=S1",
        "No data in events on 2024-01-01 00:00 for: shop=S2",
        'No data in "db:x".events on 2024-01-01 for: ALL',
        "Table returns not found for: shop=S1",
        "Table returns not found for: shop=S2",
        "shop=S1: Metric x_max failed on 2024-01-01 for orders. Value 5.0000 is not between 0 and 1.",
        # A check's failure whose identifier and extra_info look like a missing table's message
        "Table 5: Metric x_max failed on 2024-01-01 for orders. Escalate if not found for: 2 days",
        # Not of the expected shape (no identifiers): left as it is, not dropped
        "No data in orders",
    ]

    grouped = executor._aggregate_checks_msgs(messages)  # noqa: SLF001

    assert sorted(grouped) == sorted(
        [
            "No data in orders on 2024-01-01 for: shop=S1, shop=S2",
            "No data in orders on 2024-01-02 for: shop=S1",
            "No data in events on 2024-01-01 00:00 for: shop=S1, shop=S2",
            'No data in "db:x".events on 2024-01-01 for: ALL',
            "Table returns not found for: shop=S1, shop=S2",
            "shop=S1: Metric x_max failed on 2024-01-01 for orders. Value 5.0000 is not between 0 and 1.",
            "Table 5: Metric x_max failed on 2024-01-01 for orders. Escalate if not found for: 2 days",
            "No data in orders",
        ],
    )


@pytest.mark.unit
def test_aggregate_staging_groups_the_aggregate_checks_by_table_and_filters() -> None:
    """One staged row per table and filters, of the checks with a source aggregate only (https://github.com/ottogroup/koality/issues/238)."""
    day = {"day": {"column": "d", "value": "2024-01-10", "type": "date"}}
    other_day = {"day": {"column": "d", "value": "2024-01-11", "type": "date"}}
    config = Config.model_validate(
        {
            "name": "aggregates",
            "database_setup": "",
            "database_accessor": "src",
            "defaults": {"table": "orders", "filters": day, "aggregate_at_source": True},
            "check_bundles": [
                {
                    "name": "b",
                    "checks": [
                        {"check_type": "NullRatioCheck", "check_column": "x", "upper_threshold": 1},
                        {"check_type": "CountCheck", "check_column": "*", "filters": other_day, "lower_threshold": 1},
                        {"check_type": "QuantileCheck", "check_column": "x", "quantile": 0.5, "lower_threshold": 0},
                    ],
                },
            ],
        },
    )
    checks = create_checks(config)

    staging = aggregate_staging(checks, DuckDBBackend(duckdb.connect(), "src", None))

    assert {name: members for name, (_, members) in staging.items()} == {
        "koality_aggregates_0": [checks[0]],
        "koality_aggregates_1": [checks[1]],
    }
    assert [check.aggregate_table for check in checks] == ["koality_aggregates_0", "koality_aggregates_1", None]


class _FailingColumns:
    """A backend whose column lookup raises `error`."""

    def __init__(self, error: Exception) -> None:
        self.error = error

    def columns(self, table: str) -> list[str]:  # noqa: ARG002
        raise self.error


@pytest.mark.parametrize(
    "lookup",
    [
        lambda backend: CheckExecutor._with_existing_key_columns(  # noqa: SLF001
            "orders",
            {"columns": {"id"}, "key_columns": {"order_id"}},
            backend,
        ),
        lambda backend: CheckExecutor._columns_fetched_with(  # noqa: SLF001
            "orders",
            {"columns": {"*", "info.shop"}},
            backend,
        ),
    ],
    ids=["key columns", "struct fields next to all columns"],
)
def test_a_column_lookup_before_a_fetch_is_interrupted_or_fails(lookup: Any) -> None:  # noqa: ANN401
    """An interruption stops the run (https://github.com/ottogroup/koality/issues/393); a failure is fetched around."""
    with pytest.raises(duckdb.InterruptException):
        lookup(_FailingColumns(duckdb.InterruptException("INTERRUPT Error: Interrupted!")))
    wrapped = DatabaseError("Could not look up the columns")
    wrapped.__cause__ = duckdb.InterruptException("INTERRUPT Error: Interrupted!")
    with pytest.raises(DatabaseError):
        lookup(_FailingColumns(wrapped))

    # Not interrupted: the key columns are fetched as they are, or the struct fields avoid only the other columns
    assert lookup(_FailingColumns(duckdb.IOException("IO Error: connection lost"))) in (
        {"columns": {"id"}, "key_columns": {"order_id"}},
        [],
    )
