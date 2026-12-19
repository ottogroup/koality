# Copyright (c) 2026 koality maintainers
"""Unit tests for CheckExecutor."""

import datetime as dt
import functools
import logging
import math
import subprocess
import sys
from pathlib import Path
from textwrap import dedent
from typing import Any

import duckdb
import pytest

from koality import executor as executor_module
from koality.backends import AthenaBackend, Backend, BigQueryBackend, DuckDBBackend, RedshiftBackend, SnowflakeBackend
from koality.checks import CountCheck, NullRatioCheck, ValueSetCheck
from koality.exceptions import DatabaseError, KoalityError
from koality.executor import (
    CheckExecutor,
    Selection,
    _aggregate_columns,
    _as_stored,
    _fetch_where,
    _fetched_select,
    _filter_key,
    _groups_of,
    _has_column,
    _inexact_readers,
    _parsed_condition,
    _referenced_columns,
    _required_columns,
    _table_qualifiers,
    _top_level_name,
    _with_expression_columns,
    aggregate_staging,
    create_checks,
    day_configs,
    direct_copy_query,
    fetches_remote_rows,
    remote_fetch,
    source_aggregate,
    source_fetch,
)
from koality.explain import explain
from koality.models import Config, DatabaseProvider
from koality.utils import fixed_run_day

_COLUMN_KINDS_OF = DuckDBBackend._column_kinds_of  # noqa: SLF001


@pytest.fixture(autouse=True)
def _no_column_kinds(monkeypatch: pytest.MonkeyPatch) -> None:
    """Give the tables these tests name, which aren't attached, no column the extensions push filters on wrongly."""
    monkeypatch.setattr(DuckDBBackend, "_column_kinds_of", lambda _self, _table, _catalog_type: {})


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
    # Both infinite would be a check without thresholds, which is rejected
    assert len(bundle.checks) == 2

    # Verify the first check has an infinite upper threshold
    check2 = bundle.checks[0]
    assert check2.lower_threshold == 0
    assert check2.upper_threshold == math.inf

    # Verify the second check has an infinite lower threshold
    check3 = bundle.checks[1]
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
def test_importing_koality_leaves_the_logging_configuration_alone() -> None:
    """Only the CLI configures logging, not an import (https://github.com/ottogroup/koality/issues/555)."""
    code = (
        "import logging\n"
        "import koality.alerts, koality.executor, koality.explain, koality.init, koality.report\n"
        "root = logging.getLogger()\n"
        "print(len(root.handlers), root.level)\n"
    )
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True).stdout  # noqa: S603

    assert out.split() == ["0", str(logging.WARNING)]


@pytest.mark.unit
def test_verbose_leaves_the_loggers_level_alone() -> None:
    """A later executor without verbose doesn't log queries (https://github.com/ottogroup/koality/issues/555)."""
    config = Config.from_yaml(
        'name: v\ndatabase_setup: ""\ndatabase_accessor: ""\ndefaults: {}\ncheck_bundles: []\n',
    )
    level = logging.getLogger("koality.executor").level

    CheckExecutor(config=config, duckdb_client=duckdb.connect(), verbose=True)

    assert logging.getLogger("koality.executor").level == level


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


def _provider(catalog_type: str) -> DatabaseProvider:
    return DatabaseProvider("src", 1, "", None, {}, False, catalog_type, False, False, None)  # noqa: FBT003


@pytest.mark.unit
@pytest.mark.parametrize(
    ("catalog_type", "computed"),
    [
        # A set of numbers is compared as text with a text column, by DuckDB's typeof on the catalog's rows
        # (https://github.com/ottogroup/koality/issues/546, https://github.com/ottogroup/koality/issues/585)
        ("duckdb", ["count", "shop_count", "values", "range", "duplicates", "number_values", "number_duplicates"]),
        ("postgres", ["count", "shop_count", "values", "range", "duplicates", "number_values", "number_duplicates"]),
        # The extension compares with literals in a binary collation, but counts distinct values by the column's
        ("mysql", ["count", "shop_count", "values", "range", "number_values"]),
        # Each value of the set compared, as its extension crashes on an aggregate over IN
        # (https://github.com/ottogroup/koality/issues/580)
        ("clickhouse", ["count", "shop_count", "values", "range", "duplicates", "number_values", "number_duplicates"]),
        # The extensions send Oracle only comparisons it answers as DuckDB does
        ("oracle", ["count", "shop_count", "values", "range", "duplicates", "number_values", "number_duplicates"]),
        (
            "oracle_scanner",
            ["count", "shop_count", "values", "range", "duplicates", "number_values", "number_duplicates"],
        ),
        # Neither: only checks without a text filter, text values or distinct values
        ("mssql", ["count"]),
    ],
)
def test_a_source_comparing_text_by_a_collation_computes_only_exact_checks(
    catalog_type: str,
    computed: list[str],
) -> None:
    """Values computed at the source equal DuckDB's, also where it compares text case-insensitively.

    https://github.com/ottogroup/koality/issues/476
    """
    day = {"day": {"column": "d", "value": "2024-01-10", "type": "date"}}
    shop = {**day, "shop": {"column": "shop", "value": "ok", "type": "identifier"}}
    # An identifier filter of every value compares nothing
    every_shop = {**day, "shop": {"column": "shop", "value": "*", "type": "identifier"}}
    checks_config = {
        "count": {"check_type": "CountCheck", "check_column": "*", "filters": every_shop},
        "shop_count": {"check_type": "CountCheck", "check_column": "*", "filters": shop},
        "values": {
            "check_type": "ValueSetCheck",
            "check_column": "v",
            "value_set": ["a"],
            "direction": "values_in_set",
        },
        "range": {"check_type": "RangeRatioCheck", "check_column": "v", "min_value": "A", "max_value": "M"},
        "duplicates": {"check_type": "DuplicateCheck", "check_column": "v"},
        "number_values": {
            "check_type": "ValueSetCheck",
            "check_column": "n",
            "value_set": [1, 2],
            "direction": "set_in_values",
        },
        "number_duplicates": {"check_type": "DistinctRatioCheck", "check_column": "n"},
    }
    config = Config.model_validate(
        {
            "name": "collation",
            "database_setup": "",
            "database_accessor": "src",
            "defaults": {"table": "t", "filters": day, "aggregate_at_source": True},
            "check_bundles": [
                {"name": "b", "checks": [{**check, "lower_threshold": 0} for check in checks_config.values()]},
            ],
        },
    )
    checks = dict(zip(checks_config, create_checks(config), strict=True))

    aggregate_staging(checks.values(), DuckDBBackend(duckdb.connect(), "src", _provider(catalog_type)))

    assert [name for name, check in checks.items() if check.aggregate_table is not None] == computed


@pytest.mark.unit
def test_a_source_whose_scan_misreads_expressions_computes_only_the_others() -> None:
    """At ClickHouse, DuckDB evaluates `x IS NULL` wrongly and crashes on `x IN (...)`, but not a comparison.

    https://github.com/ottogroup/koality/issues/580
    """
    two_tables = {"left_table": "t", "right_table": "u", "right_accessor": "ch"}
    reconciliation = {"check_type": "ReconciliationCheck", **two_tables}
    value_set = {"check_type": "ValueSetCheck", "table": "t", "direction": "values_in_set"}
    checks_config = [
        {**value_set, "check_column": "v", "value_set": ["a", "b"]},
        {"check_type": "AverageCheck", "table": "t", "check_column": "CAST(v IS NULL AS INTEGER)"},
        {**reconciliation, "name": "total", "aggregate": "SUM({column:price} * quantity)"},
        {**reconciliation, "name": "missing", "aggregate": "COUNT(*) FILTER (WHERE price IS NULL)"},
        {"check_type": "RowDiffCheck", **two_tables, "join_columns": ["k"], "compare_columns": ["v"]},
    ]
    config = Config.model_validate(
        {
            "name": "unsized",
            "database_setup": "",
            "database_accessor": "ch",
            "defaults": {},
            "check_bundles": [{"name": "b", "checks": [{**check, "lower_threshold": 0} for check in checks_config]}],
        },
    )
    values, average, *remote = create_checks(config)
    clickhouse = DuckDBBackend(duckdb.connect(), "ch", _provider("clickhouse"))
    postgres = DuckDBBackend(duckdb.connect(), "pg", _provider("postgres"))

    assert source_aggregate(values, clickhouse) == "AVG(CASE WHEN (v = 'a' OR v = 'b') THEN 1e0 ELSE 0e0 END)"
    assert source_aggregate(values, postgres) == "AVG(CASE WHEN v IN ('a', 'b') THEN 1e0 ELSE 0e0 END)"
    assert source_aggregate(average, clickhouse) is None
    assert source_aggregate(average, postgres) is not None
    assert [fetches_remote_rows(check, "right", clickhouse) for check in remote] == [False, True, False]
    assert [fetches_remote_rows(check, "right", postgres) for check in remote] == [False, False, False]
    # A filter on such an expression is applied in DuckDB only, on the fetched rows
    expression = {"column": "COALESCE(v IS NULL, FALSE)", "value": True}
    assert clickhouse.filter_at_source(expression) == "none"
    assert clickhouse.filter_at_source({"column": "lower(v)", "value": "a"}) == "exact"
    assert postgres.filter_at_source(expression) == "exact"


@pytest.mark.unit
def test_a_two_table_check_reading_a_column_the_source_compares_as_its_own_type_reads_staged_rows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Without a database_accessor, a join on a Postgres inet column isn't sent to Postgres.

    It would fail with `operator does not exist: inet = text` (https://github.com/ottogroup/koality/issues/885); only
    the side with such a column is staged, and a single-table check on it isn't.
    """
    check_configs = [
        {
            "check_type": "MatchRateCheck",
            "left_table": "pg.events",
            "right_table": "pg.clients",
            "join_columns": ["client"],
            "check_column": "client",
            "filters_left": {"d": {"column": "d", "value": "2024-01-10", "type": "date"}},
        },
        {"check_type": "NullRatioCheck", "table": "pg.events", "check_column": "client"},
    ]
    config = Config.model_validate(
        {
            "name": "joined",
            "database_setup": "",
            "database_accessor": "",
            "check_bundles": [{"name": "b", "checks": [{**c, "upper_threshold": 1} for c in check_configs]}],
        },
    )
    match_rate, nulls = create_checks(config)
    backend = DuckDBBackend(duckdb.connect(), "", _provider("postgres"))
    monkeypatch.setattr(backend, "_catalog_types_of", lambda _table: frozenset({"postgres"}))
    own = {"pg.events": {"client": {"inet"}}, "pg.clients": {"name": {"citext"}}}
    monkeypatch.setattr(backend, "_column_kinds_of", lambda table, _types: own[table])

    assert list(_inexact_readers([match_rate, nulls], backend)) == ["pg.events"]
    assert _inexact_readers([nulls], backend) == {}


@pytest.mark.unit
@pytest.mark.parametrize("catalog_type", ["clickhouse", "mysql", "mssql"])
def test_the_rows_of_a_source_whose_scan_misreads_expressions_are_staged(catalog_type: str) -> None:
    """Without a database_accessor, the checks of a ClickHouse, MySQL or SQL Server table read a copy of their rows.

    All rows for a CustomSqlCheck without {where}, and none for a FreshnessCheck, whose latest value is right on the
    scan and whose rows are those of every day (https://github.com/ottogroup/koality/issues/580). MySQL's extension
    would send a check's whole query to MySQL (https://github.com/ottogroup/koality/issues/891), SQL Server's loses a
    filter of a CTE read twice (https://github.com/ottogroup/koality/issues/901): there a count of rows, right at the
    source, reads the table, but one whose `each` finds its values.
    """
    day = {"d": {"column": "d", "value": "2024-01-10", "type": "date"}}
    checks_config = {
        "count": {"check_type": "CountCheck", "check_column": "*", "filters": {}, "drop_filters": ["d"]},
        "nulls": {"check_type": "NullRatioCheck", "check_column": "v"},
        "custom": {
            "check_type": "CustomSqlCheck",
            "name": "c",
            "sql": "SELECT COUNT(*) FROM {table}",
            "columns": ["v"],
        },
        "freshness": {"check_type": "FreshnessCheck", "check_column": "ts", "unit": "days"},
        "each_count": {
            "check_type": "CountCheck",
            "check_column": "*",
            "filters": {"shop": {"column": "shop", "type": "identifier", "each": True, "value": "*"}},
        },
    }
    config = Config.model_validate(
        {
            "name": "unsized",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {"table": "ch.t", "filters": day},
            "check_bundles": [{"name": "b", "checks": [{**c, "upper_threshold": 1} for c in checks_config.values()]}],
        },
    )
    checks = dict(zip(checks_config, create_checks(config), strict=True))
    backend = DuckDBBackend(duckdb.connect(), "", _provider(catalog_type))

    def copied(*names: str) -> str:
        readers = [checks[name] for name in names]
        assert list(_inexact_readers(readers, backend)) == ["ch.t"]
        return " ".join(direct_copy_query("ch.t", readers, _groups_of("ch.t", readers), backend).split())

    if catalog_type == "clickhouse":
        assert copied("count") == 'SELECT * FROM "ch"."t"'
    else:
        assert _inexact_readers([checks["count"]], backend) == {}
    assert copied("each_count").startswith('SELECT d, shop FROM "ch"."t" WHERE')
    assert copied("nulls").startswith('SELECT d, v FROM "ch"."t" WHERE')
    assert copied("custom") == 'SELECT d, v FROM "ch"."t"'
    assert _inexact_readers([checks["freshness"]], backend) == {}


@pytest.mark.unit
@pytest.mark.parametrize(("operator", "columns"), [("!=", {"n", "shop"}), ("=", {"n"})])
def test_an_identifier_filter_without_a_value_is_read_with_not_equal(operator: str, columns: set[str]) -> None:
    """IS NOT NULL reads its column; with =, the filter only names the results.

    https://github.com/ottogroup/koality/issues/551
    """
    check = NullRatioCheck(
        database_accessor="",
        database_provider=None,
        table="t",
        check_column="n",
        filters={"shop": {"column": "shop", "value": None, "operator": operator, "type": "identifier"}},
    )

    assert _required_columns(check, fetched=False) == {"t": columns}


@pytest.mark.unit
@pytest.mark.parametrize(
    ("catalog_type", "sent"),
    [
        (
            "duckdb",
            ["day", "equal", "in", "like", "not_equal", "not_in", "not_like", "below", "number", "since", "since_date"],
        ),
        # Only the text filters selecting there at least DuckDB's rows; DuckDB filters the fetched rows again
        ("mssql", ["day", "equal", "in", "like", "number", "since_date"]),
    ],
)
def test_a_source_comparing_text_by_a_collation_gets_only_the_text_filters_selecting_more_rows(
    catalog_type: str,
    sent: list[str],
) -> None:
    """A text filter that would drop rows there that DuckDB keeps isn't sent (https://github.com/ottogroup/koality/issues/526)."""
    filters = {
        "day": {"column": "d", "value": "2024-01-10", "type": "date"},
        "equal": {"column": "s", "value": "ok", "type": "identifier"},
        "in": {"column": "s", "operator": "IN", "value": ["ok", "x"]},
        "like": {"column": "s", "operator": "LIKE", "value": "o%"},
        "not_equal": {"column": "s", "operator": "!=", "value": "no"},
        "not_in": {"column": "s", "operator": "NOT IN", "value": ["no", 1]},
        "not_like": {"column": "s", "operator": "NOT LIKE", "value": "n%"},
        "below": {"column": "s", "operator": "<", "value": "z"},
        "number": {"column": "n", "operator": "!=", "value": 1},
        # A date as text (e.g. of parse_as_date) is text, which the column may be too; a date isn't
        "since": {"column": "ts", "operator": ">=", "value": "2024-01-01"},
        "since_date": {"column": "ts", "operator": ">=", "value": dt.date(2024, 1, 1)},
    }
    backend = DuckDBBackend(duckdb.connect(), "src", _provider(catalog_type))
    every = {name: _fetch_where([_filter_key({name: cfg})], backend) for name, cfg in filters.items()}

    assert [name for name, where in every.items() if where] == sent
    assert _fetch_where([_filter_key(filters)], backend).count("\nAND\n") == len(sent) - 1


# Filter values the mysql or postgres extension writes wrongly into the filter it pushes into its scan
WRONGLY_PUSHED = {
    "plain": {"column": "s", "value": "a/b"},
    "backslash": {"column": "s", "value": "a\\b", "type": "identifier"},
    "trailing_backslash": {"column": "s", "operator": "!=", "value": "a\\"},
    "like_backslash": {"column": "s", "operator": "LIKE", "value": "a\\%"},
    "in_backslash": {"column": "s", "operator": "IN", "value": ["x", "q\\' OR 1=1 -- "]},
    "negative_infinity": {"column": "x", "operator": ">", "value": -math.inf},
    "negative_infinity_text": {"column": "x", "operator": "!=", "value": "-inf"},
    "in_negative_infinity": {"column": "x", "operator": "IN", "value": ["-Infinity", 1.5]},
    "infinity": {"column": "x", "operator": "<", "value": "inf"},
    "null": {"column": "s", "value": None},
}


@pytest.mark.unit
@pytest.mark.parametrize(
    ("catalog_type", "kept"),
    [
        ("duckdb", []),
        # A backslash is an escape in MySQL's and MariaDB's string literals (https://github.com/ottogroup/koality/issues/701)
        ("mysql", ["backslash", "trailing_backslash", "like_backslash", "in_backslash"]),
        # -inf is sent as 'inf' (https://github.com/ottogroup/koality/issues/704); a backslash escapes with
        # standard_conforming_strings off (https://github.com/ottogroup/koality/issues/716)
        (
            "postgres",
            [
                "backslash",
                "trailing_backslash",
                "like_backslash",
                "in_backslash",
                "negative_infinity",
                "negative_infinity_text",
                "in_negative_infinity",
            ],
        ),
    ],
)
def test_a_filter_value_the_extension_writes_wrongly_is_applied_in_duckdb_only(
    catalog_type: str,
    kept: list[str],
) -> None:
    """Not sent to the source, and no check with it is computed there; DuckDB filters the fetched rows."""
    backend = DuckDBBackend(duckdb.connect(), "src", _provider(catalog_type))
    every = {name: _fetch_where([_filter_key({name: cfg})], backend, "t") for name, cfg in WRONGLY_PUSHED.items()}
    checks = [
        {"check_type": "CountCheck", "check_column": "*", "metric_name": name, "filters": {name: cfg}}
        for name, cfg in WRONGLY_PUSHED.items()
    ]
    config = Config.model_validate(
        {
            "name": "pushed",
            "database_setup": "",
            "database_accessor": "src",
            "defaults": {"table": "t", "aggregate_at_source": True},
            "check_bundles": [{"name": "b", "checks": [{**check, "lower_threshold": 0} for check in checks]}],
        },
    )
    created = create_checks(config)

    aggregate_staging(created, backend)

    assert [name for name, where in every.items() if not where] == kept
    computed_there = [check.aggregate_table is not None for check in created]
    assert [name for name, there in zip(WRONGLY_PUSHED, computed_there, strict=True) if not there] == kept


# Filters on columns of types the mysql or postgres extension compares otherwise than DuckDB, or can't push
BY_COLUMN_TYPE = {
    "float": {"column": "x", "value": 0.1},
    "float_expression": {"column": "CAST(x AS DOUBLE)", "operator": ">", "value": 0.5},
    "enum": {"column": "status", "value": "open"},
    "enum_quoted": {"column": '"Status"', "operator": "!=", "value": "open"},
    "citext_equal": {"column": "ci", "value": "ok"},
    "citext_not_equal": {"column": "ci", "operator": "!=", "value": "ok"},
    "char_like": {"column": "c", "operator": "LIKE", "value": "ok%"},
    "char_equal": {"column": "c", "value": "ok"},
    "citext_like": {"column": "ci", "operator": "LIKE", "value": "ok%"},
    "double": {"column": "n", "value": 0.1},
    "text": {"column": "s", "operator": "!=", "value": "ok"},
    "null": {"column": "x", "value": None},
    "unicode_float": {"column": "Größe", "operator": ">", "value": 1},
    # A FLOAT whose name differs from a citext column's only in case
    "case_float": {"column": '"Code"', "value": 0.1},
    # A comparison of its own, as the filter's operator, with a literal as its value
    # (https://github.com/ottogroup/koality/issues/871)
    "citext_compared": {"column": "ci != 'ok'", "value": True},
    "backslash_compared": {"column": "s = 'a\\b'", "value": True},
}


@pytest.mark.unit
@pytest.mark.parametrize(
    ("catalog_type", "kept", "wider"),
    [
        ("duckdb", [], []),
        # In double precision (https://github.com/ottogroup/koality/issues/702)
        (
            "mysql",
            ["float", "float_expression", "unicode_float", "case_float", "citext_compared", "backslash_compared"],
            [],
        ),
        # Also an ENUM, which it can't push (https://github.com/ottogroup/koality/issues/705); citext and character(n)
        # as a collation (https://github.com/ottogroup/koality/issues/706)
        (
            "postgres",
            [
                "float",
                "float_expression",
                "enum",
                "enum_quoted",
                "citext_not_equal",
                "char_like",
                "unicode_float",
                "case_float",
                "citext_compared",
                "backslash_compared",
            ],
            ["citext_equal", "char_equal", "citext_like"],
        ),
    ],
)
def test_a_filter_on_a_column_its_source_compares_otherwise_isn_t_computed_there(
    catalog_type: str,
    kept: list[str],
    wider: list[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Only filters selecting DuckDB's rows there, and maybe more, are sent; no check with another is computed there."""
    monkeypatch.setattr(DuckDBBackend, "_column_kinds_of", _COLUMN_KINDS_OF)
    backend = DuckDBBackend(duckdb.connect(), "src", _provider(catalog_type))
    types = {
        "x": "FLOAT",
        "Status": "ENUM('open', 'shipped')",
        "ci": "VARCHAR",
        "c": "VARCHAR",
        "n": "DOUBLE",
        "größe": "FLOAT",
        "Code": "FLOAT",
        "code": "VARCHAR",
    }
    monkeypatch.setattr(backend, "column_types", lambda _table: types)
    text_types = [("ci", "citext"), ("c", "bpchar"), ("code", "citext")]
    monkeypatch.setattr(backend, "_postgres_text_types", lambda _table: text_types)
    every = {name: _fetch_where([_filter_key({name: cfg})], backend, "t") for name, cfg in BY_COLUMN_TYPE.items()}
    checks = [
        {"check_type": "CountCheck", "check_column": "*", "metric_name": name, "filters": {name: cfg}}
        for name, cfg in BY_COLUMN_TYPE.items()
    ]
    config = Config.model_validate(
        {
            "name": "pushed",
            "database_setup": "",
            "database_accessor": "src",
            "defaults": {"table": "t", "aggregate_at_source": True},
            "check_bundles": [{"name": "b", "checks": [{**check, "lower_threshold": 0} for check in checks]}],
        },
    )
    created = create_checks(config)

    aggregate_staging(created, backend)

    assert [name for name, where in every.items() if not where] == kept
    computed_there = [check.aggregate_table is not None for check in created]
    not_computed = [name for name, there in zip(BY_COLUMN_TYPE, computed_there, strict=True) if not there]
    assert sorted(not_computed) == sorted(kept + wider)
    # An identifier filter only naming the results writes no condition
    assert backend.filter_at_source({"column": "status", "value": "*", "type": "identifier"}, "t") == "exact"


@pytest.mark.unit
def test_a_source_query_s_rows_fetched_for_an_expression_filter_read_its_columns(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Not the expression as a column: DuckDB computes it on the fetched rows."""
    monkeypatch.setattr(DuckDBBackend, "_column_kinds_of", lambda _self, _table, _catalog_type: {"x": {"float"}})
    filters = {
        "day": {"column": "d", "value": "2024-01-10", "type": "date"},
        "positive": {"column": "CAST(x AS DOUBLE)", "operator": ">", "value": 0},
    }
    config = Config.model_validate(
        {
            "name": "expression",
            "database_setup": "",
            "database_accessor": "src",
            "defaults": {"table": "t", "filters": filters},
            "check_bundles": [
                {
                    "name": "b",
                    "checks": [
                        {"check_type": "FreshnessCheck", "check_column": "ts", "unit": "hours", "upper_threshold": 1},
                    ],
                },
            ],
        },
    )
    (check,) = create_checks(config)

    query, of_rows = source_fetch(check, DuckDBBackend(duckdb.connect(), "src", _provider("postgres")))

    assert of_rows
    assert query.startswith("SELECT d, ts, x FROM")
    assert "CAST(x AS DOUBLE)" not in query


@pytest.mark.unit
def test_a_filter_on_a_table_whose_column_types_can_t_be_looked_up_isn_t_sent(monkeypatch: pytest.MonkeyPatch) -> None:
    """Not taken for one without such columns, e.g. after a lookup failing once."""
    monkeypatch.setattr(DuckDBBackend, "_column_kinds_of", _COLUMN_KINDS_OF)
    # The table isn't there
    backend = DuckDBBackend(duckdb.connect(), "src", _provider("postgres"))

    assert backend.filter_at_source({"column": "n", "operator": ">", "value": 1}, "t") == "none"
    assert backend.filter_at_source({"column": "d", "value": "2024-01-10", "type": "date"}, "t") == "exact"


@pytest.mark.unit
def test_a_text_filter_is_applied_in_duckdb_only_if_postgres_s_text_types_can_t_be_looked_up(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Only the text columns' filters, which may be on a citext or character(n) column; FLOAT's are still known."""
    monkeypatch.setattr(DuckDBBackend, "_column_kinds_of", _COLUMN_KINDS_OF)
    backend = DuckDBBackend(duckdb.connect(), "src", _provider("postgres"))
    monkeypatch.setattr(backend, "column_types", lambda _table: {"s": "VARCHAR", "x": "FLOAT", "n": "INTEGER"})

    def unreadable(_table: str) -> None:
        raise duckdb.CatalogException

    monkeypatch.setattr(backend, "_postgres_text_types", unreadable)

    assert backend.filter_at_source({"column": "s", "value": "ok"}, "t") == "none"
    assert backend.filter_at_source({"column": "x", "value": 0.1}, "t") == "none"
    assert backend.filter_at_source({"column": "n", "value": 42}, "t") == "exact"


@pytest.mark.unit
@pytest.mark.parametrize("catalog_type", ["mysql", "postgres"])
def test_a_mysql_filter_with_a_boolean_value_is_applied_in_duckdb_only(
    catalog_type: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """MySQL compares a column with TRUE as a number (https://github.com/ottogroup/koality/issues/918).

    So it does a number with a text column of a binary collation, in a query sent whole; text exactly
    (https://github.com/ottogroup/koality/issues/917).
    """
    kinds = {"f": {"binary text"}} if catalog_type == "mysql" else {}
    monkeypatch.setattr(DuckDBBackend, "_column_kinds_of", lambda _self, _table, _types: kinds)
    backend = DuckDBBackend(duckdb.connect(), "src", _provider(catalog_type))
    flag = {"column": "g", "value": True}

    assert backend.filter_at_source(flag, "t") == ("none" if catalog_type == "mysql" else "exact")
    assert backend.filter_at_source({**flag, "operator": "IN", "value": [False, None]}, "t") == (
        "none" if catalog_type == "mysql" else "exact"
    )
    assert backend.filter_at_source({"column": "g", "value": "true"}, "t") == "exact"
    if catalog_type == "mysql":
        assert backend.filter_at_source({"column": "f", "value": 12}, "t") == "none"
        assert backend.filter_at_source({"column": "f", "operator": "IN", "value": ["é", None]}, "t") == "exact"


@pytest.mark.unit
def test_a_mysql_text_column_staged_as_a_blob_is_staged_as_text(monkeypatch: pytest.MonkeyPatch) -> None:
    """MySQL's result gives a text column of a binary collation as a BLOB, which a scan reads as VARCHAR.

    https://github.com/ottogroup/koality/issues/917
    """
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    conn.execute("CREATE TABLE src.t (Name VARCHAR, raw BLOB, n INTEGER)")
    conn.execute("CREATE TABLE copy AS SELECT encode('é') AS name, 'x'::BLOB AS raw, 1 AS n")
    backend = DuckDBBackend(conn, "", _provider("mysql"))
    monkeypatch.setattr(backend, "_catalog_types_of", lambda _table: frozenset({"mysql"}))

    backend.retype_copy("src.t", "copy")

    assert conn.execute("SELECT name, typeof(name), typeof(raw), typeof(n) FROM copy").fetchall() == [
        ("é", "VARCHAR", "BLOB", "INTEGER"),
    ]
    # Not of another source
    conn.execute("CREATE OR REPLACE TABLE copy AS SELECT encode('é') AS name")
    monkeypatch.setattr(backend, "_catalog_types_of", lambda _table: frozenset({"postgres"}))
    backend.retype_copy("src.t", "copy")
    assert conn.execute("SELECT typeof(name) FROM copy").fetchall() == [("BLOB",)]


@pytest.mark.unit
@pytest.mark.parametrize(
    ("catalog_type", "lookup", "own_types"),
    [
        ("mysql", "_mysql_own_types", [("payload", "json"), ("state", "tinyint(1)")]),
        ("mssql", "_mssql_own_types", [("payload", "xml"), ("state", "ntext")]),
        ("postgres", "_postgres_text_types", [("payload", "jsonb"), ("state", "inet")]),
    ],
)
def test_a_filter_on_a_column_of_the_source_s_own_type_is_applied_in_duckdb_only(
    catalog_type: str,
    lookup: str,
    own_types: list[tuple[str, str]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """MySQL's JSON, TIME or TINYINT(1), SQL Server's text or xml, Postgres's json or inet, read as text or a boolean.

    The source would compare the value as its type, or fail (https://github.com/ottogroup/koality/issues/885,
    https://github.com/ottogroup/koality/issues/898, https://github.com/ottogroup/koality/issues/902). A two-table check
    reading one isn't sent to it as a join, but staged (without an accessor); if the types can't be looked up, a filter
    on a column that may be one is applied in DuckDB only.
    """
    monkeypatch.setattr(DuckDBBackend, "_column_kinds_of", _COLUMN_KINDS_OF)
    backend = DuckDBBackend(duckdb.connect(), "src", _provider(catalog_type))
    types = {"payload": "VARCHAR", "state": "BOOLEAN" if catalog_type == "mysql" else "VARCHAR", "name": "VARCHAR"}
    monkeypatch.setattr(backend, "column_types", lambda _table: {**types, "n": "INTEGER"})
    monkeypatch.setattr(backend, lookup, lambda _table: [*own_types, ("other", own_types[0][1])])
    wider = "wider" if catalog_type == "mssql" else "exact"

    assert backend.filter_at_source({"column": "payload", "value": "x"}, "t") == "none"
    assert backend.filter_at_source({"column": "State", "value": True}, "t") == "none"
    assert backend.filter_at_source({"column": "name", "value": "x"}, "t") == wider
    assert backend.filter_at_source({"column": "n", "operator": ">", "value": 1}, "t") == "exact"
    assert backend.compares_otherwise("t", ["payload", "n"])
    assert backend.compares_otherwise("t", ["*"])
    assert not backend.compares_otherwise("t", ["name", "n"])

    def unreadable(_table: str) -> None:
        raise duckdb.CatalogException

    backend = DuckDBBackend(duckdb.connect(), "src", _provider(catalog_type))
    monkeypatch.setattr(backend, "column_types", lambda _table: {**types, "n": "INTEGER"})
    monkeypatch.setattr(backend, lookup, unreadable)

    assert backend.filter_at_source({"column": "name", "value": "x"}, "t") == "none"
    assert backend.filter_at_source({"column": "n", "operator": ">", "value": 1}, "t") == "exact"


@pytest.mark.unit
def test_a_two_table_check_s_label_isn_t_looked_up_as_a_table(monkeypatch: pytest.MonkeyPatch) -> None:
    """Its value isn't computed at the source anyway; its label names no table."""
    looked_up: list[str] = []
    monkeypatch.setattr(DuckDBBackend, "_column_kinds_of", lambda _self, table, _type: looked_up.append(table) or {})
    check = {
        "check_type": "MatchRateCheck",
        "left_table": "orders",
        "right_table": "customers",
        "join_columns": ["id"],
        "check_column": "id",
        "filters": {"shop": {"column": "shop", "value": "DE"}},
        "lower_threshold": 0,
    }
    config = Config.model_validate(
        {
            "name": "two",
            "database_setup": "",
            "database_accessor": "src",
            "defaults": {"aggregate_at_source": True},
            "check_bundles": [{"name": "b", "checks": [check]}],
        },
    )

    aggregate_staging(create_checks(config), DuckDBBackend(duckdb.connect(), "src", _provider("postgres")))

    assert looked_up == []


@pytest.mark.unit
def test_a_table_qualified_into_sql_server_is_filtered_and_computed_by_its_collation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Not by the DuckDB accessor's rules: SQL Server's `!=` drops 'OK' for 'ok' (https://github.com/ottogroup/koality/issues/715)."""
    backend = DuckDBBackend(duckdb.connect(), "loc", _provider("duckdb"))
    monkeypatch.setattr(
        backend,
        "_database_of",
        lambda table: (None, "mssql" if table.startswith("mssqldb.") else "duckdb"),
    )
    not_ok = {"column": "s", "operator": "!=", "value": "ok"}
    ok = {"column": "s", "value": "ok"}
    tables = {"remote": "mssqldb.dbo.orders", "local": "orders"}
    checks = [
        {"check_type": "CountCheck", "check_column": "*", "metric_name": f"{where}_{name}", "table": table}
        | {"filters": {name: f}}
        for where, table in tables.items()
        for name, f in (("not_ok", not_ok), ("ok", ok))
    ]
    checks += [
        {"check_type": "DistinctRatioCheck", "check_column": "s", "metric_name": f"{where}_distinct", "table": table}
        for where, table in tables.items()
    ]
    config = Config.model_validate(
        {
            "name": "collation",
            "database_setup": "",
            "database_accessor": "loc",
            "defaults": {"aggregate_at_source": True},
            "check_bundles": [{"name": "b", "checks": [{**check, "lower_threshold": 0} for check in checks]}],
        },
    )
    created = create_checks(config)

    aggregate_staging(created, backend)

    assert backend.filter_at_source(not_ok, "mssqldb.dbo.orders") == "none"
    assert backend.filter_at_source(ok, "mssqldb.dbo.orders") == "wider"
    assert backend.filter_at_source(not_ok, "orders") == "exact"
    computed_there = {check.name for check in created if check.aggregate_table is not None}
    assert computed_there == {"local_not_ok", "local_ok", "local_distinct"}
    # The accessor's own rules are kept
    dialect = backend.for_table("orders")
    assert dialect.compares_text_exactly
    assert dialect.counts_distinct_exactly
    assert dialect.evaluates_scans


@pytest.mark.unit
def test_a_view_over_a_table_of_another_database_is_filtered_by_that_database_s_rules(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """DuckDB pushes a filter on the view into that table's scan (https://github.com/ottogroup/koality/issues/713).

    Also through a view over the view, with the table named without its catalog in a view of that catalog, or through
    a table macro; not a view over DuckDB's own tables.
    """
    conn = duckdb.connect()
    for statement in (
        "ATTACH ':memory:' AS src",
        "ATTACH ':memory:' AS loc",
        "CREATE TABLE src.paths (d DATE, s VARCHAR)",
        "CREATE TABLE loc.own (d DATE, s VARCHAR)",
        "CREATE VIEW loc.v AS SELECT d, s AS t FROM src.paths",
        'CREATE VIEW loc."v of v" AS SELECT * FROM loc.v',
        "CREATE VIEW src.inner_view AS SELECT * FROM paths",
        "CREATE VIEW loc.w AS SELECT * FROM src.inner_view",
        "CREATE VIEW loc.local AS SELECT * FROM own",
        "CREATE MACRO paths_of() AS TABLE SELECT * FROM src.paths",
        "CREATE VIEW loc.via_macro AS SELECT s AS t FROM paths_of()",
    ):
        conn.execute(statement)
    backend = DuckDBBackend(conn, "loc", _provider("duckdb"))
    # `src` stands for a MySQL database
    types = backend._attached_types()  # noqa: SLF001
    monkeypatch.setattr(backend, "_attached_types", lambda: {**types, "src": "mysql"})
    backslash = {"column": "t", "value": "a\\b"}

    views = ("v", '"v of v"', "w", "via_macro", "local", "own")
    assert [backend.filter_at_source(backslash, view) for view in views] == [
        "none",
        "none",
        "none",
        "none",
        "exact",
        "exact",
    ]


@pytest.mark.unit
def test_a_check_without_an_accessor_reads_rows_staged_without_a_filter_its_source_applies_otherwise(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """DuckDB would push the filter into the source's scan: it's applied to rows staged without it instead.

    Only of checks with such a filter, with their other filters; the others read the table as it is
    (https://github.com/ottogroup/koality/issues/713), here a count of rows, which is right at MySQL
    (https://github.com/ottogroup/koality/issues/891).
    """
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    conn.execute(
        "CREATE TABLE src.paths AS SELECT * FROM (VALUES (DATE '2024-01-10', 'a\\b', 1), (DATE '2024-01-10', 'x', 2),"
        " (DATE '2024-01-09', 'a\\b', 3), (DATE '2024-01-12', 'a\\b', 4)) v(d, s, n)",
    )
    # `src` stands for a MySQL database
    monkeypatch.setattr(DuckDBBackend, "_database_of", lambda _self, table: (None, "mysql" if "src" in table else None))
    day = {"day": {"column": "d", "value": "2024-01-10", "type": "date"}}
    backslash = {"s": {"column": "s", "value": "a\\b"}}
    checks = [
        {"check_type": "CountCheck", "check_column": "*", "metric_name": "backslash", "filters": {**day, **backslash}},
        {"check_type": "CountCheck", "check_column": "*", "metric_name": "day", "filters": day},
        {"check_type": "FreshnessCheck", "check_column": "d", "unit": "days", "filters": {**day, **backslash}},
        # Its column qualified with the table's name
        {
            "check_type": "CountCheck",
            "check_column": "*",
            "metric_name": "qualified",
            "filters": {**day, "s": {"column": "paths.s", "value": "a\\b"}},
        },
        # Its SQL without {where} reads all rows
        {
            "check_type": "CustomSqlCheck",
            "name": "every_row",
            "sql": "SELECT COUNT(*) FROM {table}",
            "filters": {**day, **backslash},
        },
    ]
    config = Config.model_validate(
        {
            "name": "copies",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {"table": "src.paths"},
            "check_bundles": [{"name": "b", "checks": [{**check, "lower_threshold": 0} for check in checks]}],
        },
    )
    executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)
    copies: list[dict[str, int]] = []
    stage = CheckExecutor._stage_direct_copies  # noqa: SLF001

    def staged(self: CheckExecutor, *, again: bool = False) -> None:
        stage(self, again=again)
        if again:
            return
        copies.extend(
            {
                table: conn.execute(f"SELECT COUNT(*) FROM {ref}").fetchall()[0][0]  # noqa: S608
                for table, ref in check.staged_copies.items()
            }
            for check in self.checks
        )

    monkeypatch.setattr(CheckExecutor, "_stage_direct_copies", staged)

    results = {result["METRIC_NAME"]: result["VALUE"] for result in executor.run()}

    assert results == {"backslash": 1.0, "day": 2.0, "d_freshness_days": 1.0, "qualified": 1.0, "every_row": 4.0}
    # One copy, of the rows of all its readers; not the plain count's; the FreshnessCheck's rows up to its day apart
    # (https://github.com/ottogroup/koality/issues/919)
    assert copies == [{"src.paths": 4}, {}, {"src.paths": 3}, {"src.paths": 4}, {"src.paths": 4}]
    assert all(not check.staged_copies for check in executor.checks)


@pytest.mark.unit
def test_the_values_of_an_each_staged_after_they_re_found_don_t_stage_the_other_tables_again(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Only the rows of the checks without a copy are staged then (https://github.com/ottogroup/koality/issues/891).

    A value with a backslash, which Postgres may read as an escape, needs its rows staged once it's found.
    """
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src; ATTACH ':memory:' AS pg")
    conn.execute("CREATE TABLE src.t AS SELECT DATE '2024-01-10' AS d, 1 AS n")
    conn.execute(
        "CREATE TABLE pg.paths AS SELECT * FROM (VALUES (DATE '2024-01-10', 'a\\b', 1), (DATE '2024-01-10', 'x', NULL))"
        " v(d, s, n)",
    )
    # `src` stands for a MySQL database, all of whose checks read staged rows, `pg` for a Postgres one
    monkeypatch.setattr(
        DuckDBBackend,
        "_database_of",
        lambda _self, table: (None, "mysql" if "src" in table else "postgres" if "pg" in table else None),
    )
    each = {"s": {"column": "s", "type": "identifier", "each": True, "value": "*"}}
    config = Config.model_validate(
        {
            "name": "again",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {"filters": {"day": {"column": "d", "value": "2024-01-10", "type": "date"}}},
            "check_bundles": [
                {
                    "name": "b",
                    "checks": [
                        {"check_type": "NullRatioCheck", "check_column": "n", "table": "src.t", "upper_threshold": 1},
                        {
                            "check_type": "NullRatioCheck",
                            "check_column": "n",
                            "table": "pg.paths",
                            "upper_threshold": 1,
                            "filters": each,
                        },
                    ],
                },
            ],
        },
    )
    executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)
    staged: list[str] = []
    stage_copy = CheckExecutor._stage_copy  # noqa: SLF001

    def counted(self: CheckExecutor, index: int | str, table: str, *args: Any) -> str:  # noqa: ANN401
        staged.append(table)
        return stage_copy(self, index, table, *args)

    monkeypatch.setattr(CheckExecutor, "_stage_copy", counted)

    results = {(result["TABLE"], result["IDENTIFIER"]): result["VALUE"] for result in executor.run()}

    assert results == {("src.t", "ALL"): 0, ("pg.paths", "s=a\\b"): 0, ("pg.paths", "s=x"): 1}
    assert staged == ["src.t", "pg.paths"]


@pytest.mark.unit
def test_a_missing_table_doesn_t_stage_the_other_tables_rows_again(monkeypatch: pytest.MonkeyPatch) -> None:
    """The rows of a table that exists are staged once (https://github.com/ottogroup/koality/issues/891).

    The missing table is reported when its check runs.
    """
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    conn.execute("CREATE TABLE src.paths AS SELECT DATE '2024-01-10' AS d, 1 AS n")
    # `src` stands for a MySQL database, all of whose checks read staged rows
    monkeypatch.setattr(DuckDBBackend, "_database_of", lambda _self, table: (None, "mysql" if "src" in table else None))
    config = Config.model_validate(
        {
            "name": "missing",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {"filters": {"day": {"column": "d", "value": "2024-01-10", "type": "date"}}},
            "check_bundles": [
                {
                    "name": "b",
                    "checks": [
                        {"check_type": "NullRatioCheck", "check_column": "n", "table": table, "upper_threshold": 1}
                        for table in ("src.paths", "src.gone")
                    ],
                },
            ],
        },
    )
    executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)
    staged: list[str] = []
    stage_copy = CheckExecutor._stage_copy  # noqa: SLF001

    def counted(self: CheckExecutor, index: int | str, table: str, *args: Any) -> str:  # noqa: ANN401
        staged.append(table)
        return stage_copy(self, index, table, *args)

    monkeypatch.setattr(CheckExecutor, "_stage_copy", counted)

    with pytest.raises(DatabaseError, match=r"src\.gone"):
        executor.run()

    assert staged == ["src.paths", "src.gone"]


@pytest.mark.unit
@pytest.mark.parametrize(
    ("failing", "validated"),
    [
        # A column the table lacks, which the copy fails to bind on
        ({"check_type": "NullRatioCheck", "check_column": "nope"}, 1),
        # A column whose text doesn't have the format, which only reading the rows finds
        (
            {
                "check_type": "NullRatioCheck",
                "check_column": "s",
                "filters": {"day": {"column": "day_text", "format": "%Y%m%d"}},
            },
            0,
        ),
    ],
    ids=["sql", "data"],
)
def test_a_copy_that_can_t_be_staged_is_the_error_of_the_check_failing_it(
    monkeypatch: pytest.MonkeyPatch,
    failing: dict,
    validated: int,
) -> None:
    """Not a read of the table with the filter pushed into its scan (https://github.com/ottogroup/koality/issues/713).

    Nor the error of the others reading the copy (https://github.com/ottogroup/koality/issues/799).
    """
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    conn.execute(
        "CREATE TABLE src.paths AS SELECT d, '2024-01-10' AS day_text, 'a\\b' AS s "
        "FROM (VALUES (DATE '2024-01-10'), (DATE '2024-01-09')) AS v(d)",
    )
    monkeypatch.setattr(DuckDBBackend, "_database_of", lambda _self, table: (None, "mysql" if "src" in table else None))
    filters = {"day": {"column": "d", "value": "2024-01-10", "type": "date"}, "s": {"column": "s", "value": "a\\b"}}
    checks = [{"check_type": "CountCheck", "check_column": "*"}, failing]
    config = Config.model_validate(
        {
            "name": "copy-failed",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {"table": "src.paths", "filters": filters},
            "check_bundles": [{"name": "b", "checks": [{**check, "lower_threshold": 0} for check in checks]}],
        },
    )
    executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)

    problems = executor.find_missing_columns()
    results = executor.run()

    assert len(problems) == validated
    assert [check.status for check in executor.checks] == ["SUCCESS", "ERROR"]
    assert results[0]["VALUE"] == 1
    assert "couldn't be staged for its filters" in executor.checks[1].message


@pytest.mark.unit
def test_a_copy_with_an_sql_and_a_data_error_errors_only_their_checks(monkeypatch: pytest.MonkeyPatch) -> None:
    """The data's shows once the copy binds without the other's check (https://github.com/ottogroup/koality/issues/799)."""
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src; CREATE TABLE src.raw AS SELECT 'a\\b' AS s, 1 AS n, 'x' AS t")
    conn.execute("CREATE VIEW src.paths AS SELECT s, n, CAST(t AS INT) AS amount FROM src.raw")
    monkeypatch.setattr(DuckDBBackend, "_database_of", lambda _self, table: (None, "mysql" if "src" in table else None))
    checks = [{"check_type": "NullRatioCheck", "check_column": column} for column in ("n", "nope", "amount", "s")]
    config = Config.model_validate(
        {
            "name": "copy-failed",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {
                "table": "src.paths",
                "filters": {"s": {"column": "s", "value": "a\\b"}},
                "upper_threshold": 1,
            },
            "check_bundles": [{"name": "b", "checks": checks}],
        },
    )
    executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)

    executor.run()

    assert [check.status for check in executor.checks] == ["SUCCESS", "ERROR", "ERROR", "SUCCESS"]


@pytest.mark.unit
@pytest.mark.parametrize("failing", [False, True], ids=["none fails alone", "next to a failing one"])
def test_rows_that_cant_be_copied_together_are_copied_apart(monkeypatch: pytest.MonkeyPatch, *, failing: bool) -> None:
    """A column that can't be read on another check's rows fails none (https://github.com/ottogroup/koality/issues/819)."""
    conn = duckdb.connect()
    conn.execute(
        "ATTACH ':memory:' AS src; CREATE TABLE src.raw AS "
        "SELECT * FROM (VALUES (1, 'a\\b', '5'), (2, 'a\\b', 'x'), (3, 'a\\b', '7')) AS v(id, s, t)",
    )
    conn.execute("CREATE VIEW src.paths AS SELECT id, s, CAST(t AS INT) AS amount FROM src.raw")
    monkeypatch.setattr(DuckDBBackend, "_database_of", lambda _self, table: (None, "mysql" if "src" in table else None))
    of_checks = [("amount", 1), ("id", 2), ("amount", 3), *([("amount", 2)] if failing else [])]
    checks = [
        {
            "check_type": "MaxCheck",
            "check_column": column,
            "filters": {"i": {"column": "id", "value": value, "type": "identifier"}},
        }
        for column, value in of_checks
    ]
    # Counts all rows staged for the checks, so not on some of them
    checks.append({"check_type": "CustomSqlCheck", "name": "all", "sql": "SELECT COUNT(*) FROM {table}"})
    config = Config.model_validate(
        {
            "name": "copied-apart",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {
                "table": "src.paths",
                "filters": {"s": {"column": "s", "value": "a\\b"}},
                "upper_threshold": 10,
            },
            "check_bundles": [{"name": "b", "checks": checks}],
        },
    )
    executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)

    results = executor.run()

    assert [result["RESULT"] for result in results] == ["SUCCESS"] * 3 + ["ERROR"] * failing + ["ERROR"]
    assert [result["VALUE"] for result in results[:3]] == [5, 2, 7]


@pytest.mark.unit
@pytest.mark.parametrize("bindable", [True, False], ids=["bound", "not bindable"])
def test_a_copy_failing_for_no_check_alone_is_all_its_readers_error(
    monkeypatch: pytest.MonkeyPatch,
    bindable: bool,  # noqa: FBT001
) -> None:
    """If each of them binds without the others, or can't be bound without running it.

    https://github.com/ottogroup/koality/issues/799
    """
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src; CREATE TABLE src.paths AS SELECT 'a\\b' AS s, 1 AS n")
    monkeypatch.setattr(DuckDBBackend, "_database_of", lambda _self, table: (None, "mysql" if "src" in table else None))
    checks = [{"check_type": "NullRatioCheck", "check_column": column} for column in ("s", "n")]
    config = Config.model_validate(
        {
            "name": "copy-failed",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {
                "table": "src.paths",
                "filters": {"s": {"column": "s", "value": "a\\b"}},
                "upper_threshold": 1,
            },
            "check_bundles": [{"name": "b", "checks": checks}],
        },
    )
    executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)
    copied = executor_module._copied_columns  # noqa: SLF001

    def together(table: str, readers: list, backend: DuckDBBackend, **options: bool) -> str:
        if len(readers) > 1:
            msg = "Binder Error: too many columns"
            raise duckdb.BinderException(msg)
        return copied(table, readers, backend, **options)

    monkeypatch.setattr(executor_module, "_copied_columns", together)

    def unbindable(_self: DuckDBBackend, sql: str) -> None:
        raise NotImplementedError(sql)

    if not bindable:
        monkeypatch.setattr(DuckDBBackend, "bind", unbindable)

    executor.run()

    assert [check.status for check in executor.checks] == ["ERROR", "ERROR"]


@pytest.mark.unit
def test_a_lost_connection_while_staging_a_copy_stops_the_run(monkeypatch: pytest.MonkeyPatch) -> None:
    """Not its readers' error, as with a database_accessor (https://github.com/ottogroup/koality/issues/767)."""
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    conn.execute("CREATE TABLE src.paths AS SELECT DATE '2024-01-10' AS d, 'a\\b' AS s")
    monkeypatch.setattr(DuckDBBackend, "_database_of", lambda _self, table: (None, "mysql" if "src" in table else None))
    filters = {"day": {"column": "d", "value": "2024-01-10", "type": "date"}, "s": {"column": "s", "value": "a\\b"}}
    config = Config.model_validate(
        {
            "name": "copy-failed",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {"table": "src.paths", "filters": filters},
            "check_bundles": [
                {"name": "b", "checks": [{"check_type": "CountCheck", "check_column": "*", "lower_threshold": 0}]},
            ],
        },
    )
    executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)

    def lost(_table: str, _readers: object, _backend: object, **_: object) -> str:
        msg = "IO Error: Connection refused"
        raise duckdb.IOException(msg)

    monkeypatch.setattr(executor_module, "_copied_columns", lost)

    with pytest.raises(DatabaseError, match=r"Failed to stage the rows of src\.paths"):
        executor.run()


@pytest.mark.unit
def test_an_interruption_while_looking_up_a_table_s_catalog_stops_the_run(monkeypatch: pytest.MonkeyPatch) -> None:
    """Ctrl+C or SIGTERM isn't taken for a name that can't be looked up (https://github.com/ottogroup/koality/issues/393)."""
    backend = DuckDBBackend(duckdb.connect(), "src", _provider("mysql"))

    def interrupted(_table: str) -> None:
        raise duckdb.InterruptException

    monkeypatch.setattr(backend, "_database_of", interrupted)

    with pytest.raises(duckdb.InterruptException):
        backend.filter_at_source(WRONGLY_PUSHED["backslash"], "t")


@pytest.mark.unit
def test_a_source_query_and_a_side_with_a_backslash_value_at_mysql_fetch_their_rows() -> None:
    """A FreshnessCheck's rows and a two-table check's side are filtered by it in DuckDB only.

    https://github.com/ottogroup/koality/issues/701
    """
    filters = {
        "day": {"column": "d", "value": "2024-01-10", "type": "date"},
        "shop": {"column": "shop", "value": "ok"},
        "path": {"column": "path", "value": "C:\\data"},
    }
    freshness = {"check_type": "FreshnessCheck", "check_column": "ts", "unit": "hours", "upper_threshold": 48}
    reconciliation = {
        "check_type": "ReconciliationCheck",
        "left_table": "t",
        "right_table": "t",
        "right_accessor": "src",
        "name": "rows",
        "aggregate": "COUNT(*)",
        "upper_threshold": 0,
    }
    config = Config.model_validate(
        {
            "name": "backslash",
            "database_setup": "",
            "database_accessor": "loc",
            "defaults": {"table": "t", "filters": filters},
            "check_bundles": [{"name": "b", "checks": [freshness, reconciliation]}],
        },
    )
    freshness_check, reconciliation_check = create_checks(config)
    backend = DuckDBBackend(duckdb.connect(), "src", _provider("mysql"))

    for query, of_rows in (
        source_fetch(freshness_check, backend),
        remote_fetch(reconciliation_check, "right", backend),
    ):
        assert of_rows
        assert "shop = 'ok'" in query
        assert "data" not in query


@pytest.mark.unit
@pytest.mark.parametrize("check", ["FreshnessCheck", "DateGapCheck"])
def test_a_source_query_s_rows_at_a_source_comparing_text_by_a_collation_get_only_the_text_filters_selecting_more(
    check: str,
) -> None:
    """The rows of a source query fetched from SQL Server aren't filtered by `!=` there (https://github.com/ottogroup/koality/issues/526)."""
    filters = {
        "day": {"column": "d", "value": "2024-01-10", "type": "date"},
        "shop": {"column": "shop", "value": "ok", "type": "identifier"},
        "status": {"column": "status", "operator": "!=", "value": "cancelled"},
    }
    options = {"check_column": "ts", "unit": "hours"} if check == "FreshnessCheck" else {"window_days": 2}
    config = Config.model_validate(
        {
            "name": "collation",
            "database_setup": "",
            "database_accessor": "src",
            "defaults": {"table": "t", "filters": filters},
            "check_bundles": [{"name": "b", "checks": [{"check_type": check, "upper_threshold": 48, **options}]}],
        },
    )
    (source_query_check,) = create_checks(config)
    backend = DuckDBBackend(duckdb.connect(), "src", _provider("mssql"))

    query, of_rows = source_fetch(source_query_check, backend)

    assert of_rows
    assert "shop = 'ok'" in query
    assert "cancelled" not in query
    # Filtered in DuckDB, on the fetched rows
    assert "status != 'cancelled'" in source_query_check.source_query()


@pytest.mark.unit
def test_a_source_query_s_rows_are_fetched_with_quoted_columns() -> None:
    """A configured name that needs its quotes keeps them (https://github.com/ottogroup/koality/issues/532).

    A column named twice (`shop`, `SHOP`) is fetched once, as DuckDB names it.
    """
    filters = {
        "day": {"column": "d", "value": "2024-01-10", "type": "date"},
        "shop": {"column": "shop", "value": "ok"},
        "shops": {"column": "SHOP", "operator": "IN", "value": ["ok", "x"]},
    }
    freshness = {"check_type": "FreshnessCheck", "check_column": '"load time"', "unit": "hours", "upper_threshold": 1}
    config = Config.model_validate(
        {
            "name": "quoted",
            "database_setup": "",
            "database_accessor": "src",
            "defaults": {"table": "t", "filters": filters},
            "check_bundles": [{"name": "b", "checks": [freshness]}],
        },
    )
    (check,) = create_checks(config)

    query, of_rows = source_fetch(check, DuckDBBackend(duckdb.connect(), "src", _provider("mssql")))

    assert of_rows
    assert query.startswith('SELECT d, "load time", SHOP FROM')


@pytest.mark.unit
def test_a_fetched_expression_reads_the_columns_it_references_if_it_isn_t_one_of_the_table(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An operator expression or a table-qualified column isn't selected as a name (https://github.com/ottogroup/koality/issues/731).

    A column whose name looks like an expression is, as is a struct field of a column.
    """
    backend = DuckDBBackend(duckdb.connect(), "", None)
    monkeypatch.setattr(backend, "columns", lambda _table: ["ts", "X", "a", "b", "my-col", "y * 2", "info"])
    columns = ["ts", "x * 10", "orders.x", "sales.orders.a", "a || b", "my-col", "y * 2", "info.shop", "nope + 1"]

    assert _fetched_select(columns, backend, "sales.orders") == 'a, b, info, "my-col", nope, ts, X, "y * 2"'
    assert _fetched_select(['"X" * 10'], backend, "sales.orders") == "X"
    # A qualified column the table lacks by its own name, on which the fetch fails
    assert _fetched_select(["orders.gone"], backend, "sales.orders") == "gone"
    # Without the table's columns, as before: a call's or a cast's columns, anything else as a name
    assert _fetched_select(["ts", "CAST(x AS DOUBLE)", "x * 10"], backend) == 'ts, x, "x * 10"'


@pytest.mark.unit
@pytest.mark.parametrize(
    ("backend_type", "selected", "unknown"),
    [
        # Folds a plain name to upper case: one stored otherwise is quoted, as is one the expression quotes
        (SnowflakeBackend, 'D, "MyCol", "status"', 'D, "MyCol", status'),
        # As before: names told apart ignoring case, or folded to lower case
        (BigQueryBackend, "D, MyCol, status", "D, MyCol, status"),
        (RedshiftBackend, 'D, "MyCol", status', 'D, "MyCol", status'),
    ],
)
def test_an_expression_s_column_is_fetched_as_the_source_reads_it(
    monkeypatch: pytest.MonkeyPatch,
    backend_type: type[Backend],
    selected: str,
    unknown: str,
) -> None:
    """Snowflake's `"MyCol"` of `CAST("MyCol" AS DATE)` quoted, not `MyCol`, which it reads as `MYCOL`.

    As the table stores it; as the expression writes it if the table's columns can't be looked up
    (https://github.com/ottogroup/koality/issues/972).
    """
    backend = backend_type.__new__(backend_type)
    monkeypatch.setattr(backend, "columns", lambda _table: ["MyCol", "D", "status"])
    columns = ['CAST("MyCol" AS DATE)', "D", "status IS NULL"]

    assert _fetched_select(columns, backend, "orders") == selected

    def missing(_table: str) -> list[str]:
        msg = "Table 'orders' not found"
        raise DatabaseError(msg)

    monkeypatch.setattr(backend, "columns", missing)
    assert _fetched_select(['CAST("MyCol" AS DATE)', "D", "CAST(status AS DATE)"], backend, "orders") == unknown
    # Not looked up (`koality explain` without a connection): as written too
    assert _fetched_select(
        ['CAST("MyCol" AS DATE)', "D"],
        backend,
        "orders",
        columns_known=False,
    ) == unknown.removesuffix(", status")


@pytest.mark.unit
def test_a_quoted_name_snowflake_reads_in_another_case_is_fetched_as_stored(monkeypatch: pytest.MonkeyPatch) -> None:
    """`"status"` of `STATUS` (e.g. `"order"`, a keyword DuckDB reads only quoted), not `"lower"` stored so.

    Kept if the table has two such columns or can't be looked up; BigQuery's isn't looked up
    (https://github.com/ottogroup/koality/issues/972).
    """
    snowflake = SnowflakeBackend.__new__(SnowflakeBackend)
    monkeypatch.setattr(snowflake, "columns", lambda _table: ["STATUS", "ORDER", "lower", "A", "a", "MyCol"])
    columns = ["*", '"status"', '"order"', '"lower"', '"a"', '"MyCol"', "d", '"X Y"']

    assert _as_stored(columns, "orders", snowflake) == [
        "*",
        "STATUS",
        "ORDER",
        '"lower"',
        '"a"',
        '"MyCol"',
        "d",
        '"X Y"',
    ]

    def missing(_table: str) -> list[str]:
        msg = "Table 'orders' not found"
        raise DatabaseError(msg)

    monkeypatch.setattr(snowflake, "columns", missing)
    assert _as_stored(columns, "orders", snowflake) == columns
    bigquery = BigQueryBackend.__new__(BigQueryBackend)
    monkeypatch.setattr(bigquery, "columns", missing)
    assert _as_stored(columns, "orders", bigquery) == columns


@pytest.mark.unit
def test_an_expression_s_column_at_duckdb_is_fetched_as_before(monkeypatch: pytest.MonkeyPatch) -> None:
    """DuckDB tells names apart ignoring case: unquoted (https://github.com/ottogroup/koality/issues/972)."""
    backend = DuckDBBackend(duckdb.connect(), "", None)
    monkeypatch.setattr(backend, "columns", lambda _table: ["MyCol", "D"])

    assert _fetched_select(['CAST("MyCol" AS DATE)', "D"], backend, "orders") == "D, MyCol"
    assert _fetched_select(['CAST("MyCol" AS DATE)', "D"], backend) == "D, MyCol"
    # A fetch of a table's rows: quoted as the expression writes it, which DuckDB reads ignoring case
    assert _with_expression_columns(['CAST("MyCol" AS DATE)', "upper(shop)", '"current_date" + 1']) == {
        '"MyCol"',
        "shop",
        '"current_date"',
    }


@pytest.mark.unit
def test_a_fetched_malformed_column_is_kept_as_written() -> None:
    """Not balanced into a valid name, so the fetch fails on it (https://github.com/ottogroup/koality/issues/575)."""
    backend = DuckDBBackend(duckdb.connect(), "", None)

    assert _fetched_select(['"my col', "b", '"ok"'], backend) == 'b, "ok", "my col'
    # Not taken for the valid name it would be balanced
    assert _fetched_select(['"a..b"', "a..b"], backend) == '"a..b", a..b'
    # An expression's columns, as written; a quoted name with brackets is a name
    assert _fetched_select(["CAST(MyCol AS DOUBLE)", '"Amount (EUR)"', "x::INT"], backend) == '"Amount (EUR)", MyCol, x'


@pytest.mark.unit
@pytest.mark.parametrize(
    ("check", "selected"),
    [
        (
            {"check_type": "RowDiffCheck", "join_columns": ["k"], "compare_columns": ["Amount", '"my col"', "my-col"]},
            'SELECT Amount, d, k, "my col", "my-col", shop, status FROM',
        ),
        # Its filters' columns, of COUNT(*) (https://github.com/ottogroup/koality/issues/968)
        ({"check_type": "ReconciliationCheck", "name": "n", "aggregate": "COUNT(*)"}, "SELECT d, shop, status FROM"),
    ],
)
def test_a_two_table_check_s_side_at_a_source_comparing_text_by_a_collation_fetches_its_rows(
    monkeypatch: pytest.MonkeyPatch,
    check: dict[str, Any],
    selected: str,
) -> None:
    """With a text filter, the rows its columns and filters read, without a `!=` (https://github.com/ottogroup/koality/issues/528)."""
    filters = {
        "day": {"column": "d", "value": "2024-01-10", "type": "date"},
        "shop": {"column": "shop", "value": "ok", "type": "identifier"},
        "status": {"column": "status", "operator": "!=", "value": "cancelled"},
    }
    config = Config.model_validate(
        {
            "name": "collation",
            "database_setup": "",
            "database_accessor": "src",
            "defaults": {"filters": filters},
            "check_bundles": [
                {
                    "name": "b",
                    "checks": [
                        {
                            **check,
                            "left_table": "t",
                            "right_table": "t",
                            "right_accessor": "mart",
                            "upper_threshold": 0,
                        },
                    ],
                },
            ],
        },
    )
    (two_table_check,) = create_checks(config)
    collated = DuckDBBackend(duckdb.connect(), "mart", _provider("mssql"))
    if check["check_type"] == "ReconciliationCheck":
        # Looked up for its aggregate's columns
        monkeypatch.setattr(collated, "columns", lambda _table: ["d", "shop", "status"])
    exact = DuckDBBackend(duckdb.connect(), "mart", _provider("postgres"))

    query, of_rows = remote_fetch(two_table_check, "right", collated)

    assert of_rows
    assert query.startswith(selected)
    assert "shop = 'ok'" in query
    assert "cancelled" not in query
    # Filtered in DuckDB, on the fetched rows
    assert "status != 'cancelled'" in two_table_check.remote_query("right", collated, "rows")
    assert remote_fetch(two_table_check, "right", exact)[1] is False


#: The columns of `sales.orders` the aggregates below reference
ORDERS_COLUMNS = ["d", "status", "Amount", "my col", "group", "info", "x", "sum", "count", "l", "y", "sku", "ts"]


@pytest.mark.unit
@pytest.mark.parametrize(
    ("aggregate", "columns"),
    [
        ("COUNT(DISTINCT status)", ["status"]),
        # As stored, which DuckDB binds ignoring case, also quoted
        ('COUNT(DISTINCT "STATUS") + SUM(amount)', ["Amount", "status"]),
        ('SUM("my col") + COUNT(DISTINCT "group")', ['"my col"', "group"]),
        # A struct field's column; the table's column of one qualified with the table's name
        ("MAX(info.shop) + MAX(info['code'])", ["info"]),
        ("SUM(orders.x)", ["x"]),
        # A column named like a function, a lambda's parameter, a name DuckDB reads without a table
        ("SUM(sum) + COUNT(count)", ["count", "sum"]),
        ("SUM(list_sum(list_transform(l, x -> x + y)))", ["l", "y"]),
        ("COUNT(*) FILTER (WHERE d < current_date)", ["d"]),
        ("string_agg(sku, ',' ORDER BY ts)", ["sku", "ts"]),
        # No column
        ("COUNT(*)", []),
        # Can't be told: all columns
        ("SUM(x) + (SELECT 1)", None),
        ("SUM(COLUMNS(*))", None),
        ("COUNT(DISTINCT orders.*)", None),
        ("SUM(#2)", None),
        ("SUM(x", None),
        # The row itself, or no column of the table
        ("COUNT(DISTINCT orders)", None),
        ("SUM(nope)", None),
        # SQL DuckDB can't run as it is, e.g. a macro of database_setup, whose columns its parse doesn't show
        ("net()", None),
        ("COUNTIF(REGEXP_CONTAINS(status, 'a'))", None),
    ],
)
def test_the_columns_an_aggregate_references_are_those_duckdb_binds(
    monkeypatch: pytest.MonkeyPatch,
    aggregate: str,
    columns: list[str] | None,
) -> None:
    """Each the table's column once; None if they can't be told (https://github.com/ottogroup/koality/issues/968)."""
    backend = DuckDBBackend(duckdb.connect(), "mart", _provider("mssql"))
    monkeypatch.setattr(backend, "columns", lambda _table: ORDERS_COLUMNS)

    assert _aggregate_columns(aggregate, "sales.orders", backend) == columns


@pytest.mark.unit
def test_a_column_named_as_a_session_value_is_fetched_if_the_table_has_it(monkeypatch: pytest.MonkeyPatch) -> None:
    """DuckDB binds the column `current_date` of a table that has one, else the session's date."""
    backend = DuckDBBackend(duckdb.connect(), "mart", _provider("mssql"))
    monkeypatch.setattr(backend, "columns", lambda _table: ["d", "current_date"])

    assert _aggregate_columns("MAX(current_date - d)", "orders", backend) == ["current_date", "d"]
    monkeypatch.setattr(backend, "columns", lambda _table: ["d"])
    assert _aggregate_columns("MAX(current_date - d)", "orders", backend) == ["d"]


@pytest.mark.unit
def test_the_columns_an_aggregate_references_are_fetched_as_stored(monkeypatch: pytest.MonkeyPatch) -> None:
    """At Snowflake, which folds a plain name to upper case, quoted unless stored so: `"status"` is `STATUS`.

    All columns of names told apart by case only, or if the columns can't be looked up; as written without them.
    """
    backend = SnowflakeBackend.__new__(SnowflakeBackend)
    monkeypatch.setattr(backend, "columns", lambda _table: ["STATUS", "Amount", "lower", "A", "a"])

    assert _aggregate_columns('COUNT(DISTINCT "status") + SUM(amount) + MAX(lower)', "orders", backend) == [
        '"Amount"',
        '"lower"',
        "STATUS",
    ]
    assert _aggregate_columns("SUM(a)", "orders", backend) is None

    def missing(_table: str) -> list[str]:
        msg = "Table 'orders' not found"
        raise DatabaseError(msg)

    monkeypatch.setattr(backend, "columns", missing)
    assert _aggregate_columns("SUM(a)", "orders", backend) is None
    # Nor without columns: a filter's expression would be fetched as written
    assert _aggregate_columns("COUNT(*)", "orders", backend) is None
    known = functools.partial(_aggregate_columns, table="sales.orders", backend=backend, columns_known=False)
    assert known('SUM("Amount") + SUM(orders.x) + MAX(info.shop)') == ['"Amount"', "info", "x"]
    assert known("COUNT(DISTINCT orders)") is None


@pytest.mark.unit
@pytest.mark.parametrize(
    ("options", "selected"),
    [
        ({"aggregate": "COUNT(DISTINCT sku)"}, "SELECT d, shop, sku, status FROM"),
        # The table's column `x` of its name `orders.x`; a struct's column of its field
        ({"aggregate": 'SUM(orders.x) + MAX(info.code) + SUM("AMOUNT")'}, "SELECT Amount, d, info, shop, status, x"),
        ({"aggregate": "SUM({column:info.amount})"}, "SELECT d, info, shop, status FROM"),
        # As configured
        ({"aggregate": "SUM(amount)", "columns_right": ["amount", "sku"]}, "SELECT amount, d, shop, sku, status FROM"),
        ({"aggregate": "SUM(amount)", "columns_right": ["*"]}, "SELECT * FROM"),
        # All columns, if the aggregate's can't be told
        ({"aggregate": "SUM(amount) + (SELECT 1)"}, "SELECT * FROM"),
    ],
)
def test_a_reconciliation_side_s_fetched_rows_have_the_columns_its_aggregate_and_filters_read(
    monkeypatch: pytest.MonkeyPatch,
    options: dict[str, Any],
    selected: str,
) -> None:
    """Not all columns: e.g. BigQuery bills each column it reads (https://github.com/ottogroup/koality/issues/968).

    The date and identifier filters' columns too, which DuckDB filters the fetched rows by again.
    """
    filters = {
        "day": {"column": "d", "value": "2024-01-10", "type": "date"},
        "shop": {"column": "shop", "value": "ok", "type": "identifier"},
        "status": {"column": "status", "operator": "!=", "value": "cancelled"},
    }
    check = {"check_type": "ReconciliationCheck", "name": "n", "left_table": "t", "right_table": "sales.orders"}
    config = Config.model_validate(
        {
            "name": "collation",
            "database_setup": "",
            "database_accessor": "src",
            "defaults": {"filters": filters},
            "check_bundles": [
                {"name": "b", "checks": [{**check, **options, "right_accessor": "mart", "upper_threshold": 0}]},
            ],
        },
    )
    (reconciliation,) = create_checks(config)
    collated = DuckDBBackend(duckdb.connect(), "mart", _provider("mssql"))
    monkeypatch.setattr(collated, "columns", lambda _table: ["d", "shop", "status", "sku", "x", "info", "Amount"])

    query, of_rows = remote_fetch(reconciliation, "right", collated)

    assert of_rows
    assert query.startswith(selected)


@pytest.mark.unit
@pytest.mark.parametrize("catalog_type", ["mssql", "mysql", "postgres"])
def test_a_text_aggregate_of_a_side_in_an_attached_catalog_is_computed_on_its_scan(catalog_type: str) -> None:
    """Not on fetched rows: DuckDB computes it on the catalog's scan.

    Also SQL Server's, whose collation only its filters follow (https://github.com/ottogroup/koality/issues/531,
    https://github.com/ottogroup/koality/issues/966).
    """
    check = {
        "check_type": "ReconciliationCheck",
        "left_table": "t",
        "right_table": "t",
        "right_accessor": "mart",
        "name": "n",
        "aggregate": "COUNT(DISTINCT status)",
        "upper_threshold": 0,
    }
    config = Config.model_validate(
        {
            "name": "c",
            "database_setup": "",
            "database_accessor": "src",
            "defaults": {},
            "check_bundles": [{"name": "b", "checks": [check]}],
        },
    )
    (reconciliation,) = create_checks(config)

    assert not fetches_remote_rows(
        reconciliation,
        "right",
        DuckDBBackend(duckdb.connect(), "mart", _provider(catalog_type)),
    )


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


class _FailingClient:
    """A DuckDB connection whose every statement fails with an error repeating a -dsv value."""

    def sql(self, _: str) -> None:
        msg = "IO Error: can't attach with token s3cr3t-value"
        raise duckdb.IOException(msg)


@pytest.mark.unit
def test_staging_catalog_errors_are_logged_masked(
    minimal_config: Config,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Their traceback may repeat a -dsv value (https://github.com/ottogroup/koality/issues/501)."""
    executor = CheckExecutor(minimal_config, duckdb_client=duckdb.connect(), masked_values=["s3cr3t-value"])
    executor.duckdb_client = _FailingClient()  # ty: ignore[invalid-assignment]
    monkeypatch.setattr("koality.executor.source_query_staging", lambda _: {"staged": object()})

    with caplog.at_level(logging.WARNING, logger="koality.executor"):
        executor._stage_source_queries()  # noqa: SLF001
        executor._detach_staging_catalog()  # noqa: SLF001

    assert "Could not attach staging catalog" in caplog.text
    assert "Could not detach staging catalog" in caplog.text
    assert caplog.text.count("token ***") == 2  # attach and detach
    assert "s3cr3t" not in caplog.text


@pytest.mark.unit
def test_alert_errors_are_logged_masked(
    minimal_config: Config,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Collecting the records and sending the alerts (https://github.com/ottogroup/koality/issues/501)."""

    def fail(*_: object, **__: object) -> None:
        msg = "bad value s3cr3t-value"
        raise ValueError(msg)

    monkeypatch.setattr("koality.report.check_records", fail)
    monkeypatch.setattr("koality.alerts.send_run_error_alerts", fail)
    monkeypatch.setattr("koality.alerts.send_alerts", fail)
    executor = CheckExecutor(minimal_config, duckdb_client=duckdb.connect(), masked_values=["s3cr3t-value"])
    monkeypatch.setattr(executor, "execute_checks", lambda: None)

    with caplog.at_level(logging.ERROR, logger="koality.executor"):
        executor._send_run_error_alerts(RuntimeError("write failed"), checks_ran=True)  # noqa: SLF001
        executor.run()

    assert "Could not collect the checks' records for the error alert" in caplog.text
    assert caplog.text.count("Could not send the alerts") == 2  # the error alert's and the run's
    assert caplog.text.count("bad value ***") == 3
    assert "s3cr3t" not in caplog.text


@pytest.mark.parametrize(
    ("column", "name"),
    [
        ("Info.shop", "Info"),
        ('"my.col".x', "my.col"),
        ('info."x"::INT', "info"),
        ('"d', '"d'),
        ('a."b', 'a."b'),
        ('info.channel"', 'info.channel"'),
    ],
)
def test_the_top_level_name_of_a_column(column: str, name: str) -> None:
    """An expression's first name; one with an unterminated quoted name as written, which no table has.

    https://github.com/ottogroup/koality/issues/599
    """
    assert _top_level_name(column) == name


def test_an_error_creating_a_check_names_its_bundle_and_index() -> None:
    """As the config model's errors do, in a config of many bundles (https://github.com/ottogroup/koality/issues/604)."""
    config = Config.model_validate(
        {
            "name": "n",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {},
            "check_bundles": [
                {
                    "name": "orders",
                    "checks": [
                        {"check_type": "CountCheck", "table": "t", "check_column": "*", "lower_threshold": 1},
                        {
                            "check_type": "RelCountChangeCheck",
                            "table": "t",
                            "check_column": "*",
                            "rolling_days": 3,
                            "upper_threshold": 1,
                        },
                    ],
                },
            ],
        },
    )

    with pytest.raises(
        KoalityError,
        match=r"^Bundle 'orders', check 1 \(RelCountChangeCheck\): RelCountChangeCheck requires a filter with type=",
    ):
        create_checks(config)


def _tagged_config() -> Config:
    return Config.model_validate(
        {
            "name": "tags",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {"tags": ["daily"], "lower_threshold": 0},
            "check_bundles": [
                {
                    "name": "orders",
                    "defaults": {"table": "orders", "tags": ["hourly"]},
                    "checks": [
                        {"check_type": "CountCheck", "check_column": "*"},
                        {"check_type": "CountCheck", "check_column": "*", "tags": ["nightly"], "lower_threshold": 1},
                    ],
                },
                {
                    "name": "products",
                    "defaults": {"table": "products"},
                    "checks": [{"check_type": "CountCheck", "check_column": "*"}],
                },
            ],
        },
    )


def test_tags_are_inherited_and_replaced() -> None:
    """A check's tags come from the nearest defaults, its own replace them (https://github.com/ottogroup/koality/issues/537)."""
    config = _tagged_config()
    assert [[check.tags for check in bundle.checks] for bundle in config.check_bundles] == [
        [["hourly"], ["nightly"]],
        [["daily"]],
    ]
    # Not what a check measures: the two counts of orders are the same metric, only their thresholds differ
    assert len(create_checks(config)) == 3


def test_selection() -> None:
    """A check matches one of each option's values, and every option given."""
    config = _tagged_config()
    assert Selection().positions(config) == [("orders", 0), ("orders", 1), ("products", 0)]
    assert Selection(tags=["hourly", "daily"]).positions(config) == [("orders", 0), ("products", 0)]
    assert Selection(bundles=["orders"], exclude_tags=["hourly"]).positions(config) == [("orders", 1)]
    assert Selection(check_types=["NullRatioCheck"]).positions(config) == []
    assert Selection(bundles=["orders"], tags=["nightly"]).options() == "--bundle orders --tag nightly"
    with pytest.raises(KoalityError, match="No check has the tag 'weekly'; the checks' tags are 'daily', 'hourly'"):
        Selection(exclude_tags=["weekly"]).check(config)
    with pytest.raises(KoalityError, match="No check type 'Count'"):
        Selection(check_types=["Count"]).check(config)


def test_a_selection_of_a_single_name_selects_that_one() -> None:
    """A name given as text is one name, not each name that is part of it (https://github.com/ottogroup/koality/issues/698)."""
    config = _tagged_config()
    config.check_bundles.append(config.check_bundles[1].model_copy(update={"name": "orders_eu"}))

    selection = Selection(bundles="orders_eu", tags="daily")

    assert selection == Selection(bundles=["orders_eu"], tags=["daily"])
    assert selection.positions(config) == [("orders_eu", 0)]
    assert selection._replace(bundles="orders").bundles == ("orders",)
    assert Selection(bundles=None, tags="") == Selection()  # ty: ignore[invalid-argument-type]
    selection.check(config)


def test_executor_refuses_a_selection_of_what_the_config_lacks(tmp_path: Path) -> None:
    """A misspelled bundle doesn't run no check and read green; the log file says it, as `koality run --bundle`'s.

    https://github.com/ottogroup/koality/issues/698
    """
    config = _tagged_config()
    config.defaults.log_path = str(tmp_path / "run.log")

    with pytest.raises(KoalityError, match="No bundle named 'nope'; the bundles are 'orders', 'products'"):
        CheckExecutor(config, selection=Selection(bundles=["nope"]), send_alerts=False)

    assert "KoalityError" in (tmp_path / "run.log").read_text(encoding="utf-8")
    # Also one set afterwards, for a run of days too; written to the log file, not alerted
    executor = CheckExecutor(config)
    executor._send_run_error_alerts = lambda *_, **__: pytest.fail("alerted")  # noqa: SLF001
    executor.selection = Selection(bundles=["nope"])
    (tmp_path / "run.log").unlink()
    with pytest.raises(KoalityError, match="No bundle named 'nope'"):
        executor.run([dt.date(2024, 1, 1)])
    assert "KoalityError" in (tmp_path / "run.log").read_text(encoding="utf-8")
    # Not read as a clean run
    assert (executor.check_failed, executor.check_errored, executor.result_dicts) == (True, True, [])


def test_executor_refuses_a_selection_of_no_check() -> None:
    """Names that all exist but together select no check: refused as by `koality run`, not a green run of none.

    https://github.com/ottogroup/koality/issues/738
    """
    config = _tagged_config()
    selection = Selection(bundles=["products"], tags=["nightly"])

    with pytest.raises(KoalityError, match=r"No check matches the selection \(--bundle products --tag nightly\)"):
        CheckExecutor(config, selection=selection, send_alerts=False)
    executor = CheckExecutor(config, send_alerts=False)
    executor.selection = selection
    with pytest.raises(KoalityError, match="No check matches the selection"):
        executor.find_missing_columns()
    # koality explain says so instead
    selection.check(config, allow_empty=True)


def test_executor_creates_the_selected_checks() -> None:
    """With their positions in the configuration, which the report names them by."""
    executor = CheckExecutor(_tagged_config(), selection=Selection(tags=["nightly", "daily"]))
    checks = executor._instantiate_checks()  # noqa: SLF001
    assert [check.table for check in checks] == ["orders", "products"]
    assert [check.origin for check in checks] == [("orders", 0, 1), ("products", 1, 0)]


def test_day_configs_move_the_date_filters() -> None:
    """Each day moves every date filter by its distance to the date filter's day, a table's own too, and the run's day.

    https://github.com/ottogroup/koality/issues/539
    """
    config = Config.model_validate(
        {
            "name": "days",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {"filters": {"day": {"column": "d", "value": "yesterday", "type": "date"}}},
            "check_bundles": [
                {
                    "name": "orders",
                    "checks": [
                        {
                            "check_type": "MatchRateCheck",
                            "left_table": "orders",
                            "right_table": "customers",
                            "check_column": "customer_id",
                            "join_columns": ["customer_id"],
                            "filters_right": {"day": {"value": "yesterday-1"}},
                            "lower_threshold": 0.99,
                        },
                    ],
                },
            ],
        },
    )
    with fixed_run_day(dt.date(2024, 3, 1)):
        moved = day_configs(config, [dt.date(2024, 1, 11), dt.date(2024, 1, 10)])
    assert [day for _, day in moved] == [dt.date(2024, 1, 11), dt.date(2024, 1, 12)]
    (first, _), _ = moved
    (check,) = first.check_bundles[0].checks
    assert (check.filters["day"].value, check.filters_right["day"].value) == ("2024-01-10", "2024-01-09")
    # The configuration itself stays
    assert config.check_bundles[0].checks[0].filters["day"].value == "yesterday"


def test_day_configs_of_a_date_filter_of_the_tables_only() -> None:
    """A two-table check's day is its left table's date filter's, without a shared one."""
    config = Config.model_validate(
        {
            "name": "days",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {},
            "check_bundles": [
                {
                    "name": "orders",
                    "checks": [
                        {
                            "check_type": "MatchRateCheck",
                            "left_table": "orders",
                            "right_table": "customers",
                            "check_column": "customer_id",
                            "join_columns": ["customer_id"],
                            "filters_left": {"day": {"column": "d", "value": "yesterday", "type": "date"}},
                            "filters_right": {"day": {"column": "d", "value": "yesterday-1", "type": "date"}},
                            "lower_threshold": 0.99,
                        },
                    ],
                },
            ],
        },
    )
    with fixed_run_day(dt.date(2024, 3, 1)):
        ((moved, day),) = day_configs(config, [dt.date(2024, 1, 10)])
    (check,) = moved.check_bundles[0].checks
    assert day == dt.date(2024, 1, 11)
    assert (check.filters_left["day"].value, check.filters_right["day"].value) == ("2024-01-10", "2024-01-09")


@pytest.mark.unit
@pytest.mark.parametrize(
    ("column", "read"),
    [
        ("Info.shop", {("info", "shop")}),
        ("order", {("order",)}),
        ('"d"::DATE', {("d",)}),
        ("CAST(D AS DATE)", {("d",)}),
        ('"my col" || info.shop', {("my col",), ("info", "shop")}),
        ("date_diff('day', d, current_date)", {("d",)}),
        ('"Info"."shop"', {("info", "shop")}),
        ("list_filter(l, lambda x: x > n)", {("l",), ("n",)}),
        ("list_transform(l, (x, i) -> x + i)", {("l",)}),
        ("list_sum(list_transform(items, lambda s: s.price))", {("items",)}),
        ("len(list_filter(l, x -> x > 0)) + x", {("l",), ("x",)}),
        ("list_transform(l, lambda x: 0)", {("l",)}),
        ("payload->'$.shop'", {("payload",)}),
        ("ts::DATE -- local\n", {("ts",)}),
        ("ts::DATE -- local\r", {("ts",)}),
        ("(SELECT max(d) FROM t)", set()),
        ("d ORDER BY 1", 'syntax error at or near "ORDER"'),
        ("d; SELECT 1", "a semicolon, which ends the run's statement"),
        ("d + $1", "a parameter, which the run doesn't set"),
        ("amount > 0", {("amount",)}),
        ("SUM(amount)", "an aggregate or a window function, which a filter (WHERE) can't take"),
        ("row_number() OVER ()", "an aggregate or a window function, which a filter (WHERE) can't take"),
        ("list_sum(l) + greatest(1, 2)", {("l",)}),
        ("nope.upper()", {("nope",)}),
        ("info.channel.upper()", {("info", "channel")}),
        ("main.upper(shop)", {("shop",)}),
        ("lag(k)", "an aggregate or a window function, which a filter (WHERE) can't take"),
        ("unnest(l)", "an aggregate or a window function, which a filter (WHERE) can't take"),
        ("d -- why", "a line comment hides the rest of the run's line"),
        ("d;", "a semicolon, which ends the run's statement"),
        ("d; --", "a semicolon, which ends the run's statement"),
        ("replace(\"menge_ä\", ';', ',')", {("menge_ä",)}),
        ('concat("ä") -- c', "a line comment hides the rest of the run's line"),
        ("info.channel = 'A", "unterminated string literal"),
        ('"amount" x', 'syntax error at or near "x"'),
        ('"amount', "unterminated quoted identifier"),
    ],
)
def test_the_columns_an_expression_references(column: str, read: set[tuple[str, ...]] | str) -> None:
    """As DuckDB reads a column as written: an expression's columns, or why it can't parse it.

    https://github.com/ottogroup/koality/issues/616
    """
    assert _referenced_columns(column) == (read if isinstance(read, str) else frozenset(read))


@pytest.mark.unit
def test_a_column_duckdb_can_t_take_has_no_condition() -> None:
    """A lone surrogate, which can't be encoded, isn't an error of the run (https://github.com/ottogroup/koality/issues/871)."""
    assert _parsed_condition("a\ud800 + 1") is None


@pytest.mark.unit
@pytest.mark.parametrize(
    ("path", "table", "direct", "found"),
    [
        (("amount",), "orders", True, True),
        (("orders", "amount"), "orders", True, True),
        (("main", "orders", "amount"), "orders", True, True),
        (("s", "orders", "amount"), "s.orders", True, True),
        (("other", "orders", "amount"), "orders", True, False),
        (("main", "orders", "amount"), "s.orders", True, False),
        (("orders", "nope"), "orders", True, False),
        (("orders", "amount"), "dbo.orders", False, True),
        (("dbo", "orders", "amount"), "dbo.orders", False, False),
    ],
)
def test_a_column_qualified_with_its_table(path: tuple[str, ...], table: str, direct: bool, found: bool) -> None:  # noqa: FBT001
    """As DuckDB binds it in the table's query, a side's rows aliased by the table's name (https://github.com/ottogroup/koality/issues/621)."""
    assert _has_column(path, _table_qualifiers(table, direct=direct), {"amount"}) is found


@pytest.mark.unit
def test_athena_computes_no_set_with_numbers_at_the_source() -> None:
    """Untested whether the athena extension evaluates `typeof`: its rows are fetched (https://github.com/ottogroup/koality/issues/585)."""
    check = ValueSetCheck("src", None, "t", "n", value_set=[1, 2], direction="values_in_set")

    assert check.source_aggregate(AthenaBackend(duckdb.connect(), "src", _provider("athena"))) is None
    assert check.source_aggregate(DuckDBBackend(duckdb.connect(), "src", _provider("duckdb"))) is not None


@pytest.mark.unit
@pytest.mark.parametrize("keyword", ["duckdb_connection", "send_alert", "verbos"])
def test_executor_rejects_an_unknown_keyword(minimal_config: Config, keyword: str) -> None:
    """A misspelled option isn't ignored, e.g. send_alert=False sending the alerts.

    https://github.com/ottogroup/koality/issues/695
    """
    with pytest.raises(TypeError, match=f"unexpected keyword argument '{keyword}'"):
        CheckExecutor(minimal_config, duckdb.connect(), **{keyword: False})


@pytest.mark.unit
def test_a_problem_keeps_a_quoted_value_with_a_line_starting_with_line(minimal_config: Config) -> None:
    """Only DuckDB's quote of the query at the end is dropped (https://github.com/ottogroup/koality/issues/773)."""
    executor = CheckExecutor(minimal_config, duckdb_client=duckdb.connect())
    text = "Conversion Error: Could not convert string 'x\nLINE 9: ok' to INT32"
    error = duckdb.ConversionException(f"{text}\n\nLINE 1: SELECT CAST(s AS INT)\n       ^^^^")
    wrapped = DatabaseError("Could not stage orders")
    wrapped.__cause__ = error

    assert executor._problem_text(error) == "Conversion Error: Could not convert string 'x LINE 9: ok' to INT32"  # noqa: SLF001
    assert executor._problem_text(wrapped) == (  # noqa: SLF001
        "Could not stage orders: Conversion Error: Could not convert string 'x LINE 9: ok' to INT32"
    )


@pytest.mark.unit
def test_a_problem_masks_a_value_of_several_lines(minimal_config: Config) -> None:
    """Before its lines are joined, where the value is no longer found (https://github.com/ottogroup/koality/issues/790)."""
    value = "line-one-secret\r\nline-two-secret"
    executor = CheckExecutor(minimal_config, duckdb_client=duckdb.connect(), masked_values=(value,))
    error = duckdb.ConversionException(f"Conversion Error: Could not convert string '{value}' to INT32")
    wrapped = DatabaseError("Could not stage orders")
    wrapped.__cause__ = error

    assert executor._problem_text(error) == "Conversion Error: Could not convert string '***' to INT32"  # noqa: SLF001
    assert executor._problem_text(wrapped) == (  # noqa: SLF001
        "Could not stage orders: Conversion Error: Could not convert string '***' to INT32"
    )


@pytest.mark.unit
def test_a_table_that_can_t_be_looked_up_is_reported_masked_and_whole() -> None:
    """Not only its error's first line, which a value of several lines isn't found in.

    https://github.com/ottogroup/koality/issues/790, https://github.com/ottogroup/koality/issues/791
    """
    value = "line-one-secret\nline-two-secret"
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src; CREATE TABLE src.orders AS SELECT 1 AS id")
    config = Config.model_validate(
        {
            "name": "lookup",
            "database_setup": "",
            "database_accessor": "src",
            "defaults": {"table": "orders", "lower_threshold": 0},
            "check_bundles": [{"name": "b", "checks": [{"check_type": "CountCheck", "check_column": "id"}]}],
        },
    )
    executor = CheckExecutor(config, duckdb_client=conn, masked_values=(value,), send_alerts=False)

    def unbindable(sql: str) -> None:
        raise NotImplementedError(sql)

    def refused(table: str) -> list[str]:
        msg = f"IO Error: {table}: login with key '{value}' refused: try again"
        raise duckdb.IOException(msg)

    executor.backend.bind = unbindable  # ty: ignore[invalid-assignment]
    executor.backend.columns = refused  # ty: ignore[invalid-assignment]

    (problem,) = executor.find_missing_columns()

    assert problem.endswith("can't be read: IO Error: orders: login with key '***' refused: try again")


@pytest.mark.unit
def test_masked_values_are_masked_for_python_callers(caplog: pytest.LogCaptureFixture) -> None:
    """In the problems, the plans and the log (https://github.com/ottogroup/koality/issues/811)."""
    value = "tenant-4711-key"
    conn = duckdb.connect()
    conn.execute(f"ATTACH ':memory:' AS \"{value}\"")
    conn.execute("CREATE TABLE orders AS SELECT range::VARCHAR AS id, range AS other FROM range(9)")
    conn.execute(f"CREATE VIEW v AS SELECT * FROM orders WHERE id || other <> '{value}'")  # noqa: S608 - the test's own value
    config = Config.model_validate(
        {
            "name": "masked",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {
                "table": "v",
                "lower_threshold": 0,
                "persist_results": True,
                "result_accessor": "nope",
                "result_table": "results",
            },
            "check_bundles": [{"name": "b", "checks": [{"check_type": "CountCheck", "check_column": "id"}]}],
        },
    )
    executor = CheckExecutor(config, duckdb_client=conn, masked_values=(value,), send_alerts=False)

    problems = executor.find_missing_columns()
    explanation = explain(config, executor)

    assert problems == [
        "result_accessor: Database accessor 'nope' isn't an attached database; attached databases: ***.",
    ]
    assert "***" in explanation["checks"][0]["plan"]
    assert value not in str(explanation)

    def refused(table: str) -> list[str]:
        msg = f"IO Error: {table}: key '{value}' refused"
        raise duckdb.IOException(msg)

    executor.backend.columns = refused  # ty: ignore[invalid-assignment]
    with caplog.at_level("DEBUG", logger="koality.executor"):
        assert executor_module._table_columns("v", executor.backend) is None  # noqa: SLF001
    assert "key '***' refused" in caplog.text
    assert value not in caplog.text
