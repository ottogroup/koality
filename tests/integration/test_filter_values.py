# Copyright (c) 2026 koality maintainers
"""Filter values as YAML writes them select the rows they mean, in DuckDB and in an attached database."""

import duckdb
import pytest

from koality.executor import CheckExecutor
from koality.models import Config

pytestmark = pytest.mark.integration


def _counts(filters: str, accessor: str) -> list[float | None]:
    conn = duckdb.connect()
    prefix = ""
    if accessor:
        conn.execute(f"ATTACH ':memory:' AS {accessor}")
        prefix = f"{accessor}."
    # ds is text, as e.g. a partition column of a raw table
    rows = "('2024-01-10', NULL), ('2024-01-10', 'x'), ('2024-01-11', NULL)"
    conn.execute(f"CREATE TABLE {prefix}t AS SELECT * FROM (VALUES {rows}) AS t(ds, deleted_at)")  # noqa: S608
    config = Config.from_yaml(
        f"""
name: filters
database_setup: ""
database_accessor: "{accessor}"
defaults: {{table: t, upper_threshold: 1000}}
check_bundles:
  - name: b
    checks:
      - {{check_type: CountCheck, check_column: "*", filters: {filters}}}
""",
    )
    return [result["VALUE"] for result in CheckExecutor(config, duckdb_client=conn, send_alerts=False).run()]


@pytest.mark.parametrize("accessor", ["", "src"])
@pytest.mark.parametrize(
    ("filters", "count"),
    [
        # An unquoted YAML date on a text column (https://github.com/ottogroup/koality/issues/432)
        ("{day: {column: ds, value: 2024-01-10}}", 2),
        ("{day: {column: ds, value: [2024-01-10, 2024-01-11], operator: IN}}", 3),
        # A check's own null is IS NULL (https://github.com/ottogroup/koality/issues/430)
        ("{gone: {column: deleted_at, value: null}}", 2),
        # An identifier filter's null with != is IS NOT NULL (https://github.com/ottogroup/koality/issues/551)
        ("{kept: {column: deleted_at, value: null, operator: '!=', type: identifier}}", 1),
        # Each date of a list (https://github.com/ottogroup/koality/issues/424)
        ("{days: {column: ds, value: ['2024-01-11T08:00:00Z', yesterday], operator: IN, parse_as_date: true}}", 1),
    ],
)
def test_a_filter_value_selects_the_rows_it_means(filters: str, count: int, accessor: str) -> None:
    """The check counts the rows the filter's value means, also fetched from an attached database."""
    assert _counts(filters, accessor) == [count]


@pytest.mark.parametrize("accessor", ["", "src"])
def test_an_unquoted_yaml_timestamp_selects_the_text_it_is_written_as(accessor: str) -> None:
    """In a filter and a value set, on a text column of ISO timestamps (https://github.com/ottogroup/koality/issues/682)."""
    conn = duckdb.connect()
    prefix = ""
    if accessor:
        conn.execute(f"ATTACH ':memory:' AS {accessor}")
        prefix = f"{accessor}."
    rows = "('2024-03-20T08:00:00Z'), ('2024-03-20T12:00:00Z'), ('2024-03-20T18:00:00Z')"
    conn.execute(f"CREATE TABLE {prefix}events AS SELECT * FROM (VALUES {rows}) AS t(created_at)")  # noqa: S608
    config = Config.from_yaml(
        f"""
name: timestamps
database_setup: ""
database_accessor: "{accessor}"
defaults: {{table: events, monitor_only: true}}
check_bundles:
  - name: b
    checks:
      - check_type: CountCheck
        check_column: "*"
        filters: {{at: {{column: created_at, value: 2024-03-20T12:00:00Z}}}}
      - check_type: CountCheck
        check_column: "*"
        metric_name: rows_until_noon
        filters: {{until: {{column: created_at, value: 2024-03-20T12:00:00Z, operator: "<="}}}}
      - check_type: ValueSetCheck
        check_column: created_at
        direction: values_in_set
        value_set: [2024-03-20T08:00:00Z, 2024-03-20T12:00:00Z, 2024-03-20T18:00:00Z]
""",
    )
    results = CheckExecutor(config, duckdb_client=conn, send_alerts=False).run()
    assert [result["VALUE"] for result in results] == [1, 2, 1.0]
