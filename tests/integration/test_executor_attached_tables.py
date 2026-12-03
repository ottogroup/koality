# Copyright (c) 2026 koality maintainers
"""Integration tests for reading source tables from an attached (non-BigQuery) database."""

import duckdb
import pytest
from pydantic_yaml import parse_yaml_raw_as

from koality.exceptions import DatabaseError, KoalityError
from koality.executor import CheckExecutor
from koality.models import Config

pytestmark = pytest.mark.integration

ROWS_PER_DATE = 10
SALES_ROWS_PER_DATE = 5

# An in-memory database attached as `warehouse`, with `main.orders` and `sales.orders`
WAREHOUSE_SETUP = """
ATTACH ':memory:' AS warehouse;
CREATE TABLE warehouse.main.orders AS
  SELECT DATE '2024-01-01' + CAST(i % 3 AS INTEGER) AS d, i FROM range(30) t(i);
CREATE SCHEMA warehouse.sales;
CREATE TABLE warehouse.sales.orders AS
  SELECT DATE '2024-01-01' + CAST(i % 3 AS INTEGER) AS d, i FROM range(15) t(i);
"""


def _config(table: str, database_setup: str = WAREHOUSE_SETUP, database_accessor: str = "warehouse") -> Config:
    content = f"""
name: attached
database_setup: ""
database_accessor: "{database_accessor}"
defaults:
  filters:
    d:
      column: d
      value: "2024-01-01"
      type: date
check_bundles:
  - name: orders
    defaults:
      table: '{table}'
    checks:
      - check_type: CountCheck
        check_column: "*"
"""
    config = parse_yaml_raw_as(Config, content)
    config.database_setup = database_setup
    return config


def _run(config: Config) -> list[dict]:
    executor = CheckExecutor(config)
    try:
        return executor()
    finally:
        executor.duckdb_client.close()


@pytest.mark.parametrize(
    ("table", "expected"),
    [
        ("orders", ROWS_PER_DATE),
        ("main.orders", ROWS_PER_DATE),
        ("warehouse.orders", ROWS_PER_DATE),
        ("warehouse.main.orders", ROWS_PER_DATE),
        ("sales.orders", SALES_ROWS_PER_DATE),
        ("warehouse.sales.orders", SALES_ROWS_PER_DATE),
    ],
)
def test_checks_read_tables_from_attached_database(table: str, expected: int) -> None:
    """Tables resolve inside the attached accessor catalog without a `USE` statement."""
    results = _run(_config(table))

    assert results[0]["RESULT"] == "SUCCESS"
    assert results[0]["VALUE"] == expected
    assert results[0]["TABLE"] == table


def test_same_table_name_in_default_catalog_is_not_read() -> None:
    """A same-named table in the default catalog must not shadow the accessor's table."""
    setup = WAREHOUSE_SETUP + "CREATE TABLE memory.main.orders AS SELECT DATE '2024-01-01' AS d, 1 AS i;\n"

    assert _run(_config("orders", setup))[0]["VALUE"] == ROWS_PER_DATE


def test_temp_table_falls_back_to_default_lookup() -> None:
    """TEMP tables live in DuckDB's `temp` catalog and are still found, as before qualification."""
    setup = "CREATE TEMP TABLE orders AS SELECT DATE '2024-01-01' AS d, i FROM range(3) t(i);"

    assert _run(_config("orders", setup, "memory"))[0]["VALUE"] == 3


def test_unquoted_dot_always_separates_name_parts() -> None:
    """`my.orders` means schema `my`, table `orders`; a literal dot must be quoted (see quoted-name test)."""
    setup = """CREATE TABLE "my.orders" AS SELECT DATE '2024-01-01' AS d, i FROM range(3) t(i);"""

    with pytest.raises(DatabaseError, match=r"Failed to load data for table my\.orders"):
        _run(_config("my.orders", setup, "memory"))


def test_missing_accessor_table_does_not_fall_back_to_other_catalog() -> None:
    """If the accessor's table is missing, a same-named table in another catalog must not be read."""
    setup = (
        "ATTACH ':memory:' AS warehouse;"
        "CREATE TABLE memory.main.orders AS SELECT DATE '2024-01-01' AS d, i FROM range(3) t(i);"
    )
    with pytest.raises(DatabaseError, match="Failed to load data for table orders"):
        _run(_config("orders", setup))


@pytest.mark.parametrize("database_accessor", ["warehouse", ""])
def test_quoted_table_name_with_dot(database_accessor: str) -> None:
    """A double-quoted part may contain a dot, with or without an accessor."""
    catalog = "warehouse" if database_accessor else "memory"
    setup = (
        "ATTACH ':memory:' AS warehouse;"  # noqa: S608
        f"""CREATE TABLE {catalog}.main."my.orders" AS SELECT DATE '2024-01-01' AS d, i FROM range(3) t(i);"""
    )

    assert _run(_config('"my.orders"', setup, database_accessor))[0]["VALUE"] == 3


def test_missing_table_still_fails() -> None:
    """When neither the accessor catalog nor the default lookup has the table, the run fails."""
    with pytest.raises(DatabaseError, match="Failed to load data for table missing"):
        _run(_config("missing"))


def test_schema_qualified_table_without_accessor(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Without an accessor, a `schema.table` name is quoted per part instead of as one identifier."""
    duckdb_client.execute("CREATE SCHEMA sales")
    duckdb_client.execute(
        "CREATE TABLE sales.orders AS SELECT DATE '2024-01-01' + CAST(i % 3 AS INTEGER) AS d, i FROM range(15) t(i)",
    )
    results = CheckExecutor(_config("sales.orders", "", ""), duckdb_client=duckdb_client)()

    assert results[0]["VALUE"] == SALES_ROWS_PER_DATE


def test_filter_error_does_not_fall_back_to_default_lookup(caplog: pytest.LogCaptureFixture) -> None:
    """A catalog error raised by a filter (not the table name) must not trigger the default-lookup fallback."""
    setup = "CREATE TABLE orders AS SELECT DATE '2024-01-01' AS d, i FROM range(3) t(i);"
    config = _config("orders", setup, "memory")
    config.check_bundles[0].checks[0].filters["d"].column = "no_such_fn(d)"

    with pytest.raises(DatabaseError, match="Failed to load data for table orders"):
        _run(config)
    assert "not found as" not in caplog.text


def test_fallback_does_not_follow_search_path_into_other_catalog() -> None:
    """The fallback must not read a same-named table from another catalog listed in `search_path`."""
    setup = (
        "ATTACH ':memory:' AS other;"
        "CREATE TABLE other.main.orders AS SELECT DATE '2024-01-01' AS d, i FROM range(3) t(i);"
        "SET search_path = 'memory.main,other.main';"
    )
    with pytest.raises(DatabaseError, match="Failed to load data for table orders"):
        _run(_config("orders", setup, "memory"))


@pytest.mark.parametrize("database_accessor", ["warehouse", ""])
@pytest.mark.parametrize("table", ['"orders"x', "a.b.c.d"])
def test_malformed_table_name_fails_before_running(database_accessor: str, table: str) -> None:
    """An unparsable or over-qualified table name is rejected when checks are created."""
    with pytest.raises(KoalityError, match="Invalid table name"):
        _run(_config(table, database_accessor=database_accessor))
