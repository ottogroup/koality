# Copyright (c) 2026 koality maintainers
"""Integration tests for reading source tables from an attached (non-BigQuery) database."""

from pathlib import Path

import duckdb
import pytest

from koality.exceptions import DatabaseError, KoalityError
from koality.executor import CheckExecutor
from koality.models import Config
from koality.utils import identify_database_provider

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
        lower_threshold: 1
"""
    config = Config.from_yaml(content)
    config.database_setup = database_setup
    return config


def _run(config: Config) -> list[dict]:
    executor = CheckExecutor(config)
    try:
        return executor.run()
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


def test_a_missing_tables_error_is_logged_without_traceback(caplog: pytest.LogCaptureFixture) -> None:
    """Its traceback only at debug level (`koality run -v`): the error says it (https://github.com/ottogroup/koality/issues/655)."""
    with caplog.at_level("DEBUG", logger="koality.executor"), pytest.raises(DatabaseError):
        _run(_config("missing"))

    records = [record for record in caplog.records if record.getMessage().startswith("Failed to load data for table")]
    # With its messages escaped (https://github.com/ottogroup/koality/issues/739)
    assert [(record.levelname, record.getMessage().split("\n", 2)[:2]) for record in records] == [
        ("DEBUG", ["Failed to load data for table missing", "Traceback (most recent call last):"]),
    ]


def test_a_misspelled_database_accessor_names_the_attached_databases() -> None:
    """https://github.com/ottogroup/koality/issues/659."""
    with pytest.raises(
        DatabaseError,
        match=r"^Database accessor 'warehose' isn't an attached database; attached databases: warehouse\.$",
    ):
        _run(_config("orders", database_accessor="warehose"))


@pytest.mark.parametrize(
    ("setup", "notes"),
    [
        (
            WAREHOUSE_SETUP,
            [
                (
                    "Without a database_accessor, the tables are read from the current database (memory); attached "
                    "databases: warehouse. Set e.g. `database_accessor: warehouse` to read the tables there."
                ),
            ],
        ),
        # Nothing attached: nothing to name
        ("", []),
        # Not the database it was read from
        (
            "ATTACH ':memory:' AS warehouse; ATTACH ':memory:' AS shop; USE warehouse;",
            [
                (
                    "Without a database_accessor, the tables are read from the current database (warehouse); "
                    "attached databases: shop. Set e.g. `database_accessor: shop` to read the tables there."
                ),
            ],
        ),
    ],
    ids=["attached", "none attached", "used"],
)
def test_a_missing_table_without_database_accessor_names_the_attached_databases(setup: str, notes: list[str]) -> None:
    """The table may be in an attached database (https://github.com/ottogroup/koality/issues/659)."""
    with pytest.raises(DatabaseError, match="Error while executing data check query on orders") as excinfo:
        _run(_config("orders", setup, database_accessor=""))

    assert getattr(excinfo.value, "__notes__", []) == notes


def test_a_missing_table_of_a_database_has_no_note_of_the_attached_databases() -> None:
    """Its database is named: database_accessor wouldn't find it (https://github.com/ottogroup/koality/issues/659)."""
    with pytest.raises(DatabaseError, match=r"Error while executing data check query on warehouse\.nope") as excinfo:
        _run(_config("warehouse.nope", database_accessor=""))

    assert not hasattr(excinfo.value, "__notes__")


def test_a_misspelled_database_accessor_names_the_connections_database_file(tmp_path: Path) -> None:
    """Which is an accessor too, unlike an in-memory connection's `memory` (https://github.com/ottogroup/koality/issues/659)."""
    conn = duckdb.connect(str(tmp_path / "warehouse.duckdb"))
    try:
        with pytest.raises(DatabaseError, match=r"attached databases: warehouse\.$"):
            identify_database_provider(conn, "warehose")
    finally:
        conn.close()


def test_a_misspelled_database_accessor_names_a_used_database_but_not_duckdbs_own() -> None:
    """Also after `USE` (https://github.com/ottogroup/koality/issues/659)."""
    with pytest.raises(DatabaseError, match=r"attached databases: warehouse\.$"):
        _run(_config("orders", WAREHOUSE_SETUP + "USE warehouse;", database_accessor="warehose"))


def _with_wrapped_queries(executor: CheckExecutor) -> list[str]:
    """Make `executor`'s backend raise its queries' DuckDB errors as a DatabaseError (as `Backend` allows)."""
    queries = []
    original = executor.backend.query

    def wrapping(sql: str) -> duckdb.DuckDBPyRelation:
        queries.append(sql)
        try:
            return original(sql)
        except duckdb.Error as e:
            msg = "Could not read the source"
            raise DatabaseError(msg) from e

    executor.backend.query = wrapping
    return queries


@pytest.mark.parametrize("key_columns", [None, ["k"]])
def test_a_backend_s_error_for_a_missing_table_fails_its_fetch_once(
    caplog: pytest.LogCaptureFixture,
    key_columns: list[str] | None,
) -> None:
    """Wrapped as a DuckDB error is, without a second fetch without the key columns.

    https://github.com/ottogroup/koality/issues/595
    """
    check = {"check_type": "NullRatioCheck", "check_column": "i", "upper_threshold": 0}
    if key_columns:
        check["diagnostics"] = {"key_columns": key_columns}
    config = Config.model_validate(
        {
            "name": "attached",
            "database_setup": WAREHOUSE_SETUP,
            "database_accessor": "warehouse",
            "defaults": {"table": "missing", "filters": {"d": {"column": "d", "value": "2024-01-01", "type": "date"}}},
            "check_bundles": [{"name": "b", "checks": [check]}],
        },
    )
    executor = CheckExecutor(config, send_alerts=False)
    try:
        queries = _with_wrapped_queries(executor)
        with pytest.raises(DatabaseError, match="Failed to load data for table missing"):
            executor.run()
    finally:
        executor.duckdb_client.close()

    # Besides a lookup of its columns (`LIMIT 0`), for the key columns
    assert len([query for query in queries if "LIMIT 0" not in query]) == 1
    assert "without" not in caplog.text


def test_schema_qualified_table_without_accessor(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Without an accessor, a `schema.table` name is quoted per part instead of as one identifier."""
    duckdb_client.execute("CREATE SCHEMA sales")
    duckdb_client.execute(
        "CREATE TABLE sales.orders AS SELECT DATE '2024-01-01' + CAST(i % 3 AS INTEGER) AS d, i FROM range(15) t(i)",
    )
    results = CheckExecutor(_config("sales.orders", "", ""), duckdb_client=duckdb_client).run()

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


@pytest.mark.parametrize("database_accessor", ["warehouse", ""])
@pytest.mark.parametrize("variant", ["plain", "key_columns", "aggregate_at_source", "wrapped"])
def test_a_date_filter_value_that_isnt_a_date_is_its_tables_checks_error(database_accessor: str, variant: str) -> None:
    """Not the run's error: the other tables' checks run (https://github.com/ottogroup/koality/issues/683)."""
    prefix = f"{database_accessor}." if database_accessor else ""
    attach = f"ATTACH ':memory:' AS {database_accessor};" if database_accessor else ""
    check = {"check_type": "CountCheck", "check_column": "*", "lower_threshold": 1}
    if variant == "key_columns":
        check["diagnostics"] = {"key_columns": ["amount"]}

    def bundle(name: str, column: str) -> dict:
        filters = {"day": {"column": column, "value": "2024-01-05", "type": "date"}}
        return {"name": name, "defaults": {"table": name, "filters": filters}, "checks": [check]}

    config = Config.model_validate(
        {
            "name": "bad_date",
            "database_setup": f"{attach}"  # noqa: S608
            f"CREATE TABLE {prefix}orders AS SELECT * FROM (VALUES ('2024-01-05', 1), ('', 3)) v(order_date, amount);"
            f"CREATE TABLE {prefix}customers AS SELECT DATE '2024-01-05' AS created, 1 AS amount;",
            "database_accessor": database_accessor,
            "defaults": {"aggregate_at_source": variant == "aggregate_at_source"},
            "check_bundles": [bundle("orders", "order_date"), bundle("customers", "created")],
        },
    )
    executor = CheckExecutor(config, send_alerts=False)
    try:
        if variant == "wrapped":
            _with_wrapped_queries(executor)
        results = executor.run()
    finally:
        executor.duckdb_client.close()

    assert [(result["TABLE"], result["RESULT"]) for result in results] == [
        ("orders", "ERROR"),
        ("customers", "SUCCESS"),
    ]
    message = executor.checks[0].message
    assert 'Conversion Error: invalid date field format: ""' in message
    assert "koality_stage" not in message
