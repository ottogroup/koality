# Copyright (c) 2026 koality maintainers
"""Integration tests ensuring fetched data is staged without modifying source tables."""

from collections.abc import Callable
from pathlib import Path
from unittest.mock import patch

import duckdb
import pytest

from koality.checks import CountCheck, ReconciliationCheck
from koality.exceptions import KoalityError
from koality.executor import CheckExecutor
from koality.models import Config

SOURCE_ROWS = 30
ROWS_PER_DATE = 10


def _create_orders(conn: duckdb.DuckDBPyConnection) -> None:
    conn.execute(
        "CREATE TABLE orders AS SELECT DATE '2024-01-01' + CAST(i % 3 AS INTEGER) AS d, i FROM range(30) t(i)",
    )


def _config(database_setup: str, database_accessor: str, date: str = "2024-01-01") -> Config:
    content = f"""
name: staging
database_setup: |
  {database_setup}
database_accessor: {database_accessor}
defaults:
  filters:
    d:
      column: d
      value: "{date}"
      type: date
check_bundles:
  - name: orders
    defaults:
      table: orders
    checks:
      - check_type: CountCheck
        check_column: "*"
        lower_threshold: 1
"""
    return Config.from_yaml(content)


@pytest.mark.integration
def test_attached_source_table_is_not_overwritten_with_use(tmp_path: Path) -> None:
    """A `USE <accessor>` in database_setup must not lead to the source table being replaced."""
    db_path = tmp_path / "warehouse.duckdb"
    with duckdb.connect(str(db_path)) as conn:
        _create_orders(conn)

    config = _config(f"ATTACH '{db_path}' AS warehouse; USE warehouse;", "warehouse")
    executor = CheckExecutor(config)
    results = executor.run()
    executor.duckdb_client.close()

    assert results[0]["VALUE"] == ROWS_PER_DATE
    with duckdb.connect(str(db_path), read_only=True) as conn:
        assert conn.execute("SELECT COUNT(*) FROM orders").fetchall() == [(SOURCE_ROWS,)]


@pytest.mark.integration
def test_default_catalog_source_table_is_not_overwritten(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Using the default in-memory catalog as accessor must not replace the source table."""
    _create_orders(duckdb_client)

    executor = CheckExecutor(_config("", "memory"), duckdb_client=duckdb_client)
    results = executor.run()

    assert results[0]["VALUE"] == ROWS_PER_DATE
    assert duckdb_client.execute("SELECT COUNT(*) FROM memory.main.orders").fetchall() == [(SOURCE_ROWS,)]


@pytest.mark.integration
def test_repeated_runs_on_same_connection(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Consecutive executors on the same connection each stage the unmodified source data."""
    _create_orders(duckdb_client)
    config = _config("", "memory")

    first = CheckExecutor(config, duckdb_client=duckdb_client).run()
    second = CheckExecutor(config, duckdb_client=duckdb_client).run()

    assert first[0]["VALUE"] == second[0]["VALUE"] == ROWS_PER_DATE


@pytest.mark.integration
def test_read_only_connection_can_stage(tmp_path: Path) -> None:
    """Staging works on a read-only session, which guarantees sources are never written."""
    db_path = tmp_path / "warehouse.duckdb"
    with duckdb.connect(str(db_path)) as conn:
        _create_orders(conn)

    with duckdb.connect(str(db_path), read_only=True) as conn:
        catalog = conn.execute("SELECT current_database()").fetchall()[0][0]
        results = CheckExecutor(_config("", catalog), duckdb_client=conn).run()

    assert results[0]["VALUE"] == ROWS_PER_DATE


@pytest.mark.integration
def test_user_catalog_named_like_staging_is_untouched(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """A user catalog that looks like a staging catalog is neither used nor modified."""
    _create_orders(duckdb_client)
    duckdb_client.execute("ATTACH ':memory:' AS koality_stage")
    duckdb_client.execute("CREATE TABLE koality_stage.main.orders AS SELECT * FROM memory.main.orders")

    results = CheckExecutor(_config("", "memory"), duckdb_client=duckdb_client).run()

    assert results[0]["VALUE"] == ROWS_PER_DATE
    assert duckdb_client.execute("SELECT COUNT(*) FROM koality_stage.main.orders").fetchall() == [(SOURCE_ROWS,)]


@pytest.mark.integration
def test_staging_catalog_is_detached_after_run(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Staged data is released once checks have run, also when a check errors."""
    _create_orders(duckdb_client)
    executor = CheckExecutor(_config("", "memory"), duckdb_client=duckdb_client)
    executor.run()

    failing = CheckExecutor(_config("", "memory"), duckdb_client=duckdb_client)
    with patch.object(CheckExecutor, "_run_checks", side_effect=RuntimeError("boom")), pytest.raises(RuntimeError):
        failing()

    attached = {row[0] for row in duckdb_client.execute("SELECT database_name FROM duckdb_databases()").fetchall()}
    assert executor.staging_catalog not in attached
    assert failing.staging_catalog not in attached
    # Checks no longer point at the detached catalog
    assert all(check.staging_catalog is None for check in executor.checks + failing.checks)


@pytest.mark.integration
def test_executors_on_same_connection_are_isolated(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Each executor stages into its own catalog, so their staged data cannot clash."""
    _create_orders(duckdb_client)
    first = CheckExecutor(_config("", "memory"), duckdb_client=duckdb_client)
    # Stages an empty extract of the same table (no rows on that date)
    second = CheckExecutor(_config("", "memory", date="2024-01-31"), duckdb_client=duckdb_client)
    run_checks = CheckExecutor._run_checks  # noqa: SLF001

    def run_second_in_between(executor: CheckExecutor) -> list[dict]:
        if executor is first:
            second.execute_checks()
        return run_checks(executor)

    with patch.object(CheckExecutor, "_run_checks", run_second_in_between):
        first.execute_checks()

    assert first.result_dicts[0]["VALUE"] == ROWS_PER_DATE
    assert second.result_dicts[0]["METRIC_NAME"] == "data_exists"


@pytest.mark.integration
def test_directly_constructed_check_reads_unstaged_table(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """A check used without the executor queries the given table of the connection, without a database_accessor."""
    _create_orders(duckdb_client)
    check = CountCheck(
        database_accessor="",
        database_provider=None,
        table="orders",
        check_column="*",
        filters={"d": {"column": "d", "value": "2024-01-01", "type": "date"}},
    )

    assert check(duckdb_client)["VALUE"] == ROWS_PER_DATE


@pytest.mark.integration
@pytest.mark.parametrize(
    "run",
    [
        lambda check, conn: check(conn),
        lambda check, conn: check.check(conn),
        # Binding it, as validate --connect does on the staged data (https://github.com/ottogroup/koality/issues/650)
        lambda check, conn: check.query_error(conn),
    ],
)
def test_directly_constructed_check_with_accessor_refuses_to_run(
    duckdb_client: duckdb.DuckDBPyConnection,
    run: Callable[[CountCheck, duckdb.DuckDBPyConnection], dict],
) -> None:
    """Without the executor's fetched data, a check with a database_accessor raises instead of reading another table.

    The same-named table of the connection's own database isn't the accessor's
    (https://github.com/ottogroup/koality/issues/689).
    """
    duckdb_client.sql("ATTACH ':memory:' AS shop")
    duckdb_client.sql("CREATE TABLE shop.orders AS SELECT i FROM range(100) t(i)")
    duckdb_client.sql("CREATE TABLE orders AS SELECT 1 AS i")

    # Also one naming the connection's own database
    for accessor in ("shop", "memory"):
        check = CountCheck(accessor, None, "orders", "*", lower_threshold=1)
        with pytest.raises(KoalityError, match=f"reads the database '{accessor}', whose data CheckExecutor fetches"):
            run(check, duckdb_client)


@pytest.mark.integration
@pytest.mark.parametrize("side", ["left_accessor", "right_accessor"])
def test_directly_constructed_two_table_check_with_a_side_elsewhere_refuses_to_run(
    duckdb_client: duckdb.DuckDBPyConnection,
    side: str,
) -> None:
    """A side in another database isn't read from the connection's same-named table either."""
    duckdb_client.sql("ATTACH ':memory:' AS shop")
    duckdb_client.sql("CREATE TABLE shop.orders AS SELECT i FROM range(100) t(i)")
    duckdb_client.sql("CREATE TABLE orders AS SELECT 1 AS i")
    check = ReconciliationCheck("", None, "orders", "orders", "rows", "COUNT(*)", upper_threshold=0, **{side: "shop"})

    with pytest.raises(KoalityError, match=r"The check of orders, orders reads the database 'shop'.* neither left_"):
        check(duckdb_client)


@pytest.mark.integration
@pytest.mark.parametrize("aggregate", ["COUNT(*)", "nope_fn(i)"])
def test_two_table_check_of_a_run_refuses_to_run_on_its_own_afterwards(
    duckdb_client: duckdb.DuckDBPyConnection,
    aggregate: str,
) -> None:
    """After the run, its remote side isn't staged: neither read from the detached catalog nor the run's error."""
    duckdb_client.sql("ATTACH ':memory:' AS shop")
    duckdb_client.sql("CREATE TABLE shop.orders AS SELECT i FROM range(100) t(i)")
    duckdb_client.sql("CREATE TABLE orders AS SELECT i FROM range(100) t(i)")
    check = {
        "check_type": "ReconciliationCheck",
        "left_table": "orders",
        "right_table": "orders",
        "right_accessor": "shop",
        "name": "rows",
        "aggregate": aggregate,
        "upper_threshold": 0,
    }
    config = Config.model_validate({"name": "two", "check_bundles": [{"name": "b", "checks": [check]}]})
    executor = CheckExecutor(config, duckdb_client=duckdb_client, send_alerts=False)
    executor.run()
    (check,) = executor.checks
    # How the run read its remote side stays
    assert (check.remote_staged.keys(), check.remote_error is not None) == (
        (set(), True) if aggregate == "nope_fn(i)" else ({"right"}, False)
    )

    with pytest.raises(KoalityError, match="reads the database 'shop', whose data CheckExecutor fetches"):
        check(duckdb_client)


@pytest.mark.integration
def test_check_with_accessor_reads_its_table_in_the_executor(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Run by the executor, the check with the accessor reads the accessor's table, not the same-named one."""
    duckdb_client.sql("ATTACH ':memory:' AS shop")
    duckdb_client.sql("CREATE TABLE shop.orders AS SELECT i FROM range(100) t(i)")
    duckdb_client.sql("CREATE TABLE orders AS SELECT 1 AS i")
    config = Config.model_validate(
        {
            "name": "shop",
            "database_accessor": "shop",
            "check_bundles": [
                {
                    "name": "orders",
                    "checks": [
                        {"check_type": "CountCheck", "table": "orders", "check_column": "*", "lower_threshold": 1},
                    ],
                },
            ],
        },
    )

    (result,) = CheckExecutor(config, duckdb_client=duckdb_client, send_alerts=False).run()

    assert result["VALUE"] == 100
