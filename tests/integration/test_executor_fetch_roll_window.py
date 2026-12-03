# Copyright (c) 2026 koality maintainers
"""Integration test for executor fetch with rolling windows."""

import duckdb

from koality.checks import RelCountChangeCheck, RollingValuesInSetCheck
from koality.executor import CheckExecutor
from koality.models import Config, _CheckBundle, _GlobalDefaults


def test_fetch_data_into_memory_respects_rolling_window() -> None:
    """Ensure fetch_data_into_memory restricts rows to the rolling date window."""
    conn = duckdb.connect(":memory:")

    # Create dummy_table with DATE and shop_id
    conn.execute(
        """
        CREATE TABLE dummy_table (
            DATE DATE,
            shop_id VARCHAR,
            product_number VARCHAR
        )
        """,
    )

    # Insert rows spanning multiple dates and shops
    conn.execute(
        """
        INSERT INTO dummy_table VALUES
        ('2023-01-01', 'SHOP001', 'P1'),
        ('2023-01-02', 'SHOP001', 'P2'),
        ('2023-01-03', 'SHOP001', 'P3'),
        ('2023-01-01', 'SHOP002', 'P4'),
        ('2023-01-04', 'SHOP001', 'P5')
        """,
    )

    # Create a RelCountChangeCheck targeting 2023-01-03 with rolling_days=2
    check = RelCountChangeCheck(
        database_accessor="",
        database_provider=None,
        table="dummy_table",
        check_column="product_number",
        rolling_days=2,
        filters={
            "date": {"column": "DATE", "value": "2023-01-03", "type": "date"},
            "shop_id": {"column": "shop_id", "value": "SHOP001", "type": "identifier"},
        },
    )

    # Minimal Config for executor - database_setup empty and accessor set to empty string
    cfg = Config(
        name="test",
        database_setup="",
        database_accessor="",
        defaults=_GlobalDefaults(),
        check_bundles=[_CheckBundle(name="bundle", checks=[])],
    )

    executor = CheckExecutor(cfg, duckdb_client=conn)
    # Add our check directly
    executor.checks.append(check)

    # Get data requirements and fetch into memory
    data_reqs = executor.get_data_requirements()
    executor.fetch_data_into_memory(data_reqs)

    # Query the staged in-memory table
    # Normalize DATE to ISO string for comparison
    res = [
        (row[0].isoformat(), row[1], row[2])
        for row in conn.execute(
            f'SELECT DATE, shop_id, product_number FROM "{executor.staging_catalog}".main."dummy_table" '  # noqa: S608
            "ORDER BY DATE, product_number",
        ).fetchall()
    ]

    expected = [
        ("2023-01-01", "SHOP001", "P1"),
        ("2023-01-02", "SHOP001", "P2"),
        ("2023-01-03", "SHOP001", "P3"),
    ]

    assert res == expected
    # The source table is left untouched
    assert conn.execute('SELECT COUNT(*) FROM "dummy_table"').fetchall() == [(5,)]


def test_fetch_data_requirements_use_rolling_days_of_rolling_values_in_set_check() -> None:
    """The staged window of a RollingValuesInSetCheck follows its rolling_days."""
    conn = duckdb.connect(":memory:")
    conn.execute("CREATE TABLE dummy_table (DATE DATE, assortment VARCHAR)")
    conn.execute(
        """
        INSERT INTO dummy_table VALUES
        ('2023-01-01', 'toys'), ('2023-01-08', 'toys'), ('2023-01-10', 'shoes')
        """,
    )
    check = RollingValuesInSetCheck(
        database_accessor="",
        database_provider=None,
        table="dummy_table",
        check_column="assortment",
        value_set='("toys")',
        rolling_days=3,
        filters={"date": {"column": "DATE", "value": "2023-01-10", "type": "date"}},
    )
    cfg = Config(
        name="test",
        database_setup="",
        database_accessor="",
        defaults=_GlobalDefaults(),
        check_bundles=[_CheckBundle(name="bundle", checks=[])],
    )
    executor = CheckExecutor(cfg, duckdb_client=conn)
    executor.checks.append(check)
    executor.fetch_data_into_memory(executor.get_data_requirements())

    staged = [
        row[0].isoformat()
        for row in conn.execute(
            f'SELECT DATE FROM "{executor.staging_catalog}".main."dummy_table" ORDER BY DATE',  # noqa: S608
        ).fetchall()
    ]
    # 2023-01-10 minus 3 days is 2023-01-07: the 2023-01-01 row is not staged.
    assert staged == ["2023-01-08", "2023-01-10"]
