# Copyright (c) 2026 koality maintainers
"""Integration tests for RelCountChangeCheck."""

import math

import duckdb
import pytest

from koality.checks import IqrOutlierCheck, RelCountChangeCheck

pytestmark = pytest.mark.integration


@pytest.fixture
def duckdb_client() -> duckdb.DuckDBPyConnection:
    """Create an in-memory DuckDB connection with test data for rel count change checks."""
    conn = duckdb.connect(":memory:")

    # Create dummy_table
    conn.execute("""
        CREATE TABLE dummy_table (
            DATE DATE,
            shop_id VARCHAR,
            product_number VARCHAR
        )
    """)

    # Insert test data:
    # - 2022-12-30: 8 rows for SHOP006 (other shop)
    # - 2022-12-31: 4 rows for SHOP001
    # - 2023-01-01: 4 rows for SHOP001
    # - 2023-01-02: 8 rows for SHOP001
    # - 2023-01-03: 6 rows for SHOP001
    conn.execute("""
        INSERT INTO dummy_table VALUES
        ('2022-12-30', 'SHOP006', 'SHOP006-0001'),
        ('2022-12-30', 'SHOP006', 'SHOP006-0002'),
        ('2022-12-30', 'SHOP006', 'SHOP006-0003'),
        ('2022-12-30', 'SHOP006', 'SHOP006-0004'),
        ('2022-12-30', 'SHOP006', 'SHOP006-0005'),
        ('2022-12-30', 'SHOP006', 'SHOP006-0006'),
        ('2022-12-30', 'SHOP006', 'SHOP006-0007'),
        ('2022-12-30', 'SHOP006', 'SHOP006-0008'),
        ('2022-12-31', 'SHOP001', 'SHOP001-0001'),
        ('2022-12-31', 'SHOP001', 'SHOP001-0002'),
        ('2022-12-31', 'SHOP001', 'SHOP001-0003'),
        ('2022-12-31', 'SHOP001', 'SHOP001-0004'),
        ('2023-01-01', 'SHOP001', 'SHOP001-0001'),
        ('2023-01-01', 'SHOP001', 'SHOP001-0002'),
        ('2023-01-01', 'SHOP001', 'SHOP001-0003'),
        ('2023-01-01', 'SHOP001', 'SHOP001-0004'),
        ('2023-01-02', 'SHOP001', 'SHOP001-0001'),
        ('2023-01-02', 'SHOP001', 'SHOP001-0002'),
        ('2023-01-02', 'SHOP001', 'SHOP001-0003'),
        ('2023-01-02', 'SHOP001', 'SHOP001-0004'),
        ('2023-01-02', 'SHOP001', 'SHOP001-0005'),
        ('2023-01-02', 'SHOP001', 'SHOP001-0006'),
        ('2023-01-02', 'SHOP001', 'SHOP001-0007'),
        ('2023-01-02', 'SHOP001', 'SHOP001-0008'),
        ('2023-01-03', 'SHOP001', 'SHOP001-0001'),
        ('2023-01-03', 'SHOP001', 'SHOP001-0002'),
        ('2023-01-03', 'SHOP001', 'SHOP001-0003'),
        ('2023-01-03', 'SHOP001', 'SHOP001-0004'),
        ('2023-01-03', 'SHOP001', 'SHOP001-0005'),
        ('2023-01-03', 'SHOP001', 'SHOP001-0006')
    """)

    return conn


@pytest.mark.parametrize(
    ("day", "change_rate"),
    [
        ("2023-01-02", 1.0),  # (8 - 4) / 4
        ("2023-01-03", 0.0),  # (6 - 6) / 6
    ],
)
def test_rel_count_change_check_shop_filter(
    duckdb_client: duckdb.DuckDBPyConnection,
    day: str,
    change_rate: float,
) -> None:
    """Test cases with shop restriction and different change rates for different days."""
    check = RelCountChangeCheck(
        database_accessor="",
        database_provider=None,
        table="dummy_table",
        check_column="product_number",
        rolling_days=2,
        filters={
            "date": {"column": "DATE", "value": day, "type": "date"},
            "shop_id": {"column": "shop_id", "value": "SHOP001", "type": "identifier"},
        },
    )
    result = check(duckdb_client)
    assert result["VALUE"] == change_rate


def test_rel_count_change_check_no_history(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Test case with no history data available."""
    check = RelCountChangeCheck(
        database_accessor="",
        database_provider=None,
        table="dummy_table",
        check_column="product_number",
        rolling_days=2,
        filters={
            "date": {"column": "DATE", "value": "2022-12-31", "type": "date"},
            "shop_id": {"column": "shop_id", "value": "SHOP001", "type": "identifier"},
        },
    )
    result = check(duckdb_client)
    # No history data -> data_exists check or None value
    assert result["VALUE"] is None or result["METRIC_NAME"] == "data_exists"


def test_rel_count_change_check_no_current_data(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Test case with no data for check day."""
    check = RelCountChangeCheck(
        database_accessor="",
        database_provider=None,
        table="dummy_table",
        check_column="product_number",
        rolling_days=2,
        filters={
            "date": {"column": "DATE", "value": "2023-01-04", "type": "date"},
            "shop_id": {"column": "shop_id", "value": "SHOP001", "type": "identifier"},
        },
    )
    result = check(duckdb_client)
    assert result["METRIC_NAME"] == "data_exists"
    assert result["DATE"] == "2023-01-04"


def test_rel_count_change_check_no_shop_filter(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Test cases without shop restriction, with history leading to a decreasing row count."""
    check = RelCountChangeCheck(
        database_accessor="",
        database_provider=None,
        table="dummy_table",
        check_column="product_number",
        rolling_days=2,
        filters={
            "date": {"column": "DATE", "value": "2022-12-31", "type": "date"},
        },
    )
    result = check(duckdb_client)
    # (4 - 8) / 8 = -0.5
    assert result["VALUE"] == -0.5


@pytest.fixture
def duckdb_client_with_timestamp() -> duckdb.DuckDBPyConnection:
    """Create an in-memory DuckDB connection with TIMESTAMP column to test type casting."""
    conn = duckdb.connect(":memory:")

    # Create table with TIMESTAMP column instead of DATE
    conn.execute("""
        CREATE TABLE timestamp_table (
            event_timestamp TIMESTAMP,
            shop_id VARCHAR,
            product_number VARCHAR
        )
    """)

    # Insert test data with timestamps:
    # - 2023-01-01: 3 distinct products
    # - 2023-01-02: 3 distinct products
    # - 2023-01-03: 2 distinct products
    # - 2023-01-04: 2 distinct products (for testing)
    conn.execute("""
        INSERT INTO timestamp_table VALUES
        ('2023-01-01 08:00:00', 'SHOP001', 'PROD-001'),
        ('2023-01-01 10:30:00', 'SHOP001', 'PROD-002'),
        ('2023-01-01 14:00:00', 'SHOP001', 'PROD-003'),
        ('2023-01-01 16:45:00', 'SHOP001', 'PROD-003'),
        ('2023-01-02 09:15:00', 'SHOP001', 'PROD-001'),
        ('2023-01-02 11:00:00', 'SHOP001', 'PROD-002'),
        ('2023-01-02 13:30:00', 'SHOP001', 'PROD-003'),
        ('2023-01-02 15:00:00', 'SHOP001', 'PROD-003'),
        ('2023-01-03 10:00:00', 'SHOP001', 'PROD-001'),
        ('2023-01-03 12:00:00', 'SHOP001', 'PROD-002'),
        ('2023-01-03 14:00:00', 'SHOP001', 'PROD-002'),
        ('2023-01-04 10:00:00', 'SHOP001', 'PROD-001'),
        ('2023-01-04 12:00:00', 'SHOP001', 'PROD-002')
    """)

    return conn


def test_rel_count_change_check_with_timestamp_column(
    duckdb_client_with_timestamp: duckdb.DuckDBPyConnection,
) -> None:
    """Test RelCountChangeCheck with TIMESTAMP column to verify DATE casting fix.

    This test ensures that the BETWEEN clause and equality comparisons work correctly
    when the date column is TIMESTAMP type, not DATE. The fix adds DATE casting to
    all date value comparisons to avoid type mismatch errors like:
    'No matching signature for operator BETWEEN: TIMESTAMP, DATETIME, STRING'

    The main objective is to verify the query executes without type errors.
    """
    check = RelCountChangeCheck(
        database_accessor="",
        database_provider=None,
        table="timestamp_table",
        check_column="product_number",
        rolling_days=2,
        filters={
            "date": {"column": "event_timestamp", "value": "2023-01-03", "type": "date"},
            "shop_id": {"column": "shop_id", "value": "SHOP001", "type": "identifier"},
        },
    )
    result = check(duckdb_client_with_timestamp)

    # The main fix is that the query executes without BETWEEN type mismatch errors
    # Before the fix, this would fail with: "No matching signature for operator BETWEEN"
    assert "METRIC_NAME" in result
    assert result["DATE"] == "2023-01-03"
    assert "VALUE" in result

    # Data for SHOP001:
    # - 2023-01-01: 3 distinct products (PROD-001, PROD-002, PROD-003)
    # - 2023-01-02: 3 distinct products (PROD-001, PROD-002, PROD-003)
    # - 2023-01-03: 2 distinct products (PROD-001, PROD-002)
    # Rolling window includes 2023-01-01, 2023-01-02, 2023-01-03
    # Historic avg (2023-01-01 and 2023-01-02): (3 + 3) / 2 = 3.0
    # This results in: (2 - 3) / 3
    assert result["VALUE"] == pytest.approx(-1 / 3)


def test_rel_count_change_check_timestamp_data_exists(
    duckdb_client_with_timestamp: duckdb.DuckDBPyConnection,
) -> None:
    """Test data exists query with TIMESTAMP column to verify DATE casting in equality check."""
    check = RelCountChangeCheck(
        database_accessor="",
        database_provider=None,
        table="timestamp_table",
        check_column="product_number",
        rolling_days=2,
        filters={
            "date": {"column": "event_timestamp", "value": "2023-01-05", "type": "date"},
            "shop_id": {"column": "shop_id", "value": "SHOP001", "type": "identifier"},
        },
    )
    result = check(duckdb_client_with_timestamp)
    # No data for 2023-01-05, should trigger data_exists check
    assert result["METRIC_NAME"] == "data_exists"
    assert result["DATE"] == "2023-01-05"


@pytest.mark.parametrize(
    ("check_column", "distinct", "name", "value"),
    [
        # Rows per day: 4, 4, then 3 → (3 - 4) / 4
        ("*", True, "row_count_change", -0.25),
        ("*", False, "row_count_change", -0.25),
        # Distinct products per day: 3, 3, then 2 → (2 - 3) / 3
        ("product_number", True, "product_number_count_change", -1 / 3),
        # Products (none NULL) per day: 4, 4, then 3
        ("product_number", False, "product_number_value_count_change", -0.25),
    ],
)
def test_rel_count_change_check_counts_rows_for_star(
    duckdb_client_with_timestamp: duckdb.DuckDBPyConnection,
    check_column: str,
    *,
    distinct: bool,
    name: str,
    value: float,
) -> None:
    """With check_column "*", the check compares row counts; with a column, its distinct (or all) values."""
    check = RelCountChangeCheck(
        database_accessor="",
        database_provider=None,
        table="timestamp_table",
        check_column=check_column,
        rolling_days=2,
        distinct=distinct,
        filters={"date": {"column": "event_timestamp", "value": "2023-01-03", "type": "date"}},
    )

    result = check(duckdb_client_with_timestamp)

    assert check.name == name
    assert result["VALUE"] == value


def test_rel_count_change_check_without_distinct_skips_nulls() -> None:
    """Without distinct, the column's non-NULL values are counted, repeated ones included."""
    conn = duckdb.connect()
    conn.execute(
        "CREATE TABLE t AS SELECT * FROM (VALUES (DATE '2023-01-01', 'a'), (DATE '2023-01-01', 'a'),"
        " (DATE '2023-01-02', 'a'), (DATE '2023-01-02', 'a'), (DATE '2023-01-02', 'a'), (DATE '2023-01-02', NULL))"
        " AS t(d, x)",
    )
    check = RelCountChangeCheck(
        "",
        None,
        "t",
        "x",
        1,
        distinct=False,
        filters={"date": {"column": "d", "value": "2023-01-02", "type": "date"}},
    )

    # 3 values against 2 the day before
    assert check(conn)["VALUE"] == 0.5


FILTERS = {
    "d": {"column": "d", "value": "2024-01-10", "type": "date"},
    "shop": {"column": "shop", "value": "S1", "type": "identifier"},
}


@pytest.mark.parametrize(
    "check",
    [
        RelCountChangeCheck("", None, "orders", "shop", 7, filters=FILTERS),
        IqrOutlierCheck("", None, "amount", "orders", 7, "both", 1.5, min_history=1, filters=FILTERS),
    ],
    ids=["RelCountChangeCheck", "IqrOutlierCheck"],
)
def test_the_data_check_query_has_where_on_its_own_line(check: RelCountChangeCheck | IqrOutlierCheck) -> None:
    """Laid out as the other checks' data check queries (https://github.com/ottogroup/koality/issues/197)."""
    where = check.assemble_data_exists_query().split("\nWHERE\n", 1)[1]

    assert where == "    CAST(d AS DATE) = DATE '2024-01-10'\nAND\n    shop = 'S1'"


@pytest.mark.parametrize(("today", "expected"), [(3, math.inf), (0, 0.0)])
def test_from_no_count_before_to_some_isnt_no_change(today: int, expected: float) -> None:
    """An always-NULL column before, values today: infinity, which an upper threshold fails, not 0.0.

    https://github.com/ottogroup/koality/issues/443
    """
    conn = duckdb.connect(":memory:")
    conn.execute(
        "CREATE TABLE t AS SELECT DATE '2024-01-09' AS d, CAST(NULL AS VARCHAR) AS c FROM range(5) "
        "UNION ALL SELECT DATE '2024-01-10', CAST(i AS VARCHAR) FROM range(?) r(i) "
        "UNION ALL SELECT DATE '2024-01-10', NULL",
        [today],
    )
    check = RelCountChangeCheck(
        database_accessor="",
        database_provider=None,
        table="t",
        check_column="c",
        rolling_days=1,
        lower_threshold=-0.2,
        upper_threshold=0.2,
        filters={"date": {"column": "d", "value": "2024-01-10", "type": "date"}},
    )
    result = check(conn)
    assert result["VALUE"] == expected
    assert result["RESULT"] == ("FAIL" if expected == math.inf else "SUCCESS")


def test_a_small_change_is_not_rounded_away() -> None:
    """10,004 rows against 10,000 cross an upper_threshold of 0 (https://github.com/ottogroup/koality/issues/584)."""
    conn = duckdb.connect()
    conn.execute(
        "CREATE TABLE t AS SELECT DATE '2024-01-09' AS d FROM range(10000) "
        "UNION ALL SELECT DATE '2024-01-10' FROM range(10004)",
    )
    check = RelCountChangeCheck(
        database_accessor="",
        database_provider=None,
        table="t",
        check_column="*",
        rolling_days=1,
        filters={"date": {"column": "d", "value": "2024-01-10", "type": "date"}},
        lower_threshold=-1,
        upper_threshold=0,
    )

    result = check(conn)

    assert (result["VALUE"], result["RESULT"]) == (pytest.approx(0.0004), "FAIL")


@pytest.mark.parametrize(
    ("counts", "value"),
    [([3, 3, 4, 3], -0.1), ([3, 4, 4, 11], 2.0), ([6, 7, 7, 10], 0.5)],
    ids=["-0.1", "2", "0.5"],
)
def test_a_change_on_a_threshold_has_no_floating_point_error(counts: list[int], value: float) -> None:
    """The change of whole counts is exact up to its one rounding (https://github.com/ottogroup/koality/issues/584)."""
    conn = duckdb.connect()
    rows = [f"(DATE '2024-01-{7 + day:02d}')" for day, count in enumerate(counts) for _ in range(count)]
    conn.execute(f"CREATE TABLE t AS SELECT * FROM (VALUES {', '.join(rows)}) v(d)")  # noqa: S608
    check = RelCountChangeCheck(
        database_accessor="",
        database_provider=None,
        table="t",
        check_column="*",
        rolling_days=3,
        filters={"date": {"column": "d", "value": "2024-01-10", "type": "date"}},
        lower_threshold=value,
        upper_threshold=value,
    )

    result = check(conn)

    assert (result["VALUE"], result["RESULT"]) == (value, "SUCCESS")


def test_the_change_is_not_an_integer_division() -> None:
    """Also where database_setup sets integer_division, the change of whole counts is a fraction."""
    conn = duckdb.connect()
    conn.execute("SET integer_division = true")
    conn.execute(
        "CREATE TABLE t AS SELECT DATE '2024-01-09' AS d FROM range(4) "
        "UNION ALL SELECT DATE '2024-01-10' FROM range(3)",
    )
    check = RelCountChangeCheck(
        database_accessor="",
        database_provider=None,
        table="t",
        check_column="*",
        rolling_days=1,
        filters={"date": {"column": "d", "value": "2024-01-10", "type": "date"}},
    )

    assert check(conn)["VALUE"] == -0.25
