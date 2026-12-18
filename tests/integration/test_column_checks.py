# Copyright (c) 2026 koality maintainers
"""Integration tests for column transformation checks."""

import math
from decimal import Decimal

import duckdb
import pytest

from koality.checks import (
    AverageCheck,
    CountCheck,
    DuplicateCheck,
    IqrOutlierCheck,
    MaxCheck,
    MinCheck,
    NullRatioCheck,
    OccurrenceCheck,
    RegexMatchCheck,
    RollingValuesInSetCheck,
    ValueSetCheck,
)
from koality.exceptions import KoalityError
from koality.executor import CheckExecutor
from koality.models import Config

pytestmark = pytest.mark.integration


@pytest.fixture
def duckdb_client() -> duckdb.DuckDBPyConnection:
    """Create an in-memory DuckDB connection with test data."""
    conn = duckdb.connect(":memory:")

    # Create dummy_table with test data
    conn.execute("""
        CREATE TABLE dummy_table (
            DATE DATE,
            shop_name VARCHAR,
            shop_code VARCHAR,
            product_number VARCHAR,
            num_orders FLOAT,
            assortment VARCHAR
        )
    """)

    # Insert test data - matching the original pandas DataFrame
    # 7 rows for 2023-01-01, 4 rows for 2023-01-15
    conn.execute("""
        INSERT INTO dummy_table VALUES
        ('2023-01-01', 'shop-a.example', 'SHOP001', 'SHOP001-0001', 5, 'toys'),
        ('2023-01-01', 'shop-a.example', 'SHOP001', 'SHOP001-0002', 3, 'toys'),
        ('2023-01-01', 'shop-a.example', 'SHOP001', 'SHOP001-0003', NULL, 'furniture'),
        ('2023-01-01', 'shop-a.example', 'SHOP001', 'SHOP001-0040', 0, 'clothing'),
        ('2023-01-01', 'shop-b.example', 'SHOP023', 'SHOP023-0001', 5, 'clothing'),
        ('2023-01-01', 'shop-c.example', 'SHOP002', 'SHOP002-0001', 1200, 'clothing'),
        ('2023-01-01', 'shop-d.example', 'SHOP006', 'SHOP006-0001', NULL, 'appliances'),
        ('2023-01-15', 'shop-a.example', 'SHOP001', 'SHOP001-0001', 11, 'toys'),
        ('2023-01-15', 'shop-a.example', 'SHOP001', 'SHOP001-0002', 12, 'toys'),
        ('2023-01-15', 'shop-a.example', 'SHOP001', 'SHOP001-0003', 13, 'toys'),
        ('2023-01-15', 'shop-a.example', 'SHOP001', 'SHOP001-0040', 14, 'toys')
    """)

    return conn


@pytest.fixture
def duckdb_client_iqr() -> duckdb.DuckDBPyConnection:
    """Create an in-memory DuckDB connection with IQR test data."""
    conn = duckdb.connect(":memory:")

    # Create dummy_table_iqr
    conn.execute("""
        CREATE TABLE dummy_table_iqr (
            BQ_PARTITIONTIME DATE,
            VALUE FLOAT
        )
    """)

    # Insert 15 days of data: days 1-10 have values 1,2,1,2..., days 11-15 have 101,102,101,102,101
    conn.execute("""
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

    return conn


@pytest.fixture
def duckdb_client_iqr_two_shops() -> duckdb.DuckDBPyConnection:
    """Create an in-memory DuckDB connection with IQR test data for two shops."""
    conn = duckdb.connect(":memory:")

    conn.execute("""
        CREATE TABLE dummy_table_iqr_two_shops (
            BQ_PARTITIONTIME DATE,
            VALUE FLOAT,
            SHOP_ID VARCHAR
        )
    """)

    # Shop 'abcd' - same as dummy_table_iqr
    conn.execute("""
        INSERT INTO dummy_table_iqr_two_shops VALUES
        ('2023-01-01', 1, 'abcd'),
        ('2023-01-02', 2, 'abcd'),
        ('2023-01-03', 1, 'abcd'),
        ('2023-01-04', 2, 'abcd'),
        ('2023-01-05', 1, 'abcd'),
        ('2023-01-06', 2, 'abcd'),
        ('2023-01-07', 1, 'abcd'),
        ('2023-01-08', 2, 'abcd'),
        ('2023-01-09', 1, 'abcd'),
        ('2023-01-10', 2, 'abcd'),
        ('2023-01-11', 101, 'abcd'),
        ('2023-01-12', 102, 'abcd'),
        ('2023-01-13', 101, 'abcd'),
        ('2023-01-14', 102, 'abcd'),
        ('2023-01-15', 101, 'abcd'),
        ('2023-01-01', 1, 'efgh'),
        ('2023-01-02', 2, 'efgh'),
        ('2023-01-03', 3, 'efgh'),
        ('2023-01-04', 4, 'efgh'),
        ('2023-01-05', 5, 'efgh'),
        ('2023-01-06', 6, 'efgh'),
        ('2023-01-07', 7, 'efgh'),
        ('2023-01-08', 8, 'efgh'),
        ('2023-01-09', 9, 'efgh'),
        ('2023-01-10', 10, 'efgh'),
        ('2023-01-11', 101, 'efgh'),
        ('2023-01-12', 102, 'efgh'),
        ('2023-01-13', 101, 'efgh'),
        ('2023-01-14', 102, 'efgh'),
        ('2023-01-15', 101, 'efgh')
    """)

    return conn


@pytest.fixture
def duckdb_client_iqr_oven() -> duckdb.DuckDBPyConnection:
    """Create an in-memory DuckDB connection with oven gate IQR test data."""
    conn = duckdb.connect(":memory:")

    conn.execute("""
        CREATE TABLE dummy_table_iqr_oven (
            BQ_PARTITIONTIME DATE,
            VALUE FLOAT
        )
    """)

    conn.execute("""
        INSERT INTO dummy_table_iqr_oven VALUES
        ('2024-02-01', 53),
        ('2024-02-02', 41),
        ('2024-02-04', 71),
        ('2024-02-05', 57),
        ('2024-02-06', 24),
        ('2024-02-07', 46),
        ('2024-02-08', 38),
        ('2024-02-09', 35),
        ('2024-02-11', 33),
        ('2024-02-12', 554),
        ('2024-02-13', 583),
        ('2024-02-14', 47),
        ('2024-02-15', 32)
    """)

    return conn


@pytest.fixture
def duckdb_client_iqr_latest_value_missing() -> duckdb.DuckDBPyConnection:
    """Create an in-memory DuckDB connection with IQR test data where latest value is NULL."""
    conn = duckdb.connect(":memory:")

    conn.execute("""
        CREATE TABLE dummy_table_iqr_latest_value_missing (
            BQ_PARTITIONTIME DATE,
            VALUE FLOAT
        )
    """)

    conn.execute("""
        INSERT INTO dummy_table_iqr_latest_value_missing VALUES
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
        ('2023-01-15', NULL)
    """)

    return conn


def test_null_ratio_check(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Test NullRatioCheck returns correct ratio of NULL values."""
    check = NullRatioCheck(
        database_accessor="",
        database_provider=None,
        table="dummy_table",
        check_column="num_orders",
        filters={
            "shop_id": {"column": "shop_code", "value": "SHOP001", "type": "identifier"},
            "date": {"column": "DATE", "value": "2023-01-01", "type": "date"},
        },
    )
    result = check(duckdb_client)
    # 1 out of 4 values is NULL for SHOP001 on 2023-01-01
    assert result["VALUE"] == 0.25


@pytest.mark.parametrize(
    ("accessor", "at_source"),
    [("", False), ("src", False), ("src", True)],
    ids=["direct", "fetched", "at the source"],
)
def test_a_null_ratio_isn_t_rounded(accessor: str, at_source: bool) -> None:  # noqa: FBT001
    """4 NULLs of 10,000 rows cross an upper_threshold of 0 (https://github.com/ottogroup/koality/issues/544)."""
    conn = duckdb.connect()
    if accessor:
        conn.execute(f"ATTACH ':memory:' AS {accessor}")
    p = f"{accessor}." if accessor else ""
    conn.execute(f"CREATE TABLE {p}orders AS SELECT IF(i < 4, NULL, i) AS customer_id FROM range(10000) r(i)")  # noqa: S608
    config = Config.model_validate(
        {
            "name": "unrounded",
            "database_setup": "",
            "database_accessor": accessor,
            "defaults": {"aggregate_at_source": at_source},
            "check_bundles": [
                {
                    "name": "b",
                    "checks": [
                        {
                            "check_type": "NullRatioCheck",
                            "table": "orders",
                            "check_column": "customer_id",
                            "upper_threshold": 0,
                        },
                    ],
                },
            ],
        },
    )
    executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)

    (result,) = executor.run()

    assert (result["VALUE"], result["RESULT"]) == (0.0004, "FAIL")
    assert (executor.checks[0].aggregate_table is not None) == at_source
    # Not 0.0000, which would read as between the thresholds
    assert "Value 0.0004 is not between -inf and 0" in executor.checks[0].message


@pytest.mark.parametrize(
    ("value", "lower", "upper", "text"),
    [
        (0.00001, -math.inf, 0, "0.00001"),
        (0.99999, 1, math.inf, "0.99999"),
        (0.25, 0.5, 1, "0.2500"),
        (0.25, 0, 1, "0.2500"),
        (math.nan, 0, 1, "nan"),
        (0.1 + 0.2, 0, 0.3, "0.30000000000000004"),
        (1e-20, -math.inf, 0, "1e-20"),
        (0.49998, 0.49999, 0.499995, "0.49998"),
    ],
)
def test_a_crossing_value_is_shown_with_the_decimals_that_cross(
    value: float,
    lower: float,
    upper: float,
    text: str,
) -> None:
    """Four decimals, more where those would put it between the thresholds."""
    from koality.checks import _value_text  # noqa: PLC0415

    assert _value_text(value, lower, upper) == text


def test_null_ratio_check_empty_table(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Test NullRatioCheck returns data_exists failure when no data found."""
    check = NullRatioCheck(
        database_accessor="",
        database_provider=None,
        table="dummy_table",
        check_column="num_orders",
        filters={
            "shop_id": {"column": "shop_code", "value": "SHOP001", "type": "identifier"},
            "date": {"column": "DATE", "value": "2023-01-02", "type": "date"},
        },  # not in dummy_table
    )
    result = check(duckdb_client)
    # No data for this date, should return data_exists = False
    assert result["METRIC_NAME"] == "data_exists"
    assert result["DATE"] == "2023-01-02"
    assert result["TABLE"] == "dummy_table"
    assert result["IDENTIFIER"] == "shop_code=SHOP001"


def test_regex_match_check_all_matched(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Test RegexMatchCheck returns 1.0 when all values match the pattern."""
    check = RegexMatchCheck(
        database_accessor="",
        database_provider=None,
        table="dummy_table",
        check_column="product_number",
        filters={
            "shop_id": {"column": "shop_code", "value": "SHOP001", "type": "identifier"},
            "date": {"column": "DATE", "value": "2023-01-01", "type": "date"},
        },
        regex_to_match=r"SHOP001-\d\d\d\d",  # DuckDB uses single escape
    )
    result = check(duckdb_client)
    # All 4 product numbers match for SHOP001
    assert result["VALUE"] == 1.0


def test_regex_match_check_with_unmatched(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Test RegexMatchCheck returns correct ratio with partial matches."""
    check = RegexMatchCheck(
        database_accessor="",
        database_provider=None,
        table="dummy_table",
        check_column="product_number",
        filters={
            "shop_id": {"column": "shop_code", "value": "SHOP001", "type": "identifier"},
            "date": {"column": "DATE", "value": "2023-01-01", "type": "date"},
        },
        regex_to_match=r"SHOP001-000\d",  # Matches 0001, 0002, 0003 but not 0040
    )
    result = check(duckdb_client)
    # 3 out of 4 match
    assert result["VALUE"] == 0.75


def test_values_in_set_check_value_given(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Simple test case with 3/4 entries where values in value set are given."""
    check = ValueSetCheck(
        database_accessor="",
        database_provider=None,
        table="dummy_table",
        check_column="assortment",
        filters={
            "shop_id": {"column": "shop_code", "value": "SHOP001", "type": "identifier"},
            "date": {"column": "DATE", "value": "2023-01-01", "type": "date"},
        },
        value_set='("toys", "furniture")',
        direction="values_in_set",
    )
    result = check(duckdb_client)
    # toys, toys, furniture, clothing -> 3/4 match
    assert result["VALUE"] == 0.75


def test_values_in_set_check_value_not_given(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Test case with data for shop/day combination, but no occurrences of values in value set."""
    check = ValueSetCheck(
        database_accessor="",
        database_provider=None,
        table="dummy_table",
        check_column="assortment",
        filters={
            "shop_id": {"column": "shop_code", "value": "SHOP001", "type": "identifier"},
            "date": {"column": "DATE", "value": "2023-01-01", "type": "date"},
        },
        value_set='("weird non-existing value", "another weird value")',
        direction="values_in_set",
    )
    result = check(duckdb_client)
    # No matching values -> 0.0
    assert result["VALUE"] == 0.0


@pytest.mark.parametrize(
    ("day", "shop"),
    [
        ("2023-01-01", "SHOP999"),
        ("2022-12-31", "SHOP001"),
        ("2023-01-02", "SHOP001"),
        ("2023-01-02", "SHOP999"),
    ],
)
def test_values_in_set_check_no_data(duckdb_client: duckdb.DuckDBPyConnection, day: str, shop: str) -> None:
    """Test check if there is no data for the shop / day combination."""
    check = ValueSetCheck(
        database_accessor="",
        database_provider=None,
        table="dummy_table",
        check_column="assortment",
        filters={
            "shop_id": {"column": "shop_code", "value": shop, "type": "identifier"},
            "date": {"column": "DATE", "value": day, "type": "date"},
        },
        value_set='("toys", "furniture")',
        direction="values_in_set",
    )
    result = check(duckdb_client)
    # No data for this shop/day -> data_exists = False
    assert result["METRIC_NAME"] == "data_exists"
    assert result["DATE"] == day
    assert result["IDENTIFIER"] == f"shop_code={shop}"


def test_values_in_set_check_value_single_value(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Simple test case with single value in set."""
    check = ValueSetCheck(
        database_accessor="",
        database_provider=None,
        table="dummy_table",
        check_column="assortment",
        filters={
            "shop_id": {"column": "shop_code", "value": "SHOP001", "type": "identifier"},
            "date": {"column": "DATE", "value": "2023-01-01", "type": "date"},
        },
        value_set='"toys"',
        direction="values_in_set",
    )
    result = check(duckdb_client)
    # toys, toys, furniture, clothing -> 2/4 match
    assert result["VALUE"] == 0.5


def test_rolling_values_in_set_check_value_given_single_day(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Test case with 1 day data with 2/4 entries where values in value set are given."""
    check = RollingValuesInSetCheck(
        database_accessor="",
        database_provider=None,
        table="dummy_table",
        check_column="assortment",
        filters={
            "date": {"column": "DATE", "value": "2023-01-14", "type": "date"},
            "shop_id": {"column": "shop_code", "value": "SHOP001", "type": "identifier"},
        },
        value_set='("toys")',
    )
    result = check(duckdb_client)
    # Only 2023-01-01 data is within range, 2/4 toys
    assert result["VALUE"] == 0.5


def test_rolling_values_in_set_check_value_given_2_days(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Test case with 2 days data with 6/8 entries where values in value set are given."""
    check = RollingValuesInSetCheck(
        database_accessor="",
        database_provider=None,
        table="dummy_table",
        check_column="assortment",
        filters={
            "date": {"column": "DATE", "value": "2023-01-15", "type": "date"},
            "shop_id": {"column": "shop_code", "value": "SHOP001", "type": "identifier"},
        },
        value_set='("toys")',
    )
    result = check(duckdb_client)
    # 2023-01-01: 2/4 toys, 2023-01-15: 4/4 toys -> 6/8 total
    assert result["VALUE"] == 0.75


@pytest.mark.parametrize(("rolling_days", "value"), [(14, 0.75), (13, 1.0)])
def test_rolling_values_in_set_check_rolling_days(
    duckdb_client: duckdb.DuckDBPyConnection,
    rolling_days: int,
    value: float,
) -> None:
    """The window is the checked day and the rolling_days before it: 13 days before 2023-01-15 leave 2023-01-01 out."""
    check = RollingValuesInSetCheck(
        database_accessor="",
        database_provider=None,
        table="dummy_table",
        check_column="assortment",
        filters={
            "date": {"column": "DATE", "value": "2023-01-15", "type": "date"},
            "shop_id": {"column": "shop_code", "value": "SHOP001", "type": "identifier"},
        },
        value_set='("toys")',
        rolling_days=rolling_days,
    )

    assert check(duckdb_client)["VALUE"] == value


def test_duplicate_check_duplicates(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Test duplicate check finds 1 duplicate in assortment column with 3 distinct values."""
    check = DuplicateCheck(
        database_accessor="",
        database_provider=None,
        table="dummy_table",
        check_column="assortment",
        filters={
            "shop_id": {"column": "shop_code", "value": "SHOP001", "type": "identifier"},
            "date": {"column": "DATE", "value": "2023-01-01", "type": "date"},
        },
    )
    result = check(duckdb_client)
    # 4 total - 3 distinct = 1 duplicate
    assert result["VALUE"] == 1


def test_duplicate_check_no_duplicates(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Simple duplicate check using assortment column for SHOP023 where no duplicates occur."""
    check = DuplicateCheck(
        database_accessor="",
        database_provider=None,
        table="dummy_table",
        check_column="assortment",
        filters={
            "shop_id": {"column": "shop_code", "value": "SHOP023", "type": "identifier"},
            "date": {"column": "DATE", "value": "2023-01-01", "type": "date"},
        },
    )
    result = check(duckdb_client)
    # Only 1 row for SHOP023, no duplicates
    assert result["VALUE"] == 0


def test_duplicate_check_no_data(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Simple duplicate check using assortment column for a non-existing shop_id (SHOP999)."""
    check = DuplicateCheck(
        database_accessor="",
        database_provider=None,
        table="dummy_table",
        check_column="assortment",
        filters={
            "shop_id": {"column": "shop_code", "value": "SHOP999", "type": "identifier"},
            "date": {"column": "DATE", "value": "2023-01-01", "type": "date"},
        },
    )
    result = check(duckdb_client)
    assert result["METRIC_NAME"] == "data_exists"
    assert result["DATE"] == "2023-01-01"


def test_count_check_regular(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Test simple case of counting all rows."""
    check = CountCheck(
        database_accessor="",
        database_provider=None,
        table="dummy_table",
        check_column="*",
        filters={
            "shop_id": {"column": "shop_code", "value": "SHOP001", "type": "identifier"},
            "date": {"column": "DATE", "value": "2023-01-01", "type": "date"},
        },
    )
    result = check(duckdb_client)
    # 4 rows for SHOP001 on 2023-01-01
    assert result["VALUE"] == 4


def test_count_check_distinct_column(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Test simple case of counting all distinct values of a column."""
    check = CountCheck(
        database_accessor="",
        database_provider=None,
        table="dummy_table",
        check_column="assortment",
        distinct=True,
        filters={
            "shop_id": {"column": "shop_code", "value": "SHOP001", "type": "identifier"},
            "date": {"column": "DATE", "value": "2023-01-01", "type": "date"},
        },
    )
    result = check(duckdb_client)
    # 3 distinct assortment values: toys, furniture, clothing
    assert result["VALUE"] == 3


@pytest.mark.parametrize(
    ("day", "shop"),
    [
        ("2023-01-01", "SHOP999"),
        ("2022-12-31", "SHOP001"),
        ("2023-01-02", "SHOP001"),
        ("2023-01-02", "SHOP999"),
    ],
)
def test_count_check_regular_no_data(duckdb_client: duckdb.DuckDBPyConnection, day: str, shop: str) -> None:
    """Test check if there is no data for the shop / day combination."""
    check = CountCheck(
        database_accessor="",
        database_provider=None,
        table="dummy_table",
        check_column="*",
        filters={
            "shop_id": {"column": "shop_code", "value": shop, "type": "identifier"},
            "date": {"column": "DATE", "value": day, "type": "date"},
        },
    )
    result = check(duckdb_client)
    assert result["METRIC_NAME"] == "data_exists"
    assert result["DATE"] == day
    assert result["IDENTIFIER"] == f"shop_code={shop}"


def test_average_check(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Test AverageCheck computes correct mean of column values."""
    check = AverageCheck(
        database_accessor="",
        database_provider=None,
        table="dummy_table",
        check_column="num_orders",
        filters={
            "shop_id": {"column": "shop_code", "value": "SHOP001", "type": "identifier"},
            "date": {"column": "DATE", "value": "2023-01-01", "type": "date"},
        },
    )
    result = check(duckdb_client)
    assert pytest.approx(result["VALUE"], 1e-6) == (5 + 3 + 0) / 3


def test_max_check(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Test MaxCheck returns the maximum value in the column."""
    check = MaxCheck(
        database_accessor="",
        database_provider=None,
        table="dummy_table",
        check_column="num_orders",
        filters={
            "shop_id": {"column": "shop_code", "value": "SHOP001", "type": "identifier"},
            "date": {"column": "DATE", "value": "2023-01-01", "type": "date"},
        },
    )
    result = check(duckdb_client)
    assert result["VALUE"] == 5


def test_min_check(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Test MinCheck returns the minimum value in the column."""
    check = MinCheck(
        database_accessor="",
        database_provider=None,
        table="dummy_table",
        check_column="num_orders",
        filters={
            "shop_id": {"column": "shop_code", "value": "SHOP001", "type": "identifier"},
            "date": {"column": "DATE", "value": "2023-01-01", "type": "date"},
        },
    )
    result = check(duckdb_client)
    assert result["VALUE"] == 0


@pytest.mark.parametrize(
    ("max_or_min", "lower_threshold", "upper_threshold", "expected_value"),
    [
        ("min", 0, 2, 1),  # min occurrence is 1 (several products appear once)
        ("max", 0, 1, 2),  # max occurrence is 2 (SHOP001-0001 appears twice)
    ],
)
def test_occurrence_check(
    duckdb_client: duckdb.DuckDBPyConnection,
    max_or_min: str,
    lower_threshold: int,
    upper_threshold: int,
    expected_value: int,
) -> None:
    """Test whether any item occurs more / less often than specified."""
    check = OccurrenceCheck(
        database_accessor="",
        database_provider=None,
        max_or_min=max_or_min,
        table="dummy_table",
        check_column="product_number",
        lower_threshold=lower_threshold,
        upper_threshold=upper_threshold,
    )
    result = check(duckdb_client)
    assert result["VALUE"] == expected_value
    assert result["LOWER_THRESHOLD"] == lower_threshold
    assert result["UPPER_THRESHOLD"] == upper_threshold


def test_occurrence_check_named_like_a_keyword(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Its query orders by the metric, which a metric_name such as `order` must not break."""
    check = OccurrenceCheck(
        database_accessor="",
        database_provider=None,
        max_or_min="max",
        table="dummy_table",
        check_column="product_number",
        metric_name="order",
    )

    assert check(duckdb_client)["RESULT"] == "SUCCESS"


def test_occurrence_check_faulty_mode() -> None:
    """Test faulty mode for occurrence check."""
    with pytest.raises(KoalityError, match="supported modes 'min' or 'max'"):
        OccurrenceCheck(
            database_accessor="",
            database_provider=None,
            max_or_min="foo",
            table="dummy_table",
            check_column="product_number",
        )


def test_iqr_outlier_check_success(duckdb_client_iqr: duckdb.DuckDBPyConnection) -> None:
    """Test IqrOutlierCheck passes when value is within IQR bounds."""
    check = IqrOutlierCheck(
        database_accessor="",
        database_provider=None,
        check_column="VALUE",
        table="dummy_table_iqr",
        interval_days=14,
        how="both",
        iqr_factor=1.5,
        min_history=1,
        filters={
            "date": {"column": "BQ_PARTITIONTIME", "value": "2023-01-15", "type": "date"},
        },
    )
    result = check(duckdb_client_iqr)
    assert result["VALUE"] == 101.0
    assert result["RESULT"] == "SUCCESS"
    assert result["LOWER_THRESHOLD"] == -111.875
    assert result["UPPER_THRESHOLD"] == 189.125


def test_iqr_outlier_check_two_shops_success(duckdb_client_iqr_two_shops: duckdb.DuckDBPyConnection) -> None:
    """Test IqrOutlierCheck works correctly with shop filtering for multiple shops."""
    # Test shop 'abcd'
    check = IqrOutlierCheck(
        database_accessor="",
        database_provider=None,
        check_column="VALUE",
        table="dummy_table_iqr_two_shops",
        interval_days=14,
        how="both",
        iqr_factor=1.5,
        min_history=1,
        filters={
            "date": {"column": "BQ_PARTITIONTIME", "value": "2023-01-15", "type": "date"},
            "shop_id": {"column": "SHOP_ID", "value": "abcd", "type": "identifier"},
        },
    )
    result = check(duckdb_client_iqr_two_shops)
    assert result["METRIC_NAME"] == "VALUE_outlier_iqr_both_1_5"
    assert result["VALUE"] == 101.0
    assert result["RESULT"] == "SUCCESS"
    assert result["IDENTIFIER"] == "SHOP_ID=abcd"

    # Test shop 'efgh'
    check2 = IqrOutlierCheck(
        database_accessor="",
        database_provider=None,
        check_column="VALUE",
        table="dummy_table_iqr_two_shops",
        interval_days=14,
        how="both",
        iqr_factor=1.5,
        min_history=1,
        filters={
            "date": {"column": "BQ_PARTITIONTIME", "value": "2023-01-15", "type": "date"},
            "shop_id": {"column": "SHOP_ID", "value": "efgh", "type": "identifier"},
        },
    )
    result2 = check2(duckdb_client_iqr_two_shops)
    assert result2["VALUE"] == 101.0
    assert result2["RESULT"] == "SUCCESS"
    assert result2["IDENTIFIER"] == "SHOP_ID=efgh"


def test_iqr_outlier_check_failure(duckdb_client_iqr: duckdb.DuckDBPyConnection) -> None:
    """Test IqrOutlierCheck fails when value is outside IQR bounds."""
    check = IqrOutlierCheck(
        database_accessor="",
        database_provider=None,
        check_column="VALUE",
        table="dummy_table_iqr",
        interval_days=14,
        how="both",
        iqr_factor=1.5,
        min_history=1,
        filters={
            "date": {"column": "BQ_PARTITIONTIME", "value": "2023-01-11", "type": "date"},
        },
    )

    result = check(duckdb_client_iqr)
    assert result["VALUE"] == 101.0
    assert result["RESULT"] == "FAIL"


def test_iqr_outlier_check_success_because_only_lower(duckdb_client_iqr: duckdb.DuckDBPyConnection) -> None:
    """Test IqrOutlierCheck passes with how='lower' when value exceeds upper bound."""
    check = IqrOutlierCheck(
        database_accessor="",
        database_provider=None,
        check_column="VALUE",
        table="dummy_table_iqr",
        filters={
            "date": {"column": "BQ_PARTITIONTIME", "value": "2023-01-11", "type": "date"},
        },
        interval_days=14,
        how="lower",
        iqr_factor=1.5,
        min_history=1,
    )
    result = check(duckdb_client_iqr)
    assert result["VALUE"] == 101.0
    assert result["RESULT"] == "SUCCESS"
    assert result["UPPER_THRESHOLD"] == math.inf


@pytest.mark.parametrize(
    ("option", "match"),
    [
        ({"interval_days": 0}, "interval_days must be a whole number of at least 1"),
        ({"how": "foo"}, "how must be one of"),
        ({"iqr_factor": 1.4, "min_history": 1}, "iqr_factor must be a number from 1.5 to 3.0"),
        ({"iqr_factor": "1.5", "min_history": 1}, "iqr_factor must be a number from 1.5 to 3.0"),
        ({"iqr_factor": True, "min_history": 1}, "iqr_factor must be a number from 1.5 to 3.0"),
        ({"iqr_factor": math.nan, "min_history": 1}, "iqr_factor must be a number from 1.5 to 3.0"),
        ({"iqr_factor": math.inf, "min_history": 1}, "iqr_factor must be a number from 1.5 to 3.0"),
        ({"iqr_factor": Decimal("sNaN"), "min_history": 1}, "iqr_factor must be a number from 1.5 to 3.0"),
        ({"iqr_factor": 10**400, "min_history": 1}, "iqr_factor must be a number from 1.5 to 3.0"),
        # Beyond Tukey's far-out factor (https://github.com/ottogroup/koality/issues/444)
        ({"iqr_factor": 3.5, "min_history": 1}, "iqr_factor must be a number from 1.5 to 3.0"),
        ({"min_history": 0}, "min_history must be a whole number of at least 1"),
        ({"min_history": True}, "min_history must be a whole number of at least 1"),
    ],
)
def test_iqr_outlier_check_value_error(option: dict[str, object], match: str) -> None:
    """Test IqrOutlierCheck raises KoalityError for invalid configuration options."""
    kwargs = {
        "database_accessor": "",
        "database_provider": None,
        "check_column": "VALUE",
        "table": "dummy_table_iqr",
        "filters": {
            "date": {"column": "BQ_PARTITIONTIME", "value": "2023-01-11", "type": "date"},
        },
        "interval_days": 14,
        "how": "lower",
        "iqr_factor": 1.5,
        "min_history": 1,
    } | option
    with pytest.raises(KoalityError, match=match):
        IqrOutlierCheck(**kwargs)


@pytest.mark.parametrize("missing_data", ["fail", "pass"])
def test_iqr_outlier_check_a_day_of_only_nulls_fails(
    duckdb_client_iqr_latest_value_missing: duckdb.DuckDBPyConnection,
    missing_data: str,
) -> None:
    """A day whose rows are all NULL has rows: its value is NULL, not missing data that may pass.

    https://github.com/ottogroup/koality/issues/886.
    """
    check = IqrOutlierCheck(
        database_accessor="",
        database_provider=None,
        check_column="VALUE",
        table="dummy_table_iqr_latest_value_missing",
        filters={
            "date": {"column": "BQ_PARTITIONTIME", "value": "2023-01-15", "type": "date"},
        },
        interval_days=14,
        how="upper",
        iqr_factor=1.5,
        min_history=1,
        missing_data=missing_data,
    )
    result = check(duckdb_client_iqr_latest_value_missing)
    assert (result["METRIC_NAME"], result["VALUE"], result["RESULT"]) == ("VALUE_outlier_iqr_upper_1_5", None, "FAIL")


@pytest.mark.parametrize("how", ["both", "upper", "lower"])
@pytest.mark.parametrize(
    "history",
    [
        pytest.param("SELECT DATE '2024-01-10' AS d, 1.0 AS v", id="no days before"),
        # q25 = q75 = inf, so q75 - q25 is NaN
        pytest.param(
            "SELECT DATE '2024-01-10' - (i % 5)::INT AS d, IF(i % 5 = 0, 1.0, 'inf'::DOUBLE) AS v FROM range(50) r(i)",
            id="infinite values before",
        ),
        # q75 = inf, so the bounds are -inf and inf: every value would pass
        pytest.param(
            "SELECT DATE '2024-01-10' - i::INT AS d, [1.0, 1.0, 2.0, 3.0, 'inf'::DOUBLE][i + 1] AS v "
            "FROM range(5) r(i)",
            id="an infinite quartile before",
        ),
        pytest.param(
            "SELECT DATE '2024-01-10' - i::INT AS d, [1.0, 1.0, 2.0, 'nan'::DOUBLE, 'nan'::DOUBLE][i + 1] AS v "
            "FROM range(5) r(i)",
            id="NaN values before",
        ),
        # finite values, but q75 - q25 overflows DOUBLE, so the bounds are -inf and inf
        pytest.param(
            "SELECT DATE '2024-01-10' - i::INT AS d, IF(i % 2 = 0, 1e308, -1e308)::DOUBLE AS v FROM range(5) r(i)",
            id="values too far apart before",
        ),
    ],
)
def test_iqr_outlier_check_without_an_interquartile_range(history: str, how: str) -> None:
    """Without values in the days before, or with NaN or infinite ones, the check is an ERROR, not non-finite bounds."""
    client = duckdb.connect()
    client.execute(f"CREATE TABLE t AS {history}")
    [(before,)] = client.execute("SELECT COUNT(v) FROM t WHERE d < DATE '2024-01-10'").fetchall()
    check = IqrOutlierCheck(
        "",
        None,
        "v",
        "t",
        7,
        how,  # ty: ignore[invalid-argument-type]
        1.5,
        min_history=1,
        filters={"d": {"column": "d", "value": "2024-01-10", "type": "date"}},
    )

    result = check(client)

    assert (result["RESULT"], result["VALUE"]) == ("ERROR", None)
    assert (result["LOWER_THRESHOLD"], result["UPPER_THRESHOLD"]) == (-math.inf, math.inf)
    reason = "have 0 values, fewer than min_history (1)" if before == 0 else "have NaN or infinite values"
    assert f"errored: the 7 days before 2024-01-10 {reason}" in check.message
    # The check's own error: its query ran
    assert "query" not in check.message
    assert result["DIAGNOSTICS"]["description"] == "The check errored"


@pytest.mark.parametrize(
    ("how", "day", "value", "result"),
    [
        # 100, 101 and 102 before: bounds 97.375 and 104.375
        pytest.param("both", "999, NULL, 100, -500", 999, "FAIL", id="both: the farthest from the quartiles' middle"),
        pytest.param("both", "100, NULL, 103", 103, "SUCCESS", id="both: all inside"),
        pytest.param("upper", "-500, 999, 100", 999, "FAIL", id="upper: the largest"),
        pytest.param("lower", "999, -500, 100", -500, "FAIL", id="lower: the smallest"),
        # A NaN fails a day of one row, so it's the most extreme on every side
        pytest.param("lower", "100, 'nan'::DOUBLE, 99", math.nan, "FAIL", id="lower: NaN"),
    ],
)
def test_iqr_outlier_check_takes_the_days_most_extreme_value(how: str, day: str, value: float, result: str) -> None:
    """With several rows on the day, any outlier among them fails the check, whatever the rows' order.

    Only the first row returned was compared (https://github.com/ottogroup/koality/issues/195).
    """
    client = duckdb.connect()
    client.execute(
        "CREATE TABLE t AS SELECT DATE '2024-01-01' + i::INT AS d, (100 + i % 3)::DOUBLE AS v FROM range(10) r(i)",
    )
    client.execute(f"INSERT INTO t SELECT DATE '2024-01-11', UNNEST([{day}])")
    check = IqrOutlierCheck(
        "",
        None,
        "v",
        "t",
        10,
        how,  # ty: ignore[invalid-argument-type]
        1.5,
        min_history=1,
        filters={"d": {"column": "d", "value": "2024-01-11", "type": "date"}},
    )

    checked = check(client)

    assert checked["RESULT"] == result
    assert math.isnan(checked["VALUE"]) if math.isnan(value) else checked["VALUE"] == value


@pytest.mark.parametrize(
    ("history", "options", "result", "message"),
    [
        # The issue's case: a single value before, so the quartiles fail any other value
        pytest.param(1, {"min_history": 4}, "ERROR", "have 1 value, fewer than min_history (4)", id="one value"),
        pytest.param(3, {"min_history": 4}, "ERROR", "have 3 values, fewer than min_history (4)", id="three values"),
        pytest.param(4, {"min_history": 4}, "SUCCESS", None, id="enough values"),
        pytest.param(1, {"min_history": 2, "monitor_only": True}, "MONITOR_ONLY", None, id="monitor_only"),
    ],
)
def test_iqr_outlier_check_needs_min_history(history: int, options: dict, result: str, message: str | None) -> None:
    """Too few values before are an ERROR: quartiles of one fail any other (https://github.com/ottogroup/koality/issues/268).

    A day of 11 after days of 10 and 12, alternating, passes with enough of them.
    """
    client = duckdb.connect()
    client.execute(
        "CREATE TABLE t AS SELECT DATE '2024-01-10' - i::INT AS d, IF(i = 0, 11, 10 + 2 * (i % 2)) AS v "
        "FROM range(?) r(i)",
        [history + 1],
    )
    check = IqrOutlierCheck(
        "",
        None,
        "v",
        "t",
        7,
        "both",
        1.5,
        filters={"d": {"column": "d", "value": "2024-01-10", "type": "date"}},
        **options,
    )

    checked = check(client)

    assert checked["RESULT"] == result
    if message:
        assert f"errored: the 7 days before 2024-01-10 {message}" in check.message
    else:
        assert checked["VALUE"] == 11
    if result != "SUCCESS":
        # Too little history: no thresholds computed from it
        assert (checked["LOWER_THRESHOLD"], checked["UPPER_THRESHOLD"]) == (-math.inf, math.inf)


def test_iqr_outlier_check_monitor_only_without_an_interquartile_range() -> None:
    """A monitor_only check without an interquartile range records the day's value with open thresholds."""
    client = duckdb.connect()
    client.execute("CREATE TABLE t AS SELECT DATE '2024-01-10' AS d, 1.0 AS v")
    check = IqrOutlierCheck(
        "",
        None,
        "v",
        "t",
        7,
        "both",
        1.5,
        min_history=1,
        filters={"d": {"column": "d", "value": "2024-01-10", "type": "date"}},
        monitor_only=True,
    )

    result = check(client)

    assert (result["RESULT"], result["VALUE"]) == ("MONITOR_ONLY", 1.0)
    assert (result["LOWER_THRESHOLD"], result["UPPER_THRESHOLD"]) == (-math.inf, math.inf)


@pytest.mark.parametrize(
    "value",
    [
        pytest.param(100000001, id="beyond FLOAT's precision"),
        pytest.param(1e39, id="beyond FLOAT's range"),
    ],
)
def test_iqr_outlier_check_computes_in_double_precision(value: float) -> None:
    """The quartiles keep large values: the day's value equal to every day's before passes, as it should."""
    client = duckdb.connect()
    client.execute(
        "CREATE TABLE t AS SELECT DATE '2024-01-10' - i::INT AS d, ?::DOUBLE AS v FROM range(8) r(i)",
        [value],
    )
    check = IqrOutlierCheck(
        "",
        None,
        "v",
        "t",
        7,
        "both",
        1.5,
        min_history=1,
        filters={"d": {"column": "d", "value": "2024-01-10", "type": "date"}},
    )

    result = check(client)

    assert (result["RESULT"], result["VALUE"]) == ("SUCCESS", value)
    assert result["LOWER_THRESHOLD"] == result["UPPER_THRESHOLD"] == value


def test_iqr_outlier_check_failure_oven_2024_02_12(duckdb_client_iqr_oven: duckdb.DuckDBPyConnection) -> None:
    """Test IqrOutlierCheck fails for oven data on 2024-02-12 with outlier value."""
    check = IqrOutlierCheck(
        database_accessor="",
        database_provider=None,
        check_column="VALUE",
        table="dummy_table_iqr_oven",
        filters={
            "date": {"column": "BQ_PARTITIONTIME", "value": "2024-02-12", "type": "date"},
        },
        interval_days=14,
        how="upper",
        iqr_factor=1.5,
        min_history=1,
    )
    result = check(duckdb_client_iqr_oven)
    assert result["VALUE"] == 554.0
    assert result["RESULT"] == "FAIL"


def test_iqr_outlier_check_failure_oven_2024_02_13(duckdb_client_iqr_oven: duckdb.DuckDBPyConnection) -> None:
    """Test IqrOutlierCheck fails for oven data on 2024-02-13 with outlier value."""
    check = IqrOutlierCheck(
        database_accessor="",
        database_provider=None,
        check_column="VALUE",
        table="dummy_table_iqr_oven",
        filters={
            "date": {"column": "BQ_PARTITIONTIME", "value": "2024-02-13", "type": "date"},
        },
        interval_days=14,
        how="upper",
        iqr_factor=1.5,
        min_history=1,
    )
    result = check(duckdb_client_iqr_oven)
    assert result["VALUE"] == 583.0
    assert result["RESULT"] == "FAIL"


@pytest.mark.parametrize(
    ("value", "type_"),
    [
        ("uuid()", "UUID"),
        ("DATE '2024-01-10'", "DATE"),
        ("TIMESTAMP '2024-01-10 08:00'", "TIMESTAMP"),
        ("1", "INTEGER"),
    ],
)
def test_regex_match_check_of_a_column_that_isn_t_text_names_the_cast(value: str, type_: str) -> None:
    """The check's error says to cast the column to VARCHAR, not DuckDB's binder error.

    https://github.com/ottogroup/koality/issues/592
    """
    conn = duckdb.connect()
    conn.execute(f"CREATE TABLE t AS SELECT {value} AS c")
    check = RegexMatchCheck("", None, "t", "c", "^2024", lower_threshold=1)

    assert check(conn)["RESULT"] == "ERROR"
    assert check.message == (
        f"ALL: Metric c_regex_match_ratio errored: c is {type_}, not text, which a regex matches: set "
        "`cast: VARCHAR` on the check to match its text as DuckDB writes it (e.g. a DATE as 2024-01-31)"
    )


def test_regex_match_check_of_a_column_cast_to_varchar_matches_duckdb_s_text() -> None:
    """A cast to VARCHAR matches the text DuckDB writes (https://github.com/ottogroup/koality/issues/592)."""
    conn = duckdb.connect()
    conn.execute("CREATE TABLE t AS SELECT DATE '2024-01-10' AS c")
    check = RegexMatchCheck("", None, "t", "c", "^2024-01-10$", lower_threshold=1, cast={"c": "VARCHAR"})

    assert (check(conn)["RESULT"], check.result["VALUE"]) == ("SUCCESS", 1.0)


def test_regex_match_check_s_format_of_a_uuid_column_matches_once_cast() -> None:
    """A `format` of a UUID column names the cast, which then matches (https://github.com/ottogroup/koality/issues/592)."""
    conn = duckdb.connect()
    conn.execute("CREATE TABLE t AS SELECT uuid() AS c")
    check = RegexMatchCheck("", None, "t", "c", format="uuid", lower_threshold=1)
    cast = RegexMatchCheck("", None, "t", "c", format="uuid", lower_threshold=1, cast={"c": "VARCHAR"})

    assert check(conn)["RESULT"] == "ERROR"
    assert "c is UUID, not text, which a regex matches: set `cast: VARCHAR`" in str(check.message)
    assert (cast(conn)["RESULT"], cast.result["VALUE"]) == ("SUCCESS", 1.0)


def test_regex_match_check_of_a_column_cast_to_another_type_names_the_cast() -> None:
    """The type the check reads is its cast's, not the column's (https://github.com/ottogroup/koality/issues/592)."""
    conn = duckdb.connect()
    conn.execute("CREATE TABLE t AS SELECT '2024-01-10' AS c")
    check = RegexMatchCheck("", None, "t", "c", "^2024", lower_threshold=1, cast={"c": "DATE"})

    assert check(conn)["RESULT"] == "ERROR"
    assert "c cast to DATE, not text, which a regex matches: set `cast: VARCHAR`" in str(check.message)


def test_regex_match_check_of_a_missing_column_keeps_duckdb_s_error() -> None:
    """Only a column that isn't text gets the cast's message."""
    conn = duckdb.connect()
    conn.execute("CREATE TABLE t AS SELECT 'x' AS c")
    check = RegexMatchCheck("", None, "t", "missing", "x", lower_threshold=1)

    assert check(conn)["RESULT"] == "ERROR"
    assert 'Referenced column "missing" not found' in str(check.message)
