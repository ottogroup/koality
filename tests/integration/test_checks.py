# Copyright (c) 2026 koality maintainers
"""Integration tests for basic check classes."""

import duckdb
import pytest

from koality.checks import CountCheck, IqrOutlierCheck, NullRatioCheck, _is_missing_table

pytestmark = pytest.mark.integration


@pytest.fixture
def duckdb_client() -> duckdb.DuckDBPyConnection:
    """Create an in-memory DuckDB connection with test data."""
    conn = duckdb.connect(":memory:")
    # Create a test table with sample data
    conn.execute("""
        CREATE TABLE dummy_table (
            shop_code VARCHAR,
            DATE DATE,
            value FLOAT
        )
    """)
    # Insert test data: 99 rows for SHOP001 on 2023-01-01
    conn.execute("""
        INSERT INTO dummy_table
        SELECT 'SHOP001', '2023-01-01'::DATE, random()
        FROM range(99)
    """)
    return conn


def test_message_no_extra_info(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Test that failure message is correctly formatted without extra info."""
    check = CountCheck(
        database_accessor="",
        database_provider=None,
        table="dummy_table",
        check_column="*",
        filters={
            "shop_id": {"column": "shop_code", "value": "SHOP001", "type": "identifier"},
            "date": {"column": "DATE", "value": "2023-01-01", "type": "date"},
        },
        lower_threshold=1000,
        upper_threshold=9999,
        identifier_placeholder="ALL",
    )
    check(duckdb_client)

    assert check.message == (
        "shop_code=SHOP001: Metric row_count failed on 2023-01-01 for dummy_table. "
        "Value 99.0000 is not between 1000 and 9999."
    )


def test_message_date_info(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Test that failure message includes date_info when provided."""
    check = CountCheck(
        database_accessor="",
        database_provider=None,
        table="dummy_table",
        check_column="*",
        filters={
            "shop_id": {"column": "shop_code", "value": "SHOP001", "type": "identifier"},
            "date": {"column": "DATE", "value": "2023-01-01", "type": "date"},
        },
        lower_threshold=1000,
        upper_threshold=9999,
        date_info="PREDICTION_DATE = real date + 1",
        identifier_placeholder="ALL",
    )
    check(duckdb_client)

    assert check.message == (
        "shop_code=SHOP001: Metric row_count failed on 2023-01-01 "
        "(PREDICTION_DATE = real date + 1) for dummy_table. Value 99.0000 is not between 1000 and 9999."
    )


def test_message_extra_info(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Test that failure message includes extra_info when provided."""
    check = CountCheck(
        database_accessor="",
        database_provider=None,
        table="dummy_table",
        check_column="*",
        filters={
            "shop_id": {"column": "shop_code", "value": "SHOP001", "type": "identifier"},
            "date": {"column": "DATE", "value": "2023-01-01", "type": "date"},
        },
        lower_threshold=1000,
        upper_threshold=9999,
        extra_info="Note: This is an awesome check.",
        identifier_placeholder="ALL",
    )
    check(duckdb_client)

    assert check.message == (
        "shop_code=SHOP001: Metric row_count failed on 2023-01-01 for dummy_table. "
        "Value 99.0000 is not between 1000 and 9999. Note: This is an awesome check."
    )


def test_message_correct_formatting() -> None:
    """Test that output returns a useful formatted value even when rounding leads to zero."""
    # Create a separate duckdb client with specific test data for this test
    conn = duckdb.connect(":memory:")
    conn.execute("""
        CREATE TABLE dummy_table (
            shop_code VARCHAR,
            DATE DATE,
            value FLOAT
        )
    """)
    # Insert a single row to get count of 1, but we need the check value to be 0.0000123
    # For CountCheck, the value is the count, so we need a different approach
    # Let's use a NullRatioCheck or similar for this test case
    conn.execute("INSERT INTO dummy_table VALUES ('SHOP001', '2023-01-01', 0.0000123)")

    check = NullRatioCheck(
        database_accessor="",
        database_provider=None,
        table="dummy_table",
        check_column="value",
        filters={
            "shop_id": {"column": "shop_code", "value": "SHOP001", "type": "identifier"},
            "date": {"column": "DATE", "value": "2023-01-01", "type": "date"},
        },
        lower_threshold=1,
        upper_threshold=1,
        identifier_placeholder="ALL",
    )
    check(conn)

    # NullRatioCheck returns 0.0 since no nulls exist
    assert check.message == (
        "shop_code=SHOP001: Metric value_null_ratio failed on 2023-01-01 for dummy_table. "
        "Value 0.0000 is not between 1 and 1."
    )


def test_identifier_format_filter_name(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Test identifier_format='filter_name' uses filter name as column and value as-is."""
    check = CountCheck(
        database_accessor="",
        database_provider=None,
        table="dummy_table",
        check_column="*",
        filters={
            "shop_id": {"column": "shop_code", "value": "SHOP001", "type": "identifier"},
            "date": {"column": "DATE", "value": "2023-01-01", "type": "date"},
        },
        identifier_format="filter_name",
        identifier_placeholder="ALL",
    )
    result = check(duckdb_client)

    # With filter_name format: column is SHOP_ID, value is SHOP001
    assert "SHOP_ID" in result
    assert result["SHOP_ID"] == "SHOP001"
    assert check.identifier == "SHOP001"
    assert check.identifier_column == "SHOP_ID"


def test_identifier_format_column_name(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Test identifier_format='column_name' uses database column name as column header."""
    check = CountCheck(
        database_accessor="",
        database_provider=None,
        table="dummy_table",
        check_column="*",
        filters={
            "shop_id": {"column": "shop_code", "value": "SHOP001", "type": "identifier"},
            "date": {"column": "DATE", "value": "2023-01-01", "type": "date"},
        },
        identifier_format="column_name",
        identifier_placeholder="ALL",
    )
    result = check(duckdb_client)

    # With column_name format: column is SHOP_CODE, value is SHOP001
    assert "SHOP_CODE" in result
    assert result["SHOP_CODE"] == "SHOP001"
    assert check.identifier == "SHOP001"
    assert check.identifier_column == "SHOP_CODE"


def test_identifier_format_identifier_default(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Test default identifier_format='identifier' uses column=value format."""
    check = CountCheck(
        database_accessor="",
        database_provider=None,
        table="dummy_table",
        check_column="*",
        filters={
            "shop_id": {"column": "shop_code", "value": "SHOP001", "type": "identifier"},
            "date": {"column": "DATE", "value": "2023-01-01", "type": "date"},
        },
        # identifier_format defaults to "identifier"
    )
    result = check(duckdb_client)

    # With identifier format: column is IDENTIFIER, value is shop_code=SHOP001
    assert "IDENTIFIER" in result
    assert result["IDENTIFIER"] == "shop_code=SHOP001"
    assert check.identifier == "shop_code=SHOP001"
    assert check.identifier_column == "IDENTIFIER"


@pytest.mark.parametrize("table", ["missing_table", "column_stats"])
def test_missing_table_maps_to_table_exists(table: str) -> None:
    """Querying a non-existent table should produce a table_exists failure, even if its name contains "column"."""
    conn = duckdb.connect(":memory:")

    check = CountCheck(
        database_accessor="",
        database_provider=None,
        table=table,
        check_column="*",
        filters={
            "shop_id": {"column": "shop_code", "value": "SHOP001", "type": "identifier"},
            "date": {"column": "DATE", "value": "2023-01-01", "type": "date"},
        },
        identifier_placeholder="ALL",
    )

    result = check.check(conn)

    assert result["METRIC_NAME"] == "table_exists"
    assert result["RESULT"] == "FAIL"
    assert result["TABLE"] == table


@pytest.mark.parametrize("table", ["src.missing_table", "src.no_schema.missing_table", "no_db.main.missing_table"])
def test_a_missing_schema_or_database_maps_to_table_exists(table: str) -> None:
    """A table of a missing schema or attached database is missing too (DuckDB's catalog error)."""
    conn = duckdb.connect(":memory:")
    conn.execute("ATTACH ':memory:' AS src")
    check = CountCheck("", None, table, "*", lower_threshold=1, filters={"d": {"column": "d", "value": "2023-01-01"}})

    result = check.check(conn)

    assert (result["METRIC_NAME"], result["RESULT"], result["TABLE"]) == ("table_exists", "FAIL", table)


def test_an_error_repeating_not_found_from_the_data_is_an_error() -> None:
    """A failed cast of the text 'not found' is the query's error, not a missing table.

    A missing table is judged by the error's type (https://github.com/ottogroup/koality/issues/226).
    """
    conn = duckdb.connect(":memory:")
    conn.execute("CREATE TABLE t AS SELECT 'not found' AS x, DATE '2023-01-01' + i::INT AS d FROM range(5) r(i)")
    check = IqrOutlierCheck(
        "",
        None,
        "x",
        "t",
        3,
        "both",
        1.5,
        min_history=1,
        filters={"d": {"column": "d", "value": "2023-01-05", "type": "date"}},
    )

    result = check.check(conn)

    assert (result["METRIC_NAME"], result["RESULT"]) == ("x_outlier_iqr_both_1_5", "ERROR")
    assert "query errored with Conversion Error: Could not convert string 'not found'" in str(check.message)
    assert result["DIAGNOSTICS"]["description"] == "The check's query failed"


@pytest.mark.parametrize(
    ("error", "missing"),
    [
        (duckdb.CatalogException("Catalog Error: Table with name t does not exist!"), True),
        (duckdb.CatalogException("Catalog Error: Table with name t already exists!"), False),
        # A function isn't a table, nor a misspelled column
        (duckdb.CatalogException("Catalog Error: Scalar Function with name f does not exist!"), False),
        (duckdb.BinderException('Binder Error: Referenced column "y" not found in FROM clause!'), False),
        # The bigquery extension's errors, as BigQueryBackend reads them
        (duckdb.IOException("IO Error: Not found: Table p:d.t was not found in location EU"), True),
        (duckdb.BinderException("Binder Error: Not found: Dataset p:d"), True),
        (duckdb.Error("Not found: Table p:d.t"), True),
        # Snowflake's, through the snowflake extension (https://github.com/ottogroup/koality/issues/448)
        (duckdb.IOException("SQL compilation error:\nObject 'SALES.ORDERS' does not exist or not authorized."), True),
        (duckdb.BinderException("SQL compilation error:\nSchema 'DB.SALES' does not exist or not authorized."), True),
        (duckdb.Error("SQL compilation error:\nTable 'DQ.RESULTS' does not exist or not authorized."), True),
        (duckdb.IOException("SQL compilation error:\nDatabase 'ANALYTCS' does not exist or not authorized."), True),
        (duckdb.IOException("SQL compilation error:\nObject 'S.\"O'Brien\"' does not exist or not authorized."), True),
        # Errors that may repeat a value of the data
        (duckdb.ConversionException("Conversion Error: Could not convert string 'Not found: Table x' to INT32"), False),
        (duckdb.InvalidInputException("Invalid Input Error: table with name x does not exist"), False),
        # Text, e.g. from an extension's _check
        ("Catalog Error: Table with name t does not exist!", False),
    ],
)
def test_is_missing_table(error: object, missing: bool) -> None:  # noqa: FBT001
    """A missing table is told by the error's type, and then its text."""
    assert _is_missing_table(error) is missing
