# Copyright (c) 2026 koality maintainers
"""Integration tests for MatchRateCheck."""

import duckdb
import pytest

from koality.checks import MatchRateCheck
from koality.executor import CheckExecutor
from koality.models import Config, _MatchRateCheck

pytestmark = pytest.mark.integration


@pytest.fixture
def duckdb_client() -> duckdb.DuckDBPyConnection:
    """Create an in-memory DuckDB connection with test data for match rate checks."""
    conn = duckdb.connect(":memory:")

    # Create purchase_order table
    conn.execute("""
        CREATE TABLE purchase_order (
            DATE DATE,
            shop_code VARCHAR,
            product_number VARCHAR
        )
    """)

    # Insert purchase data
    # - 6 rows for 2023-01-01: 1 for SHOP006 (irrelevant), 5 for SHOP001
    # - 1 row for 2022-12-31 (too early)
    # - 1 row for 2023-01-02 (too late)
    conn.execute("""
        INSERT INTO purchase_order VALUES
        ('2023-01-01', 'SHOP006', 'SHOP006-0001'),
        ('2023-01-01', 'SHOP001', 'SHOP001-0001'),
        ('2023-01-01', 'SHOP001', 'SHOP001-0002'),
        ('2023-01-01', 'SHOP001', 'SHOP001-0003'),
        ('2023-01-01', 'SHOP001', 'SHOP001-0001'),
        ('2023-01-01', 'SHOP001', 'SHOP001-9999'),
        ('2022-12-31', 'SHOP001', 'SHOP001-0040'),
        ('2023-01-02', 'SHOP001', 'SHOP001-0040')
    """)

    # Create skufeed table
    conn.execute("""
        CREATE TABLE skufeed (
            DATE DATE,
            shop_code VARCHAR,
            product_number VARCHAR
        )
    """)

    # Insert skufeed data
    conn.execute("""
        INSERT INTO skufeed VALUES
        ('2022-12-31', 'SHOP001', 'SHOP001-9999'),
        ('2023-01-02', 'SHOP001', 'SHOP001-9999'),
        ('2023-01-01', 'SHOP001', 'SHOP001-0001'),
        ('2023-01-01', 'SHOP001', 'SHOP001-0001'),
        ('2023-01-01', 'SHOP001', 'SHOP001-0002'),
        ('2023-01-01', 'SHOP001', 'SHOP001-0002'),
        ('2023-01-01', 'SHOP001', 'SHOP001-0003'),
        ('2023-01-01', 'SHOP001', 'SHOP001-0003'),
        ('2023-01-01', 'SHOP001', 'SHOP001-0040'),
        ('2023-01-01', 'SHOP006', 'SHOP006-0001')
    """)

    return conn


@pytest.fixture
def duckdb_client_renamed() -> duckdb.DuckDBPyConnection:
    """Create an in-memory DuckDB connection with renamed columns for testing different join column names."""
    conn = duckdb.connect(":memory:")

    # Create purchase_order table with renamed column
    conn.execute("""
        CREATE TABLE purchase_order_renamed (
            DATE DATE,
            shop_code VARCHAR,
            product_number_v2 VARCHAR
        )
    """)

    conn.execute("""
        INSERT INTO purchase_order_renamed VALUES
        ('2023-01-01', 'SHOP006', 'SHOP006-0001'),
        ('2023-01-01', 'SHOP001', 'SHOP001-0001'),
        ('2023-01-01', 'SHOP001', 'SHOP001-0002'),
        ('2023-01-01', 'SHOP001', 'SHOP001-0003'),
        ('2023-01-01', 'SHOP001', 'SHOP001-0001'),
        ('2023-01-01', 'SHOP001', 'SHOP001-9999'),
        ('2022-12-31', 'SHOP001', 'SHOP001-0040'),
        ('2023-01-02', 'SHOP001', 'SHOP001-0040')
    """)

    # Create skufeed table (same as before)
    conn.execute("""
        CREATE TABLE skufeed (
            DATE DATE,
            shop_code VARCHAR,
            product_number VARCHAR
        )
    """)

    conn.execute("""
        INSERT INTO skufeed VALUES
        ('2022-12-31', 'SHOP001', 'SHOP001-9999'),
        ('2023-01-02', 'SHOP001', 'SHOP001-9999'),
        ('2023-01-01', 'SHOP001', 'SHOP001-0001'),
        ('2023-01-01', 'SHOP001', 'SHOP001-0001'),
        ('2023-01-01', 'SHOP001', 'SHOP001-0002'),
        ('2023-01-01', 'SHOP001', 'SHOP001-0002'),
        ('2023-01-01', 'SHOP001', 'SHOP001-0003'),
        ('2023-01-01', 'SHOP001', 'SHOP001-0003'),
        ('2023-01-01', 'SHOP001', 'SHOP001-0040'),
        ('2023-01-01', 'SHOP006', 'SHOP006-0001')
    """)

    return conn


def test_match_rate_check(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Test match rate check with shop and date filtering.

    Validates:
    - 4 / 5 product_numbers of purchases should be found
    - Data before / after check day are excluded
    - Data of other shops are excluded
    """
    check = MatchRateCheck(
        database_accessor="",
        database_provider=None,
        left_table="purchase_order",
        right_table="skufeed",
        join_columns=["product_number"],
        check_column="product_number",
        filters={
            "shop_id": {"column": "shop_code", "value": "SHOP001", "type": "identifier"},
            "date": {"column": "DATE", "value": "2023-01-01", "type": "date"},
        },
    )
    result = check(duckdb_client)
    # 4 / 5 product_numbers found (SHOP001-9999 not in skufeed on that date)
    assert result["VALUE"] == 0.8


def test_match_rate_check_join_via_2(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Tests if check also works if join is done via more than 1 column."""
    check = MatchRateCheck(
        database_accessor="",
        database_provider=None,
        left_table="purchase_order",
        right_table="skufeed",
        join_columns=["DATE", "product_number"],
        check_column="product_number",
        filters={
            "shop_id": {"column": "shop_code", "value": "SHOP001", "type": "identifier"},
            "date": {"column": "DATE", "value": "2023-01-01", "type": "date"},
        },
    )
    result = check(duckdb_client)
    # 4 / 5 product_numbers found
    assert result["VALUE"] == 0.8


def test_match_rate_check_different_join_col_names(duckdb_client_renamed: duckdb.DuckDBPyConnection) -> None:
    """Tests if check also works if join is done via columns with different names."""
    check = MatchRateCheck(
        database_accessor="",
        database_provider=None,
        left_table="purchase_order_renamed",
        right_table="skufeed",
        join_columns_left=["DATE", "product_number_v2"],
        join_columns_right=["DATE", "product_number"],
        check_column="product_number",
        filters={
            "shop_id": {"column": "shop_code", "value": "SHOP001", "type": "identifier"},
            "date": {"column": "DATE", "value": "2023-01-01", "type": "date"},
        },
    )
    result = check(duckdb_client_renamed)
    # 4 / 5 product_numbers found
    assert result["VALUE"] == 0.8


def test_match_rate_check_dotted_column_names(duckdb_client_dotted_columns: duckdb.DuckDBPyConnection) -> None:
    """Test match rate check with dotted column names in join_columns_right (like 'value.shopId').

    This tests the fix where dotted column names in join_columns_right are converted to
    underscore-aliased names (value.shopId → value_shopId) to match the column names
    created when loading data from external sources. The test simulates how BigQuery struct
    columns are aliased - in the actual table they're stored as 'value_shopId', but in the
    config they're referenced as 'value.shopId'.

    Note: Uses a non-empty database_accessor to indicate data was loaded/flattened.
    """
    check = MatchRateCheck(
        database_accessor="bigquery.project.dataset",  # Non-empty to trigger underscore conversion
        database_provider=None,
        left_table="tracking_purchase",
        right_table="skufeed",
        join_columns_left=["BQ_PARTITIONTIME", "shopId", "product_number"],
        join_columns_right=["BQ_PARTITIONTIME", "value.shopId", "product_number"],
        check_column="product_number",
        filters={
            "partition_date": {"column": "BQ_PARTITIONTIME", "value": "2023-01-01", "type": "date"},
        },
        filters_left={
            "shop_id": {"column": "shopId", "value": "EC1705", "type": "identifier"},
        },
        filters_right={
            "shop_id": {"column": "value.shopId", "value": "EC1705", "type": "identifier"},
        },
    )
    # Where the executor stages the fetched rows: a check with an accessor reads only them
    check.staging_catalog = "memory"
    result = check(duckdb_client_dotted_columns)
    # 3 / 4 product_numbers found (PROD-999 not in skufeed)
    assert result["VALUE"] == 0.75


def test_match_rate_check_with_struct_columns(duckdb_client_with_struct: duckdb.DuckDBPyConnection) -> None:
    """Test match rate check with dotted column names that get aliased with underscores when cached.

    This simulates the real BigQuery → DuckDB scenario: In BigQuery config, struct columns
    are referenced as 'value.shopId', but when the data is loaded into DuckDB cache,
    these columns are aliased with underscores ('value_shopId'). The fix ensures that:
    1. The SELECT DISTINCT statement uses the underscore-aliased name ('value_shopId' not 'value.shopId')
    2. The JOIN conditions compare the left column to the right one selected as 'koality_join_<n>'
    3. The WHERE clauses use the underscore-aliased name (via strip_dotted_columns)
    """
    check = MatchRateCheck(
        database_accessor="",
        database_provider=None,
        left_table="tracking_purchase",
        right_table="skufeed",
        join_columns_left=["BQ_PARTITIONTIME", "shopId", "product_number"],
        join_columns_right=["BQ_PARTITIONTIME", "value.shopId", "product_number"],  # Config uses dotted notation
        check_column="product_number",
        filters={
            "partition_date": {"column": "BQ_PARTITIONTIME", "value": "2023-01-01", "type": "date"},
        },
        filters_left={
            "shop_id": {"column": "shopId", "value": "EC1705", "type": "identifier"},
        },
        filters_right={
            "shop_id": {"column": "value.shopId", "value": "EC1705", "type": "identifier"},
        },
    )
    result = check(duckdb_client_with_struct)
    # 3 / 4 product_numbers found (PROD-999 not in skufeed)
    assert result["VALUE"] == 0.75


def test_match_rate_check_left_table_with_in_right_table_column() -> None:
    """A left table column named like the query's `in_right_table` marker doesn't make it ambiguous."""
    conn = duckdb.connect(":memory:")
    conn.execute("CREATE TABLE events AS SELECT * FROM (VALUES ('S1', FALSE), ('S2', TRUE)) v(shop, in_right_table)")
    conn.execute("CREATE TABLE shops AS SELECT 'S1' AS shop")
    check = MatchRateCheck(
        database_accessor="",
        database_provider=None,
        left_table="events",
        right_table="shops",
        join_columns=["shop"],
        check_column="shop",
    )
    result = check(conn)
    assert result["VALUE"] == 0.5, result


@pytest.mark.parametrize(
    ("day", "shop"),
    [
        ("2023-01-01", "SHOP999"),
        ("2022-12-30", "SHOP001"),
        ("2023-01-03", "SHOP001"),
        ("2023-01-03", "SHOP999"),
    ],
)
def test_match_rate_check_no_data(duckdb_client: duckdb.DuckDBPyConnection, day: str, shop: str) -> None:
    """Test check if there is no data for the shop / day combination."""
    check = MatchRateCheck(
        database_accessor="",
        database_provider=None,
        left_table="purchase_order",
        right_table="skufeed",
        join_columns=["product_number"],
        check_column="product_number",
        filters={
            "shop_id": {"column": "shop_code", "value": shop, "type": "identifier"},
            "date": {"column": "DATE", "value": day, "type": "date"},
        },
    )
    result = check(duckdb_client)
    # No data for this shop/day -> data_exists check
    assert result["METRIC_NAME"] == "data_exists"
    assert result["DATE"] == day
    assert result["IDENTIFIER"] == f"shop_code={shop}"


@pytest.fixture
def duckdb_client_dotted_columns() -> duckdb.DuckDBPyConnection:
    """Create an in-memory DuckDB connection with underscore-aliased column names.

    This simulates data loaded from external sources where struct columns like 'value.shopId'
    are aliased to 'value_shopId' using deterministic underscore replacement.
    """
    conn = duckdb.connect(":memory:")

    # Create tracking table
    conn.execute("""
        CREATE TABLE tracking_purchase (
            BQ_PARTITIONTIME DATE,
            shopId VARCHAR,
            product_number VARCHAR
        )
    """)

    conn.execute("""
        INSERT INTO tracking_purchase VALUES
        ('2023-01-01', 'EC1705', 'PROD-001'),
        ('2023-01-01', 'EC1705', 'PROD-002'),
        ('2023-01-01', 'EC1705', 'PROD-003'),
        ('2023-01-01', 'EC1705', 'PROD-999')
    """)

    # Create skufeed table with underscore-aliased struct columns
    # In config these are referenced as 'value.shopId', in DuckDB they're 'value_shopId'
    conn.execute("""
        CREATE TABLE skufeed (
            BQ_PARTITIONTIME DATE,
            value_shopId VARCHAR,
            clickstreamSkuId VARCHAR,
            product_number VARCHAR
        )
    """)

    conn.execute("""
        INSERT INTO skufeed VALUES
        ('2023-01-01', 'EC1705', 'SKU-001', 'PROD-001'),
        ('2023-01-01', 'EC1705', 'SKU-002', 'PROD-002'),
        ('2023-01-01', 'EC1705', 'SKU-003', 'PROD-003')
    """)

    return conn


@pytest.fixture
def duckdb_client_with_struct() -> duckdb.DuckDBPyConnection:
    """Create an in-memory DuckDB connection with actual STRUCT columns.

    This fixture creates tables with real nested STRUCT columns (like BigQuery has)
    to test that dotted notation in config (value.shopId) properly accesses nested fields.
    """
    conn = duckdb.connect(":memory:")

    # Create tracking table with regular columns
    conn.execute("""
        CREATE TABLE tracking_purchase (
            BQ_PARTITIONTIME DATE,
            shopId VARCHAR,
            product_number VARCHAR
        )
    """)

    conn.execute("""
        INSERT INTO tracking_purchase VALUES
        ('2023-01-01', 'EC1705', 'PROD-001'),
        ('2023-01-01', 'EC1705', 'PROD-002'),
        ('2023-01-01', 'EC1705', 'PROD-003'),
        ('2023-01-01', 'EC1705', 'PROD-999')
    """)

    # Create skufeed table with actual STRUCT columns (nested data)
    # This represents raw BigQuery data with struct types
    conn.execute("""
        CREATE TABLE skufeed (
            BQ_PARTITIONTIME DATE,
            value STRUCT(shopId VARCHAR, clickstreamSkuId VARCHAR),
            product_number VARCHAR
        )
    """)

    conn.execute("""
        INSERT INTO skufeed VALUES
        ('2023-01-01', {'shopId': 'EC1705', 'clickstreamSkuId': 'SKU-001'}, 'PROD-001'),
        ('2023-01-01', {'shopId': 'EC1705', 'clickstreamSkuId': 'SKU-002'}, 'PROD-002'),
        ('2023-01-01', {'shopId': 'EC1705', 'clickstreamSkuId': 'SKU-003'}, 'PROD-003')
    """)

    return conn


@pytest.fixture
def duckdb_client_one_table_empty() -> duckdb.DuckDBPyConnection:
    """Create an in-memory DuckDB connection with one empty table."""
    conn = duckdb.connect(":memory:")

    # Create purchase_order table
    conn.execute("""
        CREATE TABLE purchase_order (
            DATE DATE,
            shop_code VARCHAR,
            product_number VARCHAR
        )
    """)

    # Create skufeed table
    conn.execute("""
        CREATE TABLE skufeed (
            DATE DATE,
            shop_code VARCHAR,
            product_number VARCHAR
        )
    """)

    return conn


@pytest.mark.parametrize(
    ("left_empty"),
    [
        (True),
        (False),
    ],
)
def test_match_rate_check_one_table_empty(
    duckdb_client_one_table_empty: duckdb.DuckDBPyConnection,
    *,
    left_empty: bool,
) -> None:
    """Test check if one of the tables is empty."""
    conn = duckdb_client_one_table_empty
    if left_empty:
        # Insert skufeed data
        conn.execute("""
            INSERT INTO skufeed VALUES
            ('2023-01-01', 'SHOP001', 'SHOP001-0001')
        """)
    else:
        # Insert purchase data
        conn.execute("""
            INSERT INTO purchase_order VALUES
            ('2023-01-01', 'SHOP001', 'SHOP001-0001')
        """)

    check = MatchRateCheck(
        database_accessor="",
        database_provider=None,
        left_table="purchase_order",
        right_table="skufeed",
        join_columns=["product_number"],
        check_column="product_number",
        filters={
            "shop_id": {"column": "shop_code", "value": "SHOP001", "type": "identifier"},
            "date": {"column": "DATE", "value": "2023-01-01", "type": "date"},
        },
    )
    result = check(conn)
    # No data for this shop/day -> data_exists check
    assert result["METRIC_NAME"] == "data_exists"
    assert result["DATE"] == "2023-01-01"
    assert result["IDENTIFIER"] == "shop_code=SHOP001"


def test_match_rate_check_filters_left_right_via_model(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Test that filters_left and filters_right are correctly passed through the Pydantic model.

    Simulates the YAML → Pydantic model → executor → MatchRateCheck flow.
    Uses different dates for left and right tables via filters_left / filters_right.
    """
    config = _MatchRateCheck(
        check_type="MatchRateCheck",
        left_table="purchase_order",
        right_table="skufeed",
        join_columns=["product_number"],
        check_column="product_number",
        filters_left={
            "shop_id": {"column": "shop_code", "value": "SHOP001", "type": "identifier"},
            "date": {"column": "DATE", "value": "2023-01-01", "type": "date"},
        },
        filters_right={
            "date": {"column": "DATE", "value": "2023-01-01", "type": "date"},
        },
    )
    kwargs = config.model_dump(exclude={"check_type"}, exclude_none=True)
    kwargs["database_accessor"] = ""
    kwargs["database_provider"] = None
    kwargs["identifier_format"] = "identifier"
    kwargs["identifier_placeholder"] = "ALL"
    check = MatchRateCheck(**kwargs)
    result = check(duckdb_client)
    # 4 / 5 product_numbers of SHOP001 on 2023-01-01 found in skufeed
    assert result["VALUE"] == 0.8


def test_match_rate_check_different_dates_per_table(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Test that different date filters can be applied to left and right tables.

    Left table filtered to 2023-01-02 (1 row: SHOP001-0040),
    right table filtered to 2023-01-01 (contains SHOP001-0040 → match rate 1.0).
    """
    check = MatchRateCheck(
        database_accessor="",
        database_provider=None,
        left_table="purchase_order",
        right_table="skufeed",
        join_columns=["product_number"],
        check_column="product_number",
        filters_left={
            "shop_id": {"column": "shop_code", "value": "SHOP001", "type": "identifier"},
            "date": {"column": "DATE", "value": "2023-01-02", "type": "date"},
        },
        filters_right={
            "date": {"column": "DATE", "value": "2023-01-01", "type": "date"},
        },
    )
    result = check(duckdb_client)
    # SHOP001-0040 on 2023-01-02 left; skufeed on 2023-01-01 has SHOP001-0040 → match rate 1.0
    assert result["VALUE"] == 1.0


@pytest.mark.parametrize(
    ("filters", "day"),
    [
        pytest.param({"filters": {"date": {"column": "DATE", "value": "2023-01-01", "type": "date"}}}, "2023-01-01"),
        pytest.param(
            {"filters_left": {"date": {"column": "DATE", "value": "2023-01-01", "type": "date"}}},
            "2023-01-01",
            id="left only",
        ),
        pytest.param(
            {"filters_right": {"date": {"column": "DATE", "value": "2023-01-01", "type": "date"}}},
            "2023-01-01",
            id="right only",
        ),
        pytest.param(
            {
                "filters_left": {"date": {"column": "DATE", "value": "2023-01-02", "type": "date"}},
                "filters_right": {"date": {"column": "DATE", "value": "2023-01-01", "type": "date"}},
            },
            "2023-01-02",
            id="left's day before right's",
        ),
        pytest.param(
            {
                "filters": {"date": {"column": "DATE", "value": "2023-01-01", "type": "date"}},
                "filters_left": {"date": {"column": "DATE", "value": "2023-01-02", "type": "date"}},
            },
            "2023-01-02",
            id="left's day overriding the shared one",
        ),
        pytest.param(
            {
                "filters_left": {"date": {"column": "DATE", "type": "date", "operator": "!="}},
                "filters_right": {"date": {"column": "DATE", "value": "2023-01-01", "type": "date"}},
            },
            "2023-01-01",
            id="left's any day, right's day",
        ),
    ],
    ids=lambda value: value if isinstance(value, str) else None,
)
def test_the_results_date_is_the_checked_day(duckdb_client: duckdb.DuckDBPyConnection, filters: dict, day: str) -> None:
    """Also from a table's own date filter, e.g. on the left only, not the day of the run.

    https://github.com/ottogroup/koality/issues/201
    """
    check = MatchRateCheck(
        database_accessor="",
        database_provider=None,
        left_table="purchase_order",
        right_table="skufeed",
        join_columns=["product_number"],
        check_column="product_number",
        **filters,
    )

    assert check(duckdb_client)["DATE"] == day


SHOP = {"shop_id": {"column": "shop_code", "value": "SHOP001", "type": "identifier"}}
DAY = {"date": {"column": "DATE", "value": "2023-01-01", "type": "date"}}


@pytest.mark.parametrize(
    "filters",
    [
        pytest.param({"filters": {**SHOP, **DAY}}, id="shared"),
        pytest.param({"filters": DAY, "filters_left": SHOP}, id="left only"),
        pytest.param({"filters": DAY, "filters_right": SHOP}, id="right only"),
    ],
)
def test_the_results_identifier_is_the_identifier_filters(
    duckdb_client: duckdb.DuckDBPyConnection,
    filters: dict,
) -> None:
    """Also from a table's own identifier filter, so the result isn't stored as ALL among other shops' results.

    https://github.com/ottogroup/koality/issues/347
    """
    check = MatchRateCheck(
        database_accessor="",
        database_provider=None,
        left_table="purchase_order",
        right_table="skufeed",
        join_columns=["product_number"],
        check_column="product_number",
        **filters,
    )

    assert check(duckdb_client)["IDENTIFIER"] == "shop_code=SHOP001"


def test_a_table_filter_merges_into_the_shared_one_in_code(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Created in code, too: only the left table's day given, its column and type come from the shared date filter.

    https://github.com/ottogroup/koality/issues/350
    """
    check = MatchRateCheck(
        database_accessor="",
        database_provider=None,
        left_table="purchase_order",
        right_table="skufeed",
        join_columns=["product_number"],
        check_column="product_number",
        filters={**SHOP, "date": {"column": "DATE", "value": "2023-01-01", "type": "date"}},
        filters_left={"date": {"value": "2023-01-02"}},
    )

    result = check(duckdb_client)

    # SHOP001-0040 on 2023-01-02 left; skufeed on 2023-01-01 has it
    assert (result["DATE"], result["VALUE"]) == ("2023-01-02", 1.0)


@pytest.mark.parametrize("accessor", ["", "src"], ids=["direct", "fetched"])
def test_the_match_rate_isn_t_rounded(accessor: str) -> None:
    """4 unmatched rows of 10,000 cross a lower_threshold of 1 (https://github.com/ottogroup/koality/issues/544)."""
    conn = duckdb.connect()
    if accessor:
        conn.execute(f"ATTACH ':memory:' AS {accessor}")
    p = f"{accessor}." if accessor else ""
    conn.execute(f"CREATE TABLE {p}orders AS SELECT i AS customer_id FROM range(10000) r(i)")  # noqa: S608
    conn.execute(f"CREATE TABLE {p}customers AS SELECT i AS customer_id FROM range(4, 10000) r(i)")  # noqa: S608
    config = Config.model_validate(
        {
            "name": "unrounded",
            "database_setup": "",
            "database_accessor": accessor,
            "defaults": {},
            "check_bundles": [
                {
                    "name": "b",
                    "checks": [
                        {
                            "check_type": "MatchRateCheck",
                            "left_table": "orders",
                            "right_table": "customers",
                            "check_column": "customer_id",
                            "join_columns": ["customer_id"],
                            "lower_threshold": 1,
                        },
                    ],
                },
            ],
        },
    )

    (result,) = CheckExecutor(config, duckdb_client=conn, send_alerts=False).run()

    assert (result["VALUE"], result["RESULT"]) == (0.9996, "FAIL")


@pytest.mark.parametrize("accessor", ["", "src"], ids=["direct", "fetched"])
def test_the_check_column_only_names_the_result(accessor: str) -> None:
    """So it needn't be a column of the left table, fetched or not (https://github.com/ottogroup/koality/issues/870)."""
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    conn.execute("CREATE TABLE src.orders AS SELECT i AS customer_id FROM range(4) r(i)")
    conn.execute("CREATE TABLE src.customers AS SELECT i AS customer_id, 'x' AS name FROM range(3) r(i)")
    if not accessor:
        conn.execute("USE src")
    check = {
        "check_type": "MatchRateCheck",
        "left_table": "orders",
        "right_table": "customers",
        "check_column": "name",
        "join_columns": ["customer_id"],
        "lower_threshold": 0.5,
    }
    config = Config.model_validate(
        {"name": "m", "database_accessor": accessor, "check_bundles": [{"name": "b", "checks": [check]}]},
    )

    (result,) = CheckExecutor(config, duckdb_client=conn, send_alerts=False).run()

    assert (result["METRIC_NAME"], result["VALUE"], result["RESULT"]) == ("name_matchrate", 0.75, "SUCCESS")
