# Copyright (c) 2026 koality maintainers
"""Integration test for underscore aliasing of nested column names."""

from typing import Any

import duckdb
import pytest

from koality.checks import MatchRateCheck, NullRatioCheck
from koality.executor import CheckExecutor
from koality.explain import explain
from koality.models import Config

pytestmark = pytest.mark.integration


def test_underscore_aliasing_with_struct_columns() -> None:
    """Test that nested/struct columns are aliased with underscores when loaded into cache.

    This test verifies the complete flow:
    1. Data with struct columns (value.shopId, value.productId) gets loaded
    2. Columns are aliased as value_shopId, value_productId in DuckDB
    3. Checks reference dotted notation (value.shopId) in config
    4. Check queries automatically convert to underscore notation (value_shopId)
    """
    conn = duckdb.connect(":memory:")

    # Create source table with actual STRUCT columns
    conn.execute("""
        CREATE TABLE source_data (
            BQ_PARTITIONTIME DATE,
            value STRUCT(shopId VARCHAR, productId VARCHAR, price DOUBLE)
        )
    """)

    conn.execute("""
        INSERT INTO source_data VALUES
        ('2023-01-01', {'shopId': 'EC1705', 'productId': 'PROD-001', 'price': 19.99}),
        ('2023-01-01', {'shopId': 'EC1705', 'productId': 'PROD-002', 'price': 29.99}),
        ('2023-01-01', {'shopId': 'EC1705', 'productId': NULL, 'price': 39.99}),
        ('2023-01-01', {'shopId': 'EC1706', 'productId': 'PROD-004', 'price': 49.99})
    """)

    # Simulate data loading with flattening (as executor would do)
    # This creates table with underscore-aliased column names
    conn.execute("""
        CREATE TABLE loaded_data AS
        SELECT
            BQ_PARTITIONTIME,
            value.shopId AS value_shopId,
            value.productId AS value_productId,
            value.price AS value_price
        FROM source_data
    """)

    # Create check using dotted notation (as in config) AND non-empty database_accessor
    check = NullRatioCheck(
        database_accessor="bigquery.project.dataset",  # Non-empty to trigger underscore conversion
        database_provider=None,
        table="loaded_data",
        check_column="value.productId",  # Config uses dotted notation
        filters={
            "partition_date": {"column": "BQ_PARTITIONTIME", "value": "2023-01-01", "type": "date"},
            "shop_id": {"column": "value.shopId", "value": "EC1705", "type": "identifier"},  # Filter also uses dotted
        },
    )

    # Where the executor stages the fetched rows: a check with an accessor reads only them
    check.staging_catalog = "memory"
    result = check(conn)
    # 1 NULL out of 3 rows (EC1705 only) = 0.333
    assert abs(result["VALUE"] - 0.333) < 0.01


def test_underscore_aliasing_matchrate_with_mixed_columns() -> None:
    """Test MatchRateCheck with mix of regular and underscore-aliased columns.

    This tests a realistic scenario where:
    - Left table has regular flat columns
    - Right table has underscore-aliased struct columns
    - Config references right table columns with dots
    """
    conn = duckdb.connect(":memory:")

    # Left table: regular flat columns (simulating already-processed data)
    conn.execute("""
        CREATE TABLE orders (
            order_date DATE,
            shop_id VARCHAR,
            product_id VARCHAR
        )
    """)

    conn.execute("""
        INSERT INTO orders VALUES
        ('2023-01-01', 'EC1705', 'PROD-001'),
        ('2023-01-01', 'EC1705', 'PROD-002'),
        ('2023-01-01', 'EC1705', 'PROD-003'),
        ('2023-01-01', 'EC1705', 'PROD-999')
    """)

    # Right table: underscore-aliased struct columns (simulating loaded BigQuery data)
    conn.execute("""
        CREATE TABLE products (
            date DATE,
            value_shopId VARCHAR,
            value_productId VARCHAR,
            value_inStock BOOLEAN
        )
    """)

    conn.execute("""
        INSERT INTO products VALUES
        ('2023-01-01', 'EC1705', 'PROD-001', TRUE),
        ('2023-01-01', 'EC1705', 'PROD-002', TRUE),
        ('2023-01-01', 'EC1705', 'PROD-003', FALSE)
    """)

    # Create MatchRateCheck with dotted notation for right table AND non-empty database_accessor
    check = MatchRateCheck(
        database_accessor="bigquery.project.dataset",  # Non-empty to trigger underscore conversion
        database_provider=None,
        left_table="orders",
        right_table="products",
        join_columns_left=["order_date", "shop_id", "product_id"],
        join_columns_right=["date", "value.shopId", "value.productId"],  # Dotted notation
        check_column="product_id",
        filters_left={
            "date": {"column": "order_date", "value": "2023-01-01", "type": "date"},
            "shop": {"column": "shop_id", "value": "EC1705", "type": "identifier"},
        },
        filters_right={
            "date": {"column": "date", "value": "2023-01-01", "type": "date"},
            "shop": {"column": "value.shopId", "value": "EC1705", "type": "identifier"},  # Dotted in filter
        },
    )

    # Where the executor stages the fetched rows: a check with an accessor reads only them
    check.staging_catalog = "memory"
    result = check(conn)
    # 3 out of 4 products found (PROD-999 missing)
    assert result["VALUE"] == 0.75


def test_underscore_aliasing_matchrate_with_dotted_left_columns() -> None:
    """Test MatchRateCheck when BOTH left and right columns have dotted names.

    This tests the scenario from the user's config where left table also has
    struct columns (like orderLine.skuId) that get flattened to orderLine_skuId.
    """
    conn = duckdb.connect(":memory:")

    # Left table with underscore-aliased columns
    conn.execute("""
        CREATE TABLE purchases (
            BQ_PARTITIONTIME DATE,
            shopId VARCHAR,
            orderLine_skuId VARCHAR
        )
    """)

    conn.execute("""
        INSERT INTO purchases VALUES
        ('2023-01-01', 'EC1701', 'SKU-001'),
        ('2023-01-01', 'EC1701', 'SKU-002'),
        ('2023-01-01', 'EC1701', 'SKU-003'),
        ('2023-01-01', 'EC1701', 'SKU-999')
    """)

    # Right table with underscore-aliased columns
    conn.execute("""
        CREATE TABLE skufeed (
            BQ_PARTITIONTIME DATE,
            value_shopId VARCHAR,
            value_clickstreamskuId VARCHAR
        )
    """)

    conn.execute("""
        INSERT INTO skufeed VALUES
        ('2023-01-01', 'EC1701', 'SKU-001'),
        ('2023-01-01', 'EC1701', 'SKU-002'),
        ('2023-01-01', 'EC1701', 'SKU-003')
    """)

    # Create MatchRateCheck with dotted notation in BOTH left and right columns
    check = MatchRateCheck(
        database_accessor="bigquery.project.dataset",
        database_provider=None,
        left_table="purchases",
        right_table="skufeed",
        join_columns_left=["BQ_PARTITIONTIME", "shopId", "orderLine.skuId"],  # Left has dot!
        join_columns_right=["BQ_PARTITIONTIME", "value.shopId", "value.clickstreamskuId"],
        check_column="orderLine.skuId",
        filters_left={
            "date": {"column": "BQ_PARTITIONTIME", "value": "2023-01-01", "type": "date"},
            "shop": {"column": "shopId", "value": "EC1701", "type": "identifier"},
        },
        filters_right={
            "date": {"column": "BQ_PARTITIONTIME", "value": "2023-01-01", "type": "date"},
            "shop": {"column": "value.shopId", "value": "EC1701", "type": "identifier"},
        },
    )

    # Where the executor stages the fetched rows: a check with an accessor reads only them
    check.staging_catalog = "memory"
    result = check(conn)
    # 3 out of 4 SKUs found (SKU-999 not in skufeed)
    assert result["VALUE"] == 0.75


def test_underscore_aliasing_with_multiple_nesting_levels() -> None:
    """Test underscore aliasing with deeply nested column names.

    Verifies that multi-level nesting like 'data.value.shopId' becomes 'data_value_shopId'.
    """
    conn = duckdb.connect(":memory:")

    # Create table with multi-level underscore-aliased columns
    conn.execute("""
        CREATE TABLE nested_data (
            date DATE,
            data_value_shopId VARCHAR,
            data_value_price DOUBLE,
            data_meta_source VARCHAR
        )
    """)

    conn.execute("""
        INSERT INTO nested_data VALUES
        ('2023-01-01', 'EC1705', 19.99, 'API'),
        ('2023-01-01', 'EC1705', NULL, 'API'),
        ('2023-01-01', 'EC1706', 29.99, 'MANUAL')
    """)

    # Check using multi-level dotted notation AND non-empty database_accessor
    check = NullRatioCheck(
        database_accessor="bigquery.project.dataset",  # Non-empty to trigger underscore conversion
        database_provider=None,
        table="nested_data",
        check_column="data.value.price",  # Three-level nesting
        filters={
            "date": {"column": "date", "value": "2023-01-01", "type": "date"},
            "shop": {"column": "data.value.shopId", "value": "EC1705", "type": "identifier"},  # Multi-level in filter
        },
    )

    # Where the executor stages the fetched rows: a check with an accessor reads only them
    check.staging_catalog = "memory"
    result = check(conn)
    # 1 NULL out of 2 rows (EC1705 only)
    assert result["VALUE"] == 0.5


@pytest.mark.parametrize("accessor", ["", "src"], ids=["direct", "fetched"])
@pytest.mark.parametrize(
    ("check", "name", "value"),
    [
        # Shop S1's 1 distinct value on the day against 2 on the day before
        ({"check_type": "RelCountChangeCheck", "check_column": "c", "rolling_days": 1}, "c_count_change", -0.5),
        # The day's 100 against the 3 days before (1 to 4): an outlier
        (
            {
                "check_type": "IqrOutlierCheck",
                "check_column": "x",
                "interval_days": 3,
                "how": "both",
                "iqr_factor": 1.5,
                "min_history": 1,
            },
            "x_outlier_iqr_both_1_5",
            100,
        ),
        # 'a' in 4 of the 7 rows of the window
        (
            {"check_type": "RollingValuesInSetCheck", "check_column": "c", "value_set": ["a"], "rolling_days": 3},
            "c_rolling_values_in_set_ratio",
            4 / 7,
        ),
    ],
    ids=["RelCountChangeCheck", "IqrOutlierCheck", "RollingValuesInSetCheck"],
)
def test_a_struct_fields_date_and_identifier_columns(accessor: str, check: dict, name: str, value: float) -> None:
    """The checks reading the days before read a struct field date (and identifier) column, also when fetched.

    Fetched, the executor flattens its fields (https://github.com/ottogroup/koality/issues/229).
    """
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    conn.execute(
        """
        CREATE TABLE events AS
            SELECT {'d': DATE '2024-01-07' + CAST(day AS INTEGER), 'shop': 'S1'} AS meta, v.c, v.x
            FROM range(3) t(day), (VALUES ('a', 1.0), ('b', 4.0)) v(c, x)
            UNION ALL SELECT {'d': DATE '2024-01-10', 'shop': 'S1'}, 'a', 100.0
            UNION ALL SELECT {'d': DATE '2024-01-10', 'shop': 'S2'}, 'b', 7.0
        """,
    )
    if accessor:
        conn.execute("CREATE TABLE src.events AS FROM events; DROP TABLE events")
    config = Config.model_validate(
        {
            "name": "struct-date",
            "database_setup": "",
            "database_accessor": accessor,
            "defaults": {
                "table": "events",
                "filters": {
                    "day": {"column": "meta.d", "value": "2024-01-10", "type": "date"},
                    "shop": {"column": "meta.shop", "value": "S1", "type": "identifier"},
                },
            },
            "check_bundles": [{"name": "b", "checks": [{**check, "monitor_only": True}]}],
        },
    )
    executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)

    (result,) = executor.run()

    assert not executor.check_errored, executor.result_dicts
    assert (result["METRIC_NAME"], result["VALUE"]) == (name, pytest.approx(value))


@pytest.mark.parametrize("accessor", ["", "src"], ids=["direct", "fetched"])
def test_iqr_outlier_of_a_struct_field(accessor: str) -> None:
    """IqrOutlierCheck reads a struct field check column, also in DuckDB itself (not only flattened when fetched)."""
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    conn.execute(
        "CREATE TABLE events AS SELECT DATE '2024-01-07' + CAST(i AS INTEGER) AS d, {'x': i} AS m FROM range(4) r(i)",
    )
    if accessor:
        conn.execute("CREATE TABLE src.events AS FROM events; DROP TABLE events")
    check = {
        "check_type": "IqrOutlierCheck",
        "check_column": "m.x",
        "interval_days": 3,
        "how": "both",
        "iqr_factor": 1.5,
        "min_history": 1,
    }
    config = Config.model_validate(
        {
            "name": "struct-value",
            "database_setup": "",
            "database_accessor": accessor,
            "defaults": {"table": "events", "filters": {"day": {"column": "d", "value": "2024-01-10", "type": "date"}}},
            "check_bundles": [{"name": "b", "checks": [check]}],
        },
    )
    executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)

    (result,) = executor.run()

    # The day's 3 against 0 to 2: within 1.5 interquartile ranges
    assert (result["METRIC_NAME"], result["VALUE"], result["RESULT"]) == ("x_outlier_iqr_both_1_5", 3, "SUCCESS")


@pytest.mark.parametrize(
    "column",
    ['"meta".shop', "koality_value", "shop_code"],
    ids=["quoted struct", "named as the query's own", "naming only"],
)
def test_iqr_outlier_filters_on_any_column(column: str) -> None:
    """IqrOutlierCheck filters its rows once, before the IQR, on any column.

    Also on a quoted struct field and on a column named like its query's own (`koality_value`); a naming-only
    identifier filter's column isn't read.
    """
    conn = duckdb.connect()
    conn.execute(
        """
        CREATE TABLE events AS SELECT DATE '2024-01-07' + CAST(i AS INTEGER) AS d, {'shop': 'S1'} AS meta,
            'S1' AS koality_value, CAST(i AS DOUBLE) AS x FROM range(4) r(i)
        """,
    )
    value = "*" if column == "shop_code" else "S1"
    filters = {
        "day": {"column": "d", "value": "2024-01-10", "type": "date"},
        "shop": {"column": column, "value": value, "type": "identifier"},
    }
    check = {
        "check_type": "IqrOutlierCheck",
        "check_column": "x",
        "interval_days": 3,
        "how": "both",
        "iqr_factor": 1.5,
        "min_history": 1,
    }
    config = Config.model_validate(
        {
            "name": "iqr-filters",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {"table": "events", "filters": filters},
            "check_bundles": [{"name": "b", "checks": [check]}],
        },
    )
    executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)

    (result,) = executor.run()

    assert not executor.check_errored, executor.result_dicts
    assert (result["VALUE"], result["RESULT"]) == (3, "SUCCESS")


QUOTED = {
    "day": {"column": '"meta".d', "value": "2024-01-10", "type": "date"},
    "shop": {"column": '"meta".shop', "value": "S1", "type": "identifier"},
}


@pytest.mark.parametrize("accessor", ["", "src"], ids=["direct", "fetched"])
@pytest.mark.parametrize(
    ("check", "name", "value"),
    [
        ({"check_type": "CountCheck", "check_column": "*"}, "row_count", 2),
        ({"check_type": "NullRatioCheck", "check_column": '"meta".x'}, "x_null_ratio", 0.5),
        # A quoted last part: the metric name without its quotes (https://github.com/ottogroup/koality/issues/294)
        ({"check_type": "NullRatioCheck", "check_column": 'meta."x"'}, "x_null_ratio", 0.5),
        ({"check_type": "DuplicateCheck", "check_columns": ['"meta".shop', "c"]}, "shop_c_duplicates", 1),
        ({"check_type": "RelCountChangeCheck", "check_column": "c", "rolling_days": 1}, "c_count_change", 0),
    ],
    ids=["CountCheck", "NullRatioCheck", "NullRatioCheck-quoted-field", "DuplicateCheck", "RelCountChangeCheck"],
)
def test_quoted_struct_fields(accessor: str, check: dict, name: str, value: float) -> None:
    """Quoted struct fields (`"meta".d`) are read in DuckDB itself, and fetched as a quoted flat name (`"meta_d"`).

    Fetched, `"meta".d` was `"meta"_d`, which isn't SQL (https://github.com/ottogroup/koality/issues/291).
    """
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    conn.execute(
        """
        CREATE TABLE events AS SELECT * FROM (VALUES
            ({'d': DATE '2024-01-09', 'shop': 'S1', 'x': 1}, 'a'),
            ({'d': DATE '2024-01-10', 'shop': 'S1', 'x': 1}, 'a'),
            ({'d': DATE '2024-01-10', 'shop': 'S1', 'x': NULL}, 'a'),
            ({'d': DATE '2024-01-10', 'shop': 'S2', 'x': 1}, 'b')
        ) v(meta, c);
        """,
    )
    if accessor:
        conn.execute("CREATE TABLE src.events AS FROM events; DROP TABLE events")
    config = Config.model_validate(
        {
            "name": "quoted-struct",
            "database_setup": "",
            "database_accessor": accessor,
            "defaults": {"table": "events", "filters": QUOTED},
            "check_bundles": [{"name": "b", "checks": [{**check, "monitor_only": True}]}],
        },
    )
    executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)

    (result,) = executor.run()

    assert not executor.check_errored, executor.result_dicts
    assert (result["METRIC_NAME"], result["VALUE"]) == (name, pytest.approx(value))


@pytest.mark.parametrize("accessor", ["", "src"], ids=["direct", "fetched"])
@pytest.mark.parametrize(
    ("day", "shop", "column"),
    [
        ("`meta`.d", "`meta`.shop", "`meta`.x"),
        ('"meta" . d', "meta . shop", "meta . x"),
    ],
    ids=["backticks", "spaces around dots"],
)
def test_struct_fields_in_backticks_or_with_spaces_around_dots(accessor: str, day: str, shop: str, column: str) -> None:
    """DuckDB reads `` `meta`.x `` and `meta . x`, and so does koality, also fetched under a flat name.

    Fetched, they were `` `meta`_x `` and `meta _ x`, which aren't names (https://github.com/ottogroup/koality/issues/296).
    """
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    conn.execute(
        """
        CREATE TABLE events AS SELECT * FROM (VALUES
            ({'d': DATE '2024-01-10', 'shop': 'S1', 'x': 1}),
            ({'d': DATE '2024-01-10', 'shop': 'S1', 'x': NULL}),
            ({'d': DATE '2024-01-10', 'shop': 'S2', 'x': NULL})
        ) v(meta);
        """,
    )
    if accessor:
        conn.execute("CREATE TABLE src.events AS FROM events; DROP TABLE events")
    filters = {
        "day": {"column": day, "value": "2024-01-10", "type": "date"},
        "shop": {"column": shop, "value": "S1", "type": "identifier"},
    }
    config = Config.model_validate(
        {
            "name": "struct-names",
            "database_setup": "",
            "database_accessor": accessor,
            "defaults": {"table": "events", "filters": filters},
            "check_bundles": [
                {
                    "name": "b",
                    "checks": [{"check_type": "NullRatioCheck", "check_column": column, "upper_threshold": 0.5}],
                },
            ],
        },
    )
    executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)

    (result,) = executor.run()

    assert not executor.check_errored, executor.result_dicts
    assert (result["METRIC_NAME"], result["VALUE"]) == ("x_null_ratio", 0.5)


def test_match_rate_on_a_quoted_struct_field_when_fetched() -> None:
    """MatchRateCheck joins on a quoted struct field fetched from both tables as a quoted flat name."""
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    conn.execute(
        """
        CREATE TABLE src.events AS SELECT {'d': DATE '2024-01-10', 'shop': 'S1'} AS meta;
        CREATE TABLE src.shops AS SELECT {'shop': 'S1'} AS meta
        """,
    )
    check = {
        "check_type": "MatchRateCheck",
        "left_table": "events",
        "right_table": "shops",
        "check_column": '"meta".shop',
        "join_columns": ['"meta".shop'],
        "filters_left": QUOTED,
        "lower_threshold": 1,
    }
    config = Config.model_validate(
        {
            "name": "quoted-struct",
            "database_setup": "",
            "database_accessor": "src",
            "defaults": {},
            "check_bundles": [{"name": "b", "checks": [check]}],
        },
    )
    executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)

    (result,) = executor.run()

    assert (result["METRIC_NAME"], result["VALUE"], result["RESULT"]) == ("shop_matchrate", 1, "SUCCESS")


def test_two_spellings_of_a_quoted_struct_field_when_fetched() -> None:
    """Two spellings of a field (`"meta".x`, `meta."x"`) flatten alike; the second is fetched under a quoted name."""
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    conn.execute("CREATE TABLE src.events AS SELECT {'d': DATE '2024-01-10', 'x': 1} AS meta")
    check = {
        "check_type": "NullRatioCheck",
        "check_column": '"meta".x',
        "filters": {"x": {"column": 'meta."x"', "value": 1}},
        "monitor_only": True,
    }
    config = Config.model_validate(
        {
            "name": "quoted-struct",
            "database_setup": "",
            "database_accessor": "src",
            "defaults": {"table": "events", "filters": {"day": QUOTED["day"]}},
            "check_bundles": [{"name": "b", "checks": [check]}],
        },
    )
    executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)

    (result,) = executor.run()

    assert not executor.check_errored, executor.result_dicts
    assert (result["METRIC_NAME"], result["VALUE"]) == ("x_null_ratio", 0)


@pytest.mark.parametrize("accessor", ["", "src"], ids=["direct", "fetched"])
@pytest.mark.parametrize("column", ["meta.shop", '"meta".shop', 'meta."shop"', '"my.shop"'])
def test_match_rate_joins_on_struct_fields_and_quoted_names(accessor: str, column: str) -> None:
    """MatchRateCheck joins on a struct field or quoted name of both tables, also in DuckDB itself.

    The left table's by its name, the right table's under a fixed one (https://github.com/ottogroup/koality/issues/293).
    """
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    conn.execute(
        """
        CREATE TABLE events AS SELECT * FROM (VALUES
            ({'shop': 'S1'}, 'S1', DATE '2024-01-10'),
            ({'shop': 'S2'}, 'S2', DATE '2024-01-10')
        ) v(meta, "my.shop", d);
        CREATE TABLE shops AS SELECT {'shop': 'S1'} AS meta, 'S1' AS "my.shop"
        """,
    )
    if accessor:
        conn.execute("CREATE TABLE src.events AS FROM events; CREATE TABLE src.shops AS FROM shops")
        conn.execute("DROP TABLE events; DROP TABLE shops")
    check = {
        "check_type": "MatchRateCheck",
        "left_table": "events",
        "right_table": "shops",
        "check_column": column,
        "join_columns": [column],
        "filters_left": {"day": {"column": "d", "value": "2024-01-10", "type": "date"}},
        "monitor_only": True,
    }
    config = Config.model_validate(
        {
            "name": "match-rate",
            "database_setup": "",
            "database_accessor": accessor,
            "defaults": {},
            "check_bundles": [{"name": "b", "checks": [check]}],
        },
    )
    executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)

    (result,) = executor.run()

    assert not executor.check_errored, executor.result_dicts
    assert result["VALUE"] == 0.5


@pytest.mark.parametrize(
    "extra",
    [
        pytest.param([], id="the checks' columns"),
        # All columns fetched (SELECT *): the real info_shop comes with them, as fetch_query looks up
        pytest.param(
            [
                {
                    "check_type": "CustomSqlCheck",
                    "name": "rows",
                    "sql": "SELECT COUNT(*) FROM {table}",
                    "lower_threshold": 1,
                },
            ],
            id="all",
        ),
    ],
)
def test_fetched_columns_of_the_same_flattened_name_are_read_apart(extra: list[dict]) -> None:
    """A struct field fetched flattened doesn't take another column's name: each check reads its own.

    `info.shop` and a column `info_shop`, `a.b_c` and `a_b.c`: a check read the other's values
    (https://github.com/ottogroup/koality/issues/225, https://github.com/ottogroup/koality/issues/295).
    """
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    conn.execute(
        """
        CREATE TABLE src.t AS SELECT * FROM (VALUES
            (DATE '2024-01-10', {'shop': NULL}, 'S1', {'b_c': 1}, {'c': NULL}),
            (DATE '2024-01-10', {'shop': NULL}, NULL, {'b_c': 1}, {'c': NULL}),
            (DATE '2024-01-10', {'shop': NULL}, 'S3', {'b_c': NULL}, {'c': NULL}),
            (DATE '2024-01-10', {'shop': 'S4'}, 'S4', {'b_c': 1}, {'c': NULL})
        ) v(d, info, info_shop, a, a_b)
        """,
    )
    checks = [
        {"check_type": "NullRatioCheck", "check_column": column, "metric_name": f"m{index}", "monitor_only": True}
        for index, column in enumerate(["info.shop", "info_shop", "a.b_c", "a_b.c", '"info".shop'])
    ]
    config = Config.model_validate(
        {
            "name": "flattened",
            "database_setup": "",
            "database_accessor": "src",
            "defaults": {"table": "t", "filters": {"day": {"column": "d", "value": "2024-01-10", "type": "date"}}},
            "check_bundles": [{"name": "b", "checks": [*checks, *extra]}],
        },
    )
    executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)

    results = executor.run()

    assert not executor.check_errored, executor.result_dicts
    assert [result["VALUE"] for result in results[:5]] == [0.75, 0.25, 0.25, 1.0, 0.75]


def test_explain_reads_a_struct_field_under_the_name_it_is_fetched_under() -> None:
    """Explain shows the check reading the name its fetch query gives a renamed struct field, as a run does.

    https://github.com/ottogroup/koality/issues/225
    """
    config = Config.model_validate(
        {
            "name": "flattened",
            "database_setup": "",
            "database_accessor": "src",
            "defaults": {"table": "t"},
            "check_bundles": [
                {
                    "name": "b",
                    "checks": [
                        {
                            "check_type": "NullRatioCheck",
                            "check_column": column,
                            "metric_name": f"m{index}",
                            "upper_threshold": 0.1,
                        }
                        for index, column in enumerate(["info.shop", "info_shop"])
                    ],
                },
            ],
        },
    )

    explanation = explain(config)

    [fetch] = explanation["fetch_queries"]
    assert "info.shop AS info_shop_1" in fetch["query"]
    assert "info_shop_1" in explanation["checks"][0]["query"]
    assert "info_shop_1" not in explanation["checks"][1]["query"]


def test_null_ratio_diagnostics_name_a_struct_field_identifier_as_configured() -> None:
    """Named `info.shop`, not `info_shop`, which may be another column's name (https://github.com/ottogroup/koality/issues/358).

    The rows are grouped by the field, fetched as `info_shop_1` next to a real column `info_shop`.
    """
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    conn.execute(
        """
        CREATE TABLE src.t AS SELECT * FROM (VALUES
            (DATE '2024-01-10', {'shop': 'A'}, 'X', NULL),
            (DATE '2024-01-10', {'shop': 'A'}, 'Y', 1),
            (DATE '2024-01-10', {'shop': 'B'}, 'X', NULL)
        ) v(d, info, info_shop, x)
        """,
    )
    filters = {
        "day": {"column": "d", "value": "2024-01-10", "type": "date"},
        "shop": {"column": "info.shop", "value": "*", "type": "identifier"},
    }
    checks = [
        {"check_type": "NullRatioCheck", "check_column": "x", "upper_threshold": 0},
        # Reads the real column, so it's fetched too
        {"check_type": "NullRatioCheck", "check_column": "info_shop", "monitor_only": True},
    ]
    config = Config.model_validate(
        {
            "name": "diagnostics",
            "database_setup": "",
            "database_accessor": "src",
            "defaults": {"table": "t", "filters": filters},
            "check_bundles": [{"name": "b", "checks": checks}],
        },
    )

    result, _ = CheckExecutor(config, duckdb_client=conn, send_alerts=False).run()

    assert result["DIAGNOSTICS"] == {
        "description": "NULL rows per info.shop",
        "rows": [{"value": "A", "count": 1}, {"value": "B", "count": 1}],
    }


@pytest.mark.parametrize("accessor", ["src", ""])
@pytest.mark.parametrize("expression", ["abs(info.amount)", "info.amount::INT", '"my.amount"::INT'])
def test_an_expression_of_a_struct_field_isnt_one_of_a_column_of_its_flattened_name(
    accessor: str,
    expression: str,
) -> None:
    """As without a database_accessor, also in a filter (https://github.com/ottogroup/koality/issues/829)."""
    conn = duckdb.connect()
    table = "src.t" if accessor else "t"
    conn.execute(
        f"ATTACH ':memory:' AS src; CREATE TABLE {table} AS "  # noqa: S608
        "SELECT {'amount': i} AS info, i * 1000 AS info_amount, i AS \"my.amount\" FROM range(1, 4) r(i)",
    )
    sql = "SELECT SUM({column:expression}) FROM {table}".replace("expression", expression)
    low = {"low": {"column": expression, "operator": "<", "value": 3}}
    checks: list[dict[str, Any]] = [
        {"check_type": "SumCheck", "check_column": expression, "metric_name": "check_column"},
        {"check_type": "CustomSqlCheck", "name": "sql", "sql": sql},
        {"check_type": "CountCheck", "check_column": "*", "filters": low},
        # Reads the real column, so it's fetched too
        {"check_type": "SumCheck", "check_column": "info_amount"},
    ]
    config = Config.model_validate(
        {
            "name": "expressions",
            "database_setup": "",
            "database_accessor": accessor,
            "defaults": {"table": "t", "monitor_only": True},
            "check_bundles": [{"name": "b", "checks": checks}],
        },
    )

    results = CheckExecutor(config, duckdb_client=conn, send_alerts=False).run()

    assert [result["VALUE"] for result in results] == [6, 6, 2, 6000]
