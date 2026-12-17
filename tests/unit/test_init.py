# Copyright (c) 2026 koality maintainers
"""Unit tests for `koality init`'s date column choice and thresholds."""

import duckdb
import pytest

from koality.backends import DuckDBBackend
from koality.exceptions import KoalityError
from koality.init import (
    _check_column,
    _date_columns,
    _percent,
    _thresholds,
    combine_configs,
    default_schema,
    matching_tables,
    same_tables_once,
)

pytestmark = pytest.mark.unit


def _date_column(columns: dict[str, str], date_column: str | None) -> str | None:
    return next(iter(_date_columns(columns, date_column)), None)


def test_the_first_date_column_is_chosen() -> None:
    """Also one whose name needs quoting (https://github.com/ottogroup/koality/issues/565)."""
    columns = {"id": "BIGINT", "Order Date": "DATE", "created_at": "TIMESTAMP WITH TIME ZONE"}

    assert _date_columns(columns, None) == ["Order Date", "created_at"]
    assert _date_column({"id": "BIGINT"}, None) is None


def test_a_date_column_is_found_by_the_sources_name_of_its_type() -> None:
    """A backend's `column_types` may name the types as the source does (e.g. BigQuery's DATETIME), in any case."""
    assert _date_column({"id": "INT64", "created": "DATETIME"}, None) == "created"
    assert _date_column({"id": "integer", "created": "timestamp without time zone"}, None) == "created"
    assert _date_column({"id": "Int64", "day": "date"}, None) == "day"


def test_a_given_date_column_is_matched_case_insensitively() -> None:
    """--date_column names the column as DuckDB would match it, and a missing one is an error."""
    assert _date_column({"Order_Date": "DATE"}, "order_date") == "Order_Date"
    # Also quoted, as init names it in the configuration (https://github.com/ottogroup/koality/issues/565)
    assert _date_column({"Order Date": "DATE", 'say "hi"': "DATE"}, '"order date"') == "Order Date"
    assert _date_column({"Order Date": "DATE"}, "`order date`") == "Order Date"
    assert _date_column({"Order Date": "DATE", 'say "hi"': "DATE"}, '"say ""hi"""') == 'say "hi"'
    with pytest.raises(KoalityError, match=r"""Column '"info"."created"' not found"""):
        _date_column({"created": "DATE"}, '"info"."created"')
    with pytest.raises(KoalityError, match="not found"):
        _date_column({"id": "BIGINT"}, "order_date")


@pytest.mark.parametrize(
    ("name", "check_column"),
    [
        ("order_id", "order_id"),
        ("Order_ID2", "Order_ID2"),
        ("order", "order"),
        ("my col", '"my col"'),
        ("order-id", '"order-id"'),
        ("a.b", '"a.b"'),
        ('say "hi"', '"say ""hi"""'),
        ("1st", '"1st"'),
    ],
)
def test_a_column_whose_name_needs_quoting_is_named_quoted(name: str, check_column: str) -> None:
    """Rather than being left out (https://github.com/ottogroup/koality/issues/565).

    A name like a keyword stays as it is: it's quoted where needed (https://github.com/ottogroup/koality/issues/306).
    """
    assert _check_column(name) == check_column
    assert _date_column({name.upper(): "DATE"}, name) == name.upper()


@pytest.mark.parametrize(
    ("check_type", "value", "expected"),
    [
        ("NullRatioCheck", 0.0, {"upper_threshold": 0.0}),
        ("NullRatioCheck", 0.9, {"upper_threshold": 0.95}),
        ("ValueSetCheck", 1.0, {"lower_threshold": 1.0}),
        ("ValueSetCheck", 0.5, {"lower_threshold": 0.45}),
        ("DuplicateCheck", 0.0, {"upper_threshold": 0.0}),
        ("CountCheck", 1.0, {"lower_threshold": 1}),
        ("CountCheck", 21.0, {"lower_threshold": 10}),
        ("RelCountChangeCheck", 0.0, {"lower_threshold": -0.5, "upper_threshold": 0.5}),
        ("RelCountChangeCheck", -0.45, {"lower_threshold": -0.55, "upper_threshold": 0.5}),
        ("RelCountChangeCheck", 0.5, {"lower_threshold": -0.5, "upper_threshold": 0.6}),
        # Still able to fail (https://github.com/ottogroup/koality/issues/657)
        ("NullRatioCheck", 0.96, {"upper_threshold": 0.99}),
        ("RelCountChangeCheck", -0.6, {"lower_threshold": -0.7, "upper_threshold": 0.5}),
        ("RelCountChangeCheck", 2.0, {"lower_threshold": -0.5, "upper_threshold": 2.1}),
        # Not floored for a float's error: 0.06 - 0.05 is 0.00999...
        ("ValueSetCheck", 0.06, {"lower_threshold": 0.01}),
        # A lower threshold of at least -99%, which still fails; none below that
        ("RelCountChangeCheck", -0.899, {"lower_threshold": -0.99, "upper_threshold": 0.5}),
        ("RelCountChangeCheck", -0.98, {"lower_threshold": -0.99, "upper_threshold": 0.5}),
        ("RelCountChangeCheck", -0.995, {"upper_threshold": 0.5}),
    ],
)
def test_thresholds_include_the_profiled_value(check_type: str, value: float, expected: dict[str, float]) -> None:
    """Each threshold lets the check pass on the value it was set from."""
    thresholds = _thresholds(check_type, value)

    assert thresholds == expected
    assert thresholds.get("lower_threshold", value) <= value <= thresholds.get("upper_threshold", value)


@pytest.mark.parametrize(
    ("check_type", "value"),
    [
        ("NullRatioCheck", 1.0),
        ("NullRatioCheck", 0.995),
        # Not rounded below the value it must pass on
        ("NullRatioCheck", 0.990000000004),
        ("ValueSetCheck", 0.05),
        ("ValueSetCheck", 0.0),
    ],
)
def test_no_thresholds_that_couldnt_fail(check_type: str, value: float) -> None:
    """A NULL ratio of at most 100%, a share of at least 0%: no check proposed.

    https://github.com/ottogroup/koality/issues/657.
    """
    assert _thresholds(check_type, value) is None


def test_a_list_of_timestamps_isnt_a_date_column() -> None:
    """Its MAX can't be cast to DATE (https://github.com/ottogroup/koality/issues/440)."""
    assert _date_columns({"stamps": "TIMESTAMP[]", "day": "DATE", "at": "TIMESTAMP"}, None) == ["day", "at"]


@pytest.mark.parametrize(
    ("value", "text"),
    [(0.0, "0%"), (1.0, "100%"), (0.5, "50%"), (0.9967, "nearly 100%"), (0.004, "nearly 0%")],
)
def test_a_share_isnt_called_all_or_none_if_it_isnt(value: float, text: str) -> None:
    """In the notes of the checks not proposed (https://github.com/ottogroup/koality/issues/657)."""
    assert _percent(value) == text


def test_the_tables_of_duckdbs_database_are_listed_by_schema() -> None:
    """Not a TEMP or internal one; a name that isn't plain quoted (https://github.com/ottogroup/koality/issues/632)."""
    conn = duckdb.connect()
    conn.execute(
        'CREATE SCHEMA sales; CREATE TABLE sales.orders (x INT); CREATE TABLE sales."my table" (x INT); '
        "CREATE TABLE customers (x INT); CREATE TEMP TABLE scratch (x INT); CREATE VIEW v AS SELECT 1",
    )

    assert matching_tables(conn, "", ["*"]) == ["main.customers", 'sales."my table"', "sales.orders"]
    assert matching_tables(conn, "", ["sales.*"], ["sales.my*"]) == ["sales.orders"]
    assert matching_tables(conn, "", ["*.orders", "*customers"]) == ["main.customers", "sales.orders"]


def test_an_attached_databases_tables_are_listed() -> None:
    """Only its own, not those of DuckDB's database; its name in any case, as DuckDB resolves it."""
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS shop; CREATE TABLE shop.orders (x INT); CREATE TABLE customers (x INT)")

    assert DuckDBBackend(conn, "shop", None).tables() == ["main.orders"]
    assert DuckDBBackend(conn, "SHOP", None).tables() == ["main.orders"]


def test_a_table_of_a_schema_named_as_its_database_is_named_with_the_database() -> None:
    """`shop.orders` would name the default schema's (https://github.com/ottogroup/koality/issues/632)."""
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS shop; CREATE SCHEMA shop.shop; CREATE TABLE shop.shop.orders (x INT)")
    conn.execute("CREATE TABLE shop.main.orders (y INT)")
    backend = DuckDBBackend(conn, "shop", None)

    assert backend.tables() == ["main.orders", "shop.shop.orders"]
    assert backend.columns("shop.shop.orders") == ["x"]
    # A pattern is of schema.table, in any case
    assert matching_tables(conn, "shop", ["SHOP.*"]) == ["shop.shop.orders"]
    assert matching_tables(conn, "shop", ["*"], ["shop.ORDERS"]) == ["main.orders"]


def test_a_table_name_ending_in_a_line_break_is_quoted() -> None:
    """Not read as a plain name, whose line break `split_table_name` would drop."""
    conn = duckdb.connect()
    conn.execute('CREATE TABLE "orders\n" (x INT)')

    assert DuckDBBackend(conn, "", None).tables() == ['main."orders\n"']


def test_a_name_that_isnt_a_tables_is_kept_for_profiling_to_fail() -> None:
    """Rather than stopping the others (https://github.com/ottogroup/koality/issues/632)."""
    assert same_tables_once(["sales.", "orders"]) == ["sales.", "orders"]


def test_a_backend_that_cant_list_its_tables_says_so() -> None:
    """E.g. a third party's that reads another way than through DuckDB's catalog."""

    class _Api(DuckDBBackend):
        def query(self, sql: str) -> duckdb.DuckDBPyRelation:
            return super().query(sql)

    with pytest.raises(NotImplementedError, match="_Api can't list its tables: name them with --table"):
        _Api(duckdb.connect(), "db", None).tables(["*"])


def test_a_pattern_with_two_dots_is_also_of_the_tables_database(monkeypatch: pytest.MonkeyPatch) -> None:
    """As BigQuery's of another project (https://github.com/ottogroup/koality/issues/761); one with a dot isn't."""
    tables = ["sales.orders", "my-project.sales.orders", "my-project.sales.tmp"]
    monkeypatch.setattr(DuckDBBackend, "tables", lambda *_: tables)
    conn = duckdb.connect()

    assert matching_tables(conn, "", ["My-Project.sales.*"], ["*.tmp"]) == ["my-project.sales.orders"]
    assert matching_tables(conn, "", ["my-project.*"]) == []
    assert matching_tables(conn, "", ["sales.*"], ["my-project.sales.*"]) == ["sales.orders"]


def test_configs_are_combined_into_a_bundle_each_with_its_date_filter() -> None:
    """Each bundle takes its configuration's defaults, i.e. the date filter."""
    day = {"partition_date": {"column": "d", "value": "2024-01-10", "type": "date"}}
    configs = [
        {
            "name": f"{table}-checks",
            "database_setup": "",
            "database_accessor": "",
            "defaults": defaults,
            "check_bundles": [{"name": table, "defaults": {"table": table}, "checks": [{"check_type": "CountCheck"}]}],
        }
        for table, defaults in (("sales.orders", {"filters": day}), ("archive.orders", {}))
    ]

    combined = combine_configs(configs, "shop-checks")

    assert combined["name"] == "shop-checks"
    assert combined["defaults"] == {}
    assert combined["check_bundles"] == [
        {
            "name": "sales_orders",
            "defaults": {"table": "sales.orders", "filters": day},
            "checks": [{"check_type": "CountCheck"}],
        },
        {"name": "archive_orders", "defaults": {"table": "archive.orders"}, "checks": [{"check_type": "CountCheck"}]},
    ]


def test_a_schema_named_as_an_attached_database_is_named_with_its_database() -> None:
    """`sales.orders` would be ambiguous (https://github.com/ottogroup/koality/issues/632)."""
    conn = duckdb.connect()
    conn.execute("CREATE SCHEMA sales; CREATE TABLE sales.orders (x INT); ATTACH ':memory:' AS sales")

    tables = DuckDBBackend(conn, "", None).tables()

    assert tables == ["memory.sales.orders"]
    assert DuckDBBackend(conn, "", None).columns(tables[0]) == ["x"]


def test_the_default_schema_is_the_databases_types() -> None:
    """DuckDB's main, none for a type whose isn't known."""
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS shop")

    assert default_schema(conn, "") == "main"
    assert default_schema(conn, "SHOP") == "main"
    conn.execute("CREATE SCHEMA shop.sales; USE shop.sales")
    assert default_schema(conn, "") == "sales"
    assert same_tables_once(["orders", "public.orders"], "pg", "public") == ["orders"]
    assert same_tables_once(["orders", "main.orders"], "pg", None) == ["orders", "main.orders"]
