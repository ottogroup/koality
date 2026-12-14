# Copyright (c) 2026 koality maintainers
"""CustomSqlCheck: the value of your own SQL query, on the check's table and filters."""

from typing import Any

import duckdb
import pytest

from koality.executor import CheckExecutor, data_requirements, fetch_query
from koality.explain import explain
from koality.models import Config

pytestmark = pytest.mark.integration

ORDERS = """
CREATE TABLE {p}orders (d DATE, shop VARCHAR, revenue DOUBLE, note VARCHAR);
INSERT INTO {p}orders VALUES
    (DATE '2024-01-10', 'A', -5.0, 'x'),
    (DATE '2024-01-10', 'A', 10.0, 'y'),
    (DATE '2024-01-10', 'A', 20.0, 'z'),
    (DATE '2024-01-10', 'B', -1.0, 'x'),
    (DATE '2024-01-11', 'A', -2.0, 'x');
"""

NEGATIVE_SHARE = "SELECT AVG(IF(revenue < 0, 1, 0)) FROM {table} {where}"


def _config(accessor: str, *checks: dict[str, Any], defaults: dict[str, Any] | None = None) -> Config:
    return Config.model_validate(
        {
            "name": "custom",
            "database_setup": "",
            "database_accessor": accessor,
            "defaults": {
                "table": "orders",
                "filters": {
                    "day": {"column": "d", "value": "2024-01-10", "type": "date"},
                    "shop": {"column": "shop", "value": "A", "type": "identifier"},
                },
                # A check needs a threshold (https://github.com/ottogroup/koality/issues/409); every value here is >= 0
                "lower_threshold": 0,
                **(defaults or {}),
            },
            "check_bundles": [{"name": "b", "checks": list(checks)}],
        },
    )


def _custom(sql: str = NEGATIVE_SHARE, **options: Any) -> dict[str, Any]:  # noqa: ANN401
    return {"check_type": "CustomSqlCheck", "name": "negative_share", "sql": sql, **options}


@pytest.fixture(params=["", "src"], ids=["direct", "fetched"])
def accessor(request: pytest.FixtureRequest) -> str:
    """Run without a database_accessor (the check reads DuckDB), and with one (koality fetches the rows)."""
    return request.param


def _run(accessor: str, *checks: dict[str, Any]) -> list[dict]:
    conn = duckdb.connect()
    if accessor:
        conn.execute(f"ATTACH ':memory:' AS {accessor}")
    conn.execute(ORDERS.format(p=f"{accessor}." if accessor else ""))
    return CheckExecutor(_config(accessor, *checks), duckdb_client=conn, send_alerts=False).run()


@pytest.mark.parametrize("columns", [None, ["revenue"]])
def test_value_of_the_query_on_the_checks_rows(accessor: str, columns: list[str] | None) -> None:
    """`{table}` and `{where}` give the rows of shop A on 2024-01-10: one of three has a negative revenue."""
    (result,) = _run(accessor, _custom(upper_threshold=0.1, **({"columns": columns} if columns else {})))

    assert (result["METRIC_NAME"], result["VALUE"], result["RESULT"]) == (
        "negative_share",
        pytest.approx(1 / 3),
        "FAIL",
    )
    assert (result["IDENTIFIER"], result["COLUMN"]) == ("shop=A", "*")


@pytest.mark.parametrize(
    ("sql", "value"),
    [
        # A trailing semicolon and comment, and braces other than the placeholders
        ("SELECT COUNT(*) FROM {table} {where}; ", 3.0),
        ("SELECT COUNT(*) FROM {table} {where}; -- the day's orders", 3.0),
        ("SELECT COUNT(*) FROM {table} {where} -- the day's orders", 3.0),
        ("SELECT COUNT(*) + {'a': 1}['a'] FROM {table} {where}", 4.0),
        # Own conditions on the filtered rows, and without the filters at all
        ("SELECT COUNT(*) FROM (SELECT * FROM {table} {where}) WHERE note = 'x'", 1.0),
        ("SELECT COUNT(*) FROM {table}", 5.0),
        # A boolean or decimal counts as a number
        ("SELECT bool_or(revenue > 15) FROM {table} {where}", 1.0),
        ("SELECT SUM(revenue)::DECIMAL(10, 2) FROM {table} {where}", 25.0),
    ],
)
def test_sql_forms(sql: str, value: float) -> None:
    """The query is embedded as it is written, with only its placeholders replaced."""
    (result,) = _run("", _custom(sql))

    assert result["VALUE"] == value


@pytest.mark.parametrize(
    ("sql", "error"),
    [
        ("SELECT revenue FROM {table} {where}", "More than one row"),
        ("SELECT 1, 2 FROM {table}", "2 columns"),
        ("SELECT MAX(note) FROM {table} {where}", "Could not convert"),
        ("SELECT MAX(nope) FROM {table}", "nope"),
        # Not a missing table of the check (table_exists): its table has been read
        ("SELECT nofunc(revenue) FROM {table} {where}", "nofunc"),
        ("SELECT COUNT(*) FROM {table} JOIN other USING (d)", "other"),
    ],
)
def test_a_query_that_isnt_one_number_errors(sql: str, error: str) -> None:
    """More than one row or column, text, a misspelled name or another error is the check's error (ERROR)."""
    results = _run("", _custom(sql), {"check_type": "CountCheck", "check_column": "*"})

    assert [result["RESULT"] for result in results] == ["ERROR", "SUCCESS"]
    assert error in results[0]["DIAGNOSTICS"]["error"]


def test_an_empty_result_is_null_and_fails() -> None:
    """A query without a row gives NULL, which no thresholds accept."""
    (result,) = _run("", _custom("SELECT revenue FROM {table} {where} AND revenue > 100", lower_threshold=0))

    assert (result["VALUE"], result["RESULT"]) == (None, "FAIL")


def test_no_rows_for_the_filters_is_missing_data(accessor: str) -> None:
    """As for other checks, a day without rows fails as missing data before the query runs."""
    conn = duckdb.connect()
    if accessor:
        conn.execute(f"ATTACH ':memory:' AS {accessor}")
    conn.execute(ORDERS.format(p=f"{accessor}." if accessor else ""))
    config = _config(accessor, _custom(), defaults={"filters": {"day": {"column": "d", "value": "2024-02-01"}}})

    (result,) = CheckExecutor(config, duckdb_client=conn, send_alerts=False).run()

    assert (result["METRIC_NAME"], result["TABLE"]) == ("data_exists", "orders")


def test_fetches_the_named_columns_or_all() -> None:
    """With an accessor, `columns` and the filters' columns are fetched; without `columns`, all of them."""
    by_columns = explain(_config("src", _custom(columns=["revenue"])))["fetch_queries"][0]["query"]
    all_columns = explain(_config("src", _custom(), {"check_type": "MaxCheck", "check_column": "revenue"}))

    assert "SELECT d, revenue, shop" in by_columns
    assert "SELECT *\n" in all_columns["fetch_queries"][0]["query"]


def test_all_columns_keep_the_flattened_struct_fields() -> None:
    """Next to `*`, a struct field another check reads is still fetched under its flattened name."""
    requirements = {"columns": {"*", "revenue", "info.shop"}, "filters": set()}

    query = fetch_query("orders", requirements, _backend())

    assert "SELECT *, info.shop AS info_shop" in query


def _backend() -> Any:  # noqa: ANN401
    executor = CheckExecutor(_config("", _custom()), duckdb_client=duckdb.connect(), send_alerts=False)
    return executor.backend


def test_validate_finds_a_missing_column_of_columns() -> None:
    """`koality validate --connect` binds the fetch of the `columns`, not of the results' check_column.

    Without a database_accessor, they aren't fetched, but the diagnostics read them: looked up by name
    (https://github.com/ottogroup/koality/issues/650).
    """
    custom = _custom(columns=["revenue", "nope"], check_column="shown_only")
    conn = duckdb.connect()
    conn.execute(ORDERS.format(p=""))
    conn.execute("ATTACH ':memory:' AS src")
    conn.execute(ORDERS.format(p="src."))

    fetched = CheckExecutor(_config("src", custom), duckdb_client=conn, send_alerts=False).find_missing_columns()
    direct = CheckExecutor(_config("", custom), duckdb_client=conn, send_alerts=False).find_missing_columns()

    assert len(fetched) == 1
    assert 'Referenced column "nope" not found' in fetched[0]
    assert direct == ["bundle 'b', check 0 (CustomSqlCheck): column 'nope' not found in table 'orders'"]


def test_check_column_is_only_shown() -> None:
    """A check_column is the results' COLUMN; a default check_column doesn't apply to a CustomSqlCheck."""
    shown = _config("", _custom(check_column="revenue"))
    defaulted = _config(
        "",
        _custom(),
        {"check_type": "MaxCheck"},
        defaults={"check_column": "revenue"},
    )

    assert shown.check_bundles[0].checks[0].check_column == "revenue"
    assert defaulted.check_bundles[0].checks[0].check_column is None


def test_data_requirements_of_a_check_without_columns() -> None:
    """Without `columns`, the check's table is fetched with all its columns."""
    from koality.executor import create_checks  # noqa: PLC0415

    requirements = data_requirements(create_checks(_config("src", _custom())))

    assert "*" in requirements["orders"]["columns"]


@pytest.mark.parametrize("columns", [None, ["info_shop"]], ids=["all", "named"])
def test_column_placeholder_reads_a_struct_field_next_to_a_column_of_its_flattened_name(
    accessor: str,
    columns: list[str] | None,
) -> None:
    """`{column:info.shop}` is the field however it's fetched, not the column `info_shop` (https://github.com/ottogroup/koality/issues/357).

    Fetched, the field is named `info_shop_1`, as the real column has `info_shop`; it's fetched without `columns`
    listing it, also next to all columns.
    """
    conn = duckdb.connect()
    if accessor:
        conn.execute(f"ATTACH ':memory:' AS {accessor}")
    conn.execute(
        f"""
        CREATE TABLE {accessor + "." if accessor else ""}t AS SELECT * FROM (VALUES
            (DATE '2024-01-10', {{'shop': 'A'}}, 'B'),
            (DATE '2024-01-10', {{'shop': 'A'}}, 'B'),
            (DATE '2024-01-10', {{'shop': 'B'}}, 'B')
        ) v(d, info, info_shop)
        """,  # noqa: S608
    )
    sql = "SELECT AVG(IF({column:info.shop} = 'A' AND {column: info_shop } = 'B', 1, 0)) FROM {table} {where}"
    config = Config.model_validate(
        {
            "name": "custom",
            "database_setup": "",
            "database_accessor": accessor,
            "defaults": {
                "table": "t",
                "filters": {"day": {"column": "d", "value": "2024-01-10", "type": "date"}},
                "lower_threshold": 0,
            },
            "check_bundles": [{"name": "b", "checks": [_custom(sql, **({"columns": columns} if columns else {}))]}],
        },
    )

    (result,) = CheckExecutor(config, duckdb_client=conn, send_alerts=False).run()

    assert result["VALUE"] == pytest.approx(2 / 3)


def test_validate_finds_a_missing_column_of_a_placeholder() -> None:
    """`koality validate --connect` binds the query, with its `{column:...}`."""
    conn = duckdb.connect()
    conn.execute(ORDERS.format(p=""))
    config = _config("", _custom("SELECT MAX({column:nope}) FROM {table} {where}"))

    problems = CheckExecutor(config, duckdb_client=conn, send_alerts=False).find_missing_columns()

    assert len(problems) == 1
    assert 'Referenced column "nope" not found' in problems[0]
