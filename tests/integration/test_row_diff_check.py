# Copyright (c) 2026 koality maintainers
"""RowDiffCheck: the share of keys whose rows differ between two tables (https://github.com/ottogroup/koality/issues/454)."""

import json
from typing import Any

import duckdb
import pytest

from koality.backends import duckdb_catalog
from koality.exceptions import DatabaseError
from koality.executor import CheckExecutor
from koality.explain import explain
from koality.models import Config

pytestmark = pytest.mark.integration

# Order 1 is equal, 2 differs in status, 3 in amount (a NULL against a value), 4 is NULL in both (equal); 5 is only
# in staging, 6 only in the mart; a NULL key is in both, matching neither; order 9 is of another day
TABLES = """
CREATE TABLE {p}staging AS SELECT * FROM (VALUES
    (DATE '2024-01-10', 1, 'open', 10.0),
    (DATE '2024-01-10', 2, 'open', 20.0),
    (DATE '2024-01-10', 3, 'paid', NULL),
    (DATE '2024-01-10', 4, NULL, NULL),
    (DATE '2024-01-10', 5, 'open', 50.0),
    (DATE '2024-01-10', NULL, 'open', 1.0),
    (DATE '2024-01-09', 9, 'open', 9.0)
) v(d, order_id, status, amount);
CREATE TABLE {p}mart AS SELECT * FROM (VALUES
    (DATE '2024-01-10', 1, 'open', 10.0),
    (DATE '2024-01-10', 2, 'paid', 20.0),
    (DATE '2024-01-10', 3, 'paid', 30.0),
    (DATE '2024-01-10', 4, NULL, NULL),
    (DATE '2024-01-10', 6, 'open', 60.0),
    (DATE '2024-01-10', NULL, 'open', 1.0),
    (DATE '2024-01-09', 9, 'lost', 0.0)
) v(day, order_id, status, amount);
"""


@pytest.fixture(params=["", "src"], ids=["direct", "fetched"])
def accessor(request: pytest.FixtureRequest) -> str:
    """Run without a database_accessor (the check reads DuckDB), and with one (koality fetches the rows)."""
    return request.param


def _check(**options: Any) -> dict[str, Any]:  # noqa: ANN401
    return {
        "check_type": "RowDiffCheck",
        "left_table": "staging",
        "right_table": "mart",
        "join_columns": ["order_id"],
        "compare_columns": ["amount"],
        "filters_left": {"day": {"column": "d", "value": "2024-01-10", "type": "date"}},
        "filters_right": {"day": {"column": "day", "value": "2024-01-10", "type": "date"}},
        "upper_threshold": 0,
        **options,
    }


def _config(accessor: str, *checks: dict[str, Any], **defaults: Any) -> Config:  # noqa: ANN401
    return Config.model_validate(
        {
            "name": "row_diff",
            "database_setup": "",
            "database_accessor": accessor,
            "defaults": defaults,
            "check_bundles": [{"name": "b", "checks": list(checks)}],
        },
    )


def _executor(accessor: str, *checks: dict[str, Any], tables: str = TABLES, **defaults: Any) -> CheckExecutor:  # noqa: ANN401
    conn = duckdb.connect()
    if accessor:
        conn.execute(f"ATTACH ':memory:' AS {accessor}")
    conn.execute(tables.format(p=f"{accessor}." if accessor else ""))
    return CheckExecutor(_config(accessor, *checks, **defaults), duckdb_client=conn, send_alerts=False)


@pytest.mark.parametrize(
    ("options", "value"),
    [
        # Of the keys in both, 1 to 4, only 3 differs in amount: a NULL equals a NULL (4), not a value (3)
        ({}, 1 / 4),
        # 2 differs in status too
        ({"compare_columns": ["amount", "status"]}, 2 / 4),
        # Of 1 to 6 and the two rows of a NULL key, which match none and are keys of their own: 3, 5, 6 and those
        ({"count_missing": True}, 5 / 8),
    ],
    ids=["amount", "two_columns", "count_missing"],
)
def test_the_share_of_differing_keys(accessor: str, options: dict[str, Any], value: float) -> None:
    """The keys of the day's rows (each table's own date filter) whose compared columns differ, NULL-safe."""
    (result,) = _executor(accessor, _check(**options)).run()

    assert result["VALUE"] == pytest.approx(value)
    assert result["RESULT"] == "FAIL"
    assert (result["METRIC_NAME"], result["TABLE"], result["DATE"]) == (
        "row_diff_ratio",
        "staging_VS_mart",
        "2024-01-10",
    )


def test_a_failed_check_lists_the_differing_keys_and_columns(accessor: str) -> None:
    """Each failing key, NULL first, with the columns that differ or the table it's only in.

    A NULL key matches none: each of its rows is a key of its own, in only one table.
    """
    check = _check(compare_columns=["amount", "status"], count_missing=True)

    (result,) = _executor(accessor, check).run()

    assert result["DIAGNOSTICS"]["rows"] == [
        {"order_id": None, "differences": "only in the right table"},
        {"order_id": None, "differences": "only in the left table"},
        {"order_id": 2, "differences": "status"},
        {"order_id": 3, "differences": "amount"},
        {"order_id": 5, "differences": "only in the left table"},
        {"order_id": 6, "differences": "only in the right table"},
    ]


def test_too_few_differences_list_no_keys() -> None:
    """Below the lower threshold, no key explains it."""
    (result,) = _executor("", _check(lower_threshold=0.5, upper_threshold=1)).run()

    assert result["RESULT"] == "FAIL"
    assert "DIAGNOSTICS" not in result


def test_without_a_key_in_both_tables_the_value_is_null() -> None:
    """Which fails: nothing was compared."""
    check = _check(filters_right={"only_6": {"column": "order_id", "value": 6}})

    (result,) = _executor("", check).run()

    assert (result["VALUE"], result["RESULT"]) == (None, "FAIL")


def test_missing_data_of_a_table(accessor: str) -> None:
    """A table without rows for its filters fails as missing data."""
    check = _check(filters_right={"day": {"column": "day", "value": "2024-02-01", "type": "date"}})

    (result,) = _executor(accessor, check).run()

    assert (result["METRIC_NAME"], result["TABLE"]) == ("data_exists", "mart")


def test_a_key_with_several_rows_differs_unless_they_are_all_equal() -> None:
    """Key 1's two rows equal the other table's one; key 2's don't (a DuplicateCheck finds such keys)."""
    tables = """
    CREATE TABLE staging AS SELECT * FROM (VALUES (1, 'a'), (1, 'a'), (2, 'a'), (2, 'b')) v(order_id, status);
    CREATE TABLE mart AS SELECT * FROM (VALUES (1, 'a'), (2, 'a')) v(order_id, status);
    """
    check = _check(compare_columns=["status"], filters_left={}, filters_right={}, upper_threshold=1)

    (result,) = _executor("", check, tables=tables).run()

    assert result["VALUE"] == pytest.approx(1 / 2)


def test_a_composite_key_with_the_same_table() -> None:
    """Two join columns; each table's own filters select its rows of one table."""
    tables = """
    CREATE TABLE prices AS SELECT * FROM (VALUES
        ('v1', 'A', 1, 10.0), ('v1', 'A', 2, 20.0), ('v1', 'B', 1, 10.0),
        ('v2', 'A', 1, 10.0), ('v2', 'A', 2, 25.0), ('v2', 'B', 1, 10.0)
    ) v(version, shop, sku, price);
    """
    check = _check(
        left_table="prices",
        right_table="prices",
        join_columns=["shop", "sku"],
        compare_columns=["price"],
        filters_left={"version": {"column": "version", "value": "v1"}},
        filters_right={"version": {"column": "version", "value": "v2"}},
        upper_threshold=1,
    )

    (result,) = _executor("", check, tables=tables).run()

    assert result["VALUE"] == pytest.approx(1 / 3)


def test_the_differing_keys_go_to_keys_table(accessor: str) -> None:
    """Its join columns, a row each, without the diagnostics' key_columns; its diagnostics list them once."""
    executor = _executor(accessor, _check(), keys_table="failing_keys")
    (result,) = executor.run()

    assert result["DIAGNOSTICS"] == {
        "description": "Keys whose rows differ (the columns that differ)",
        "rows": [{"order_id": 3, "differences": "amount"}],
    }

    table = f"{accessor}.failing_keys" if accessor else "failing_keys"
    rows = executor.duckdb_client.sql(f'SELECT "METRIC_NAME", "KEYS" FROM {table}').fetchall()  # noqa: S608
    assert [(metric, json.loads(keys)) for metric, keys in rows] == [("row_diff_ratio", {"order_id": 3})]


ACROSS = """
ATTACH ':memory:' AS src;
ATTACH ':memory:' AS mart;
CREATE TABLE src.orders AS SELECT * FROM (VALUES
    (DATE '2024-01-10', 1, 10.0), (DATE '2024-01-10', 2, 20.0), (DATE '2024-01-09', 3, 5.0)
) v(d, order_id, amount);
CREATE TABLE mart.sales AS SELECT * FROM (VALUES
    (DATE '2024-01-10', 1, 10.0), (DATE '2024-01-10', 2, 21.0), (DATE '2024-01-09', 3, 6.0)
) v(day, order_id, amount);
"""


def _across(*, accessor: str = "src", **options: Any) -> CheckExecutor:  # noqa: ANN401
    """Return an executor of a check of a source table in `src` against a target in another database, `mart`."""
    conn = duckdb.connect()
    conn.execute(ACROSS)
    tables = {"left_table": "orders" if accessor else "src.orders", "right_table": "sales", "right_accessor": "mart"}
    check = _check(**{**tables, **options})
    return CheckExecutor(_config(accessor, check), duckdb_client=conn, send_alerts=False)


@pytest.mark.parametrize("accessor", ["src", ""], ids=["fetched", "direct"])
def test_a_table_in_another_database_is_read_there(accessor: str) -> None:
    """Its join and compared columns of its filters' rows are read there, once; the other table as usual."""
    executor = _across(accessor=accessor)
    queries: list[str] = []
    original = executor.backend_of("mart").query
    executor.backend_of("mart").query = lambda sql: queries.append(sql) or original(sql)  # ty: ignore[invalid-assignment]

    (result,) = executor.run()

    assert (result["VALUE"], result["RESULT"]) == (pytest.approx(1 / 2), "FAIL")
    assert result["DIAGNOSTICS"]["rows"] == [{"order_id": 2, "differences": "amount"}]
    assert len(queries) == 1
    assert "order_id AS koality_key_0" in queries[0]
    assert '"mart"."sales"' in queries[0]


def test_missing_data_in_the_other_database() -> None:
    """Its staged rows say so, as for a table read as usual."""
    executor = _across(filters_right={"day": {"column": "day", "value": "2024-02-01", "type": "date"}})

    (result,) = executor.run()

    assert (result["METRIC_NAME"], result["TABLE"]) == ("data_exists", "sales")


def test_rows_the_other_database_can_t_read_are_the_check_s_error() -> None:
    """E.g. a filter's column it lacks; the run goes on."""
    (result,) = _across(filters_right={"x": {"column": "nope", "value": 1}}).run()

    assert result["RESULT"] == "ERROR"
    assert "rows couldn't be read at its source" in result["DIAGNOSTICS"]["error"]


def test_a_missing_table_in_the_other_database_stops_the_run() -> None:
    """As a missing table does when its rows are fetched."""
    with pytest.raises(DatabaseError, match="Failed to read the rows of nope at mart"):
        _across(right_table="nope").run()


@pytest.mark.parametrize(
    ("cause", "stops"),
    [
        (duckdb.BinderException("Binder Error: Referenced column nope not found"), False),
        (duckdb.CatalogException("Catalog Error: Table with name sales does not exist!"), True),
        (duckdb.IOException("IO Error: Connection refused"), True),
        (None, True),
    ],
    ids=["an error of the SQL", "a missing table", "a lost connection", "another error"],
)
def test_a_backend_s_database_error_from_the_other_database(cause: duckdb.Error | None, stops: bool) -> None:  # noqa: FBT001
    """By its cause, as a duckdb.Error: the check's error if of its SQL; a missing table and others stop the run.

    https://github.com/ottogroup/koality/issues/533, https://github.com/ottogroup/koality/issues/767
    """
    error = DatabaseError("Could not read the rows")
    error.__cause__ = cause
    executor = _across()

    def failing(sql: str) -> duckdb.DuckDBPyRelation:  # noqa: ARG001
        raise error

    executor.backend_of("mart").query = failing  # ty: ignore[invalid-assignment]

    if stops:
        with pytest.raises(DatabaseError, match="Failed to read the rows of sales at mart"):
            executor.run()
    else:
        (result,) = executor.run()
        assert result["RESULT"] == "ERROR"
        assert "rows couldn't be read at its source" in result["DIAGNOSTICS"]["error"]


def test_explain_and_validate_read_the_other_database() -> None:
    """`explain` lists its rows' query; `validate --connect` binds it there, and the other table's fetch."""
    executor = _across()

    explanation = explain(executor.config, executor)
    remote = [entry for entry in explanation["fetch_queries"] if "at mart" in entry["table"]]

    assert [entry["table"] for entry in remote] == ["sales (rows of row_diff_ratio at mart)"]
    assert [entry["table"] for entry in explanation["fetch_queries"] if "at mart" not in entry["table"]] == ["orders"]
    problems = _across(compare_columns=["nope"]).find_missing_columns()
    assert len(problems) == 2
    assert all('Referenced column "nope" not found' in problem for problem in problems)


def test_a_side_at_a_source_comparing_text_by_a_collation_is_filtered_in_duckdb(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With a text filter, its rows are read there without a `!=`, and DuckDB filters them and reads their columns.

    That source would apply the `!=` otherwise (https://github.com/ottogroup/koality/issues/528).
    """
    # Every attached DuckDB stands in for a source comparing text by a collation, e.g. SQL Server
    monkeypatch.setattr(duckdb_catalog, "_COLLATED_LITERALS", frozenset({"duckdb"}))
    executor = _across(
        filters_right={
            "day": {"column": "day", "value": "2024-01-10", "type": "date"},
            "s": {"column": "s", "operator": "!=", "value": "x"},
        },
    )
    executor.duckdb_client.execute("ALTER TABLE mart.sales ADD COLUMN s VARCHAR DEFAULT 'ok'")
    # Order 2, which differs, isn't of the right table's rows: DuckDB filters it out of those read there
    executor.duckdb_client.execute("UPDATE mart.sales SET s = 'x' WHERE order_id = 2")
    queries: list[str] = []
    original = executor.backend_of("mart").query
    executor.backend_of("mart").query = lambda sql: queries.append(sql) or original(sql)  # ty: ignore[invalid-assignment]

    (result,) = executor.run()
    explanation = explain(executor.config, executor)

    assert (result["VALUE"], result["RESULT"]) == (0.0, "SUCCESS")
    assert queries == [
        ('SELECT amount, day, order_id, s FROM "mart"."sales" WHERE\n    CAST(day AS DATE) = DATE \'2024-01-10\''),
    ]
    assert "sales (rows read for row_diff_ratio at mart)" in [entry["table"] for entry in explanation["fetch_queries"]]


def test_keys_table_without_diagnostics_warns(caplog: pytest.LogCaptureFixture) -> None:
    """With diagnostics off, a RowDiffCheck collects no keys, so keys_table gets none, as without key_columns."""
    _executor("", _check(diagnostics=False), keys_table="failing_keys").run()

    assert "no check has diagnostics.key_columns" in caplog.text


@pytest.mark.parametrize(
    ("left", "right", "keys"),
    [
        ("BIGINT", "DOUBLE", [9, 10, 2**53, 2**53 + 1]),
        ("DOUBLE", "BIGINT", [9, 10, 2**53, 2**53 + 1]),
        ("DECIMAL(18, 2)", "DOUBLE", [9, 10, 2**53, 2**53 + 1]),
    ],
)
def test_the_keys_of_a_bigint_and_a_double_are_numbers_in_their_order(left: str, right: str, keys: list[int]) -> None:
    """Though compared by their texts (https://github.com/ottogroup/koality/issues/861)."""
    ids = {"BIGINT": 2**53 + 1, "DOUBLE": 2**53, "DECIMAL(18, 2)": 2**53 + 1}
    conn = duckdb.connect()
    for table, type_, value in (("l", left, 1), ("r", right, 2)):
        conn.execute(f"CREATE TABLE {table} AS SELECT unnest([10, 9, {ids[type_]}])::{type_} AS id, {value} AS x")
    config = Config.model_validate(
        {
            "name": "keys",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {"keys_table": "failing_keys"},
            "check_bundles": [
                {
                    "name": "b",
                    "checks": [
                        {
                            "check_type": "RowDiffCheck",
                            "left_table": "l",
                            "right_table": "r",
                            "join_columns": ["id"],
                            "compare_columns": ["x"],
                            "count_missing": True,
                            "upper_threshold": 0,
                        },
                    ],
                },
            ],
        },
    )

    (result,) = CheckExecutor(config, duckdb_client=conn, send_alerts=False).run()

    shown = [row["id"] for row in result["DIAGNOSTICS"]["rows"]]
    assert shown == keys
    assert not any(isinstance(key, str) for key in shown)
    stored = conn.execute("SELECT KEYS FROM failing_keys").fetchall()
    assert [float(json.loads(row)["id"]) for (row,) in stored] == [float(key) for key in keys]
