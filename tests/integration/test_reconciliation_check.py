# Copyright (c) 2026 koality maintainers
"""ReconciliationCheck: the difference of an aggregate between two tables, e.g. a load's target against its source."""

from typing import Any

import duckdb
import pytest

from koality.checks import ReconciliationCheck
from koality.exceptions import DatabaseError
from koality.executor import CheckExecutor
from koality.explain import explain
from koality.models import Config

pytestmark = pytest.mark.integration

TABLES = """
CREATE TABLE {p}staging AS SELECT * FROM (VALUES
    (DATE '2024-01-10', 'A', 10.0),
    (DATE '2024-01-10', 'A', 30.0),
    (DATE '2024-01-10', 'B', 0.0),
    (DATE '2024-01-11', 'A', 99.0)
) v(d, shop, amount);
CREATE TABLE {p}mart AS SELECT * FROM (VALUES
    (DATE '2024-01-10', 'A', 10.0),
    (DATE '2024-01-10', 'A', 32.0),
    (DATE '2024-01-10', 'B', 0.0)
) v(day, shop, revenue);
"""


@pytest.fixture(params=["", "src"], ids=["direct", "fetched"])
def accessor(request: pytest.FixtureRequest) -> str:
    """Run without a database_accessor (the check reads DuckDB), and with one (koality fetches the rows)."""
    return request.param


def _check(**options: Any) -> dict[str, Any]:  # noqa: ANN401
    return {
        "check_type": "ReconciliationCheck",
        "left_table": "staging",
        "right_table": "mart",
        "name": "amount_difference",
        "aggregate": "SUM(amount)",
        "aggregate_right": "SUM(revenue)",
        "filters_left": {"day": {"column": "d", "value": "2024-01-10", "type": "date"}},
        "filters_right": {"day": {"column": "day", "value": "2024-01-10", "type": "date"}},
        **options,
    }


def _config(accessor: str, *checks: dict[str, Any]) -> Config:
    return Config.model_validate(
        {
            "name": "reconciliation",
            "database_setup": "",
            "database_accessor": accessor,
            "defaults": {},
            "check_bundles": [{"name": "b", "checks": list(checks)}],
        },
    )


def _run(accessor: str, *checks: dict[str, Any]) -> list[dict]:
    conn = duckdb.connect()
    if accessor:
        conn.execute(f"ATTACH ':memory:' AS {accessor}")
    conn.execute(TABLES.format(p=f"{accessor}." if accessor else ""))
    return CheckExecutor(_config(accessor, *checks), duckdb_client=conn, send_alerts=False).run()


@pytest.mark.parametrize(("difference", "value"), [("relative", 0.05), ("absolute", 2.0)])
def test_difference_of_the_right_aggregate_from_the_left(accessor: str, difference: str, value: float) -> None:
    """The day's sums, 40 and 42: relative (42 - 40) / 40, absolute 42 - 40; the result's DATE is the left's day."""
    (result,) = _run(accessor, _check(difference=difference, lower_threshold=-1, upper_threshold=5))

    assert (result["METRIC_NAME"], result["VALUE"], result["RESULT"]) == (
        "amount_difference",
        pytest.approx(value),
        "SUCCESS",
    )
    assert (result["TABLE"], result["DATE"], result["COLUMN"]) == ("staging_VS_mart", "2024-01-10", "*")


@pytest.mark.parametrize(
    ("aggregate_right", "value", "result"),
    [
        # Both 0: no difference
        ("SUM(revenue) FILTER (WHERE shop = 'B')", 0.0, "SUCCESS"),
        # A left aggregate of 0 against another: no relative difference, which fails
        ("SUM(revenue)", None, "FAIL"),
    ],
)
def test_a_left_aggregate_of_zero(aggregate_right: str, value: float | None, result: str) -> None:
    """0 if the right one is 0 too, else NULL."""
    check = _check(
        aggregate="SUM(amount) FILTER (WHERE shop = 'B')",
        aggregate_right=aggregate_right,
        upper_threshold=1,
    )

    (row,) = _run("", check)

    assert (row["VALUE"], row["RESULT"]) == (value, result)


@pytest.mark.parametrize(
    ("aggregate_right", "value"),
    [("SUM(revenue) - 192", -0.5), ("SUM(revenue) - 92", 0.5)],
    ids=["below", "above"],
)
def test_a_negative_left_aggregate_keeps_the_sign_of_the_difference(
    accessor: str,
    aggregate_right: str,
    value: float,
) -> None:
    """Divided by the left one's absolute value: a right one below the left 40 - 140 is negative, as absolute.

    https://github.com/ottogroup/koality/issues/548
    """
    check = _check(aggregate="SUM(amount) - 140", aggregate_right=aggregate_right, lower_threshold=0, upper_threshold=1)

    (result,) = _run(accessor, check)

    assert (result["VALUE"], result["RESULT"]) == (pytest.approx(value), "FAIL" if value < 0 else "SUCCESS")


def test_a_failed_check_shows_both_aggregates(accessor: str) -> None:
    """Its diagnostics are the left and right aggregates."""
    (result,) = _run(accessor, _check(upper_threshold=0.01))

    assert result["RESULT"] == "FAIL"
    assert result["DIAGNOSTICS"] == {
        "description": "The left (right) aggregate",
        "rows": [{"left": 40.0, "right": 42.0}],
    }


def test_an_aggregate_of_more_than_one_row_errors() -> None:
    """A column that isn't aggregated has a value per row: an error, not one of them compared."""
    (result,) = _run("", _check(aggregate="amount", aggregate_right="revenue", upper_threshold=1))

    assert result["RESULT"] == "ERROR"


def test_missing_data_of_either_table(accessor: str) -> None:
    """A day without rows in the right table is its missing data."""
    check = _check(filters_right={"day": {"column": "day", "value": "2024-01-11", "type": "date"}}, upper_threshold=1)

    (result,) = _run(accessor, check)

    assert (result["METRIC_NAME"], result["TABLE"]) == ("data_exists", "mart")


def test_shared_filters_and_the_same_table(accessor: str) -> None:
    """A table against itself with other filters, e.g. a shop's share of the day's sum: (40 - 40) / 40."""
    check = {
        "check_type": "ReconciliationCheck",
        "left_table": "staging",
        "right_table": "staging",
        "name": "shop_a_difference",
        "aggregate": "COUNT(*)",
        "filters": {"day": {"column": "d", "value": "2024-01-10", "type": "date"}},
        "filters_right": {"shop": {"column": "shop", "value": "A"}},
        "upper_threshold": 0,
    }

    (result,) = _run(accessor, check)

    assert result["VALUE"] == pytest.approx((2 - 3) / 3)


def test_fetches_the_named_columns_or_all() -> None:
    """With an accessor, each table's `columns_left`/`columns_right` (and filter columns), or all of them."""
    named = explain(_config("src", _check(columns_left=["amount"], columns_right=["revenue"], upper_threshold=0)))
    queries = {entry["table"]: entry["query"] for entry in named["fetch_queries"]}
    assert "SELECT amount, d\n" in queries["staging"]
    assert "SELECT day, revenue\n" in queries["mart"]

    every = explain(_config("src", _check(upper_threshold=0)))
    assert all("SELECT *\n" in entry["query"] for entry in every["fetch_queries"])


def test_a_struct_field_by_placeholder(accessor: str) -> None:
    """`{column:info.amount}` is the field however it's fetched, also without `columns_left` listing it."""
    conn = duckdb.connect()
    p = f"{accessor}." if accessor else ""
    if accessor:
        conn.execute(f"ATTACH ':memory:' AS {accessor}")
    conn.execute(f"CREATE TABLE {p}l AS SELECT {{'amount': 4.0}} AS info, 1.0 AS info_amount")
    conn.execute(f"CREATE TABLE {p}r AS SELECT 5.0 AS amount")
    check = {
        "check_type": "ReconciliationCheck",
        "left_table": "l",
        "right_table": "r",
        "name": "d",
        "aggregate": "SUM({column:info.amount})",
        "aggregate_right": "SUM(amount)",
        "columns_left": ["info_amount"],
        "difference": "absolute",
        "upper_threshold": 10,
    }

    (result,) = CheckExecutor(_config(accessor, check), duckdb_client=conn, send_alerts=False).run()

    assert result["VALUE"] == 1.0


ACROSS = """
ATTACH ':memory:' AS src;
ATTACH ':memory:' AS mart;
CREATE TABLE src.orders AS SELECT * FROM (VALUES
    (DATE '2024-01-10', 10.0), (DATE '2024-01-10', 30.0), (DATE '2024-01-09', 5.0)
) v(d, amount);
CREATE TABLE mart.sales AS SELECT * FROM (VALUES
    (DATE '2024-01-10', 10.0), (DATE '2024-01-10', 32.0)
) v(day, revenue);
"""


def _across(*, accessor: str = "src", **options: Any) -> tuple[duckdb.DuckDBPyConnection, Config]:  # noqa: ANN401
    """Return a source table in `src` and a check against a target in another database, `mart`.

    https://github.com/ottogroup/koality/issues/370
    """
    conn = duckdb.connect()
    conn.execute(ACROSS)
    check = {
        "check_type": "ReconciliationCheck",
        "left_table": "orders",
        "right_table": "sales",
        "right_accessor": "mart",
        "name": "amount_difference",
        "aggregate": "SUM(amount)",
        "aggregate_right": "SUM({column:revenue})",
        "filters_left": {"day": {"column": "d", "value": "2024-01-10", "type": "date"}},
        "filters_right": {"day": {"column": "day", "value": "2024-01-10", "type": "date"}},
        "lower_threshold": -0.01,
        "upper_threshold": 0.01,
        **options,
    }
    config = Config.model_validate(
        {
            "name": "across",
            "database_setup": "",
            "database_accessor": accessor,
            "defaults": {},
            "check_bundles": [{"name": "b", "checks": [check]}],
        },
    )
    return conn, config


@pytest.mark.parametrize("accessor", ["src", ""], ids=["fetched", "direct"])
def test_a_table_in_another_database_is_computed_at_its_source(accessor: str) -> None:
    """Its aggregate runs there, its rows aren't fetched; the other table is read as usual: (42 - 40) / 40."""
    left = {} if accessor else {"left_table": "src.orders"}
    conn, config = _across(accessor=accessor, **left)
    executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)
    queries: list[str] = []
    original = executor.backend_of("mart").query
    executor.backend_of("mart").query = lambda sql: queries.append(sql) or original(sql)  # ty: ignore[invalid-assignment]

    (result,) = executor.run()

    assert (result["VALUE"], result["RESULT"]) == (pytest.approx(0.05), "FAIL")
    assert result["DIAGNOSTICS"]["rows"] == [{"left": 40.0, "right": 42.0}]
    assert len(queries) == 1
    assert "COUNT(*) AS koality_rows" in queries[0]
    assert '"mart"."sales"' in queries[0]


def test_missing_data_in_the_other_database() -> None:
    """Its row count says so, as for a table read as usual."""
    conn, config = _across(filters_right={"day": {"column": "day", "value": "2024-02-01", "type": "date"}})

    (result,) = CheckExecutor(config, duckdb_client=conn, send_alerts=False).run()

    assert (result["METRIC_NAME"], result["TABLE"]) == ("data_exists", "sales")


def test_an_aggregate_the_other_database_can_t_run_is_the_check_s_error() -> None:
    """E.g. a function it lacks; the run goes on."""
    conn, config = _across(aggregate_right="nofunc(revenue)")

    (result,) = CheckExecutor(config, duckdb_client=conn, send_alerts=False).run()

    assert result["RESULT"] == "ERROR"
    assert "couldn't be computed at its source" in result["DIAGNOSTICS"]["error"]


def test_staging_again_clears_an_earlier_staging_s_error() -> None:
    """A transient error isn't the check's error once its aggregate is staged (https://github.com/ottogroup/koality/issues/507)."""
    conn, config = _across()
    executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)
    executor.checks = executor._instantiate_checks()  # noqa: SLF001
    (check,) = executor.checks
    assert isinstance(check, ReconciliationCheck)
    backend = executor.backend_of("mart")
    query = backend.query

    def failing(sql: str) -> duckdb.DuckDBPyRelation:  # noqa: ARG001
        msg = "transient"
        raise DatabaseError(msg)

    backend.query = failing  # ty: ignore[invalid-assignment]
    executor._stage_remote_sides()  # noqa: SLF001
    assert check.remote_error is not None
    assert "right" not in check.remote_staged

    backend.query = query  # ty: ignore[invalid-assignment]
    executor._stage_remote_sides()  # noqa: SLF001
    assert check.remote_error is None
    assert "right" in check.remote_staged
    executor.fetch_data_into_memory(executor.get_data_requirements())
    assert check(conn)["VALUE"] == pytest.approx(0.05)


@pytest.mark.parametrize(
    ("options", "message"),
    [
        ({"right_table": "nope"}, "Failed to compute the aggregate of nope at mart"),
        ({"right_accessor": "other"}, "Database accessor 'other' isn't an attached database"),
    ],
)
def test_a_missing_table_or_database_stops_the_run(options: dict[str, Any], message: str) -> None:
    """As a missing table does when its rows are fetched."""
    conn, config = _across(**options)

    with pytest.raises(DatabaseError, match=message):
        CheckExecutor(config, duckdb_client=conn, send_alerts=False).run()


def test_explain_and_validate_read_the_other_database() -> None:
    """`explain` lists its aggregate query (planned with --connect); `validate --connect` looks its columns up there."""
    conn, config = _across()
    executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)

    explanation = explain(config, executor)
    remote = [entry for entry in explanation["fetch_queries"] if "at mart" in entry["table"]]

    assert [entry["table"] for entry in remote] == ["sales (aggregate of amount_difference at mart)"]
    assert "plan" in remote[0]
    assert [entry["table"] for entry in explanation["fetch_queries"] if "at mart" not in entry["table"]] == ["orders"]

    conn, config = _across(aggregate_right="SUM({column:nope})")
    problems = CheckExecutor(config, duckdb_client=conn, send_alerts=False).find_missing_columns()
    assert len(problems) == 1
    assert "column 'nope' not found in table 'sales'" in problems[0]


def test_an_interrupted_query_in_the_other_database_stops_the_run() -> None:
    """Not the check's error, as a failing query is (https://github.com/ottogroup/koality/issues/393)."""
    conn, config = _across()
    executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)

    def interrupting(sql: str) -> duckdb.DuckDBPyRelation:
        msg = f"INTERRUPT Error: Interrupted! ({len(sql)})"
        raise duckdb.InterruptException(msg)

    executor.backend_of("mart").query = interrupting  # ty: ignore[invalid-assignment]

    with pytest.raises(duckdb.InterruptException):
        executor.run()


def test_a_missing_table_in_the_query_on_fetched_rows_is_the_check_s_error() -> None:
    """Not the side's table missing, which stops the run: its table was read (https://github.com/ottogroup/koality/issues/623)."""
    conn, config = _across(aggregate_right="SUM({column:revenue}) + (SELECT COUNT(*) FROM nowhere)")
    executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)
    # Its rows are fetched, and its aggregate computed in DuckDB, as at a source aggregating otherwise
    executor.backend_of("mart").aggregates_like_duckdb = False  # ty: ignore[invalid-assignment]

    (result,) = executor.run()

    assert result["RESULT"] == "ERROR"
    assert "nowhere" in result["DIAGNOSTICS"]["error"]

    # Without it, computed on those rows: (42 - 40) / 40
    conn, config = _across()
    executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)
    executor.backend_of("mart").aggregates_like_duckdb = False  # ty: ignore[invalid-assignment]
    (result,) = executor.run()
    assert (result["VALUE"], result["RESULT"]) == (pytest.approx(0.05), "FAIL")


def test_validate_reads_an_expression_on_the_other_database_s_side() -> None:
    """Its columns, as its query there reads it, also on its rows fetched (https://github.com/ottogroup/koality/issues/624)."""

    def problems(column: str, *, fetched_rows: bool = False, **options: Any) -> list[str]:  # noqa: ANN401
        day = {"day": {"column": column, "value": "2024-01-10", "type": "date"}}
        conn, config = _across(filters_right=day, **options)
        executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)
        if fetched_rows:
            executor.backend_of("mart").aggregates_like_duckdb = False  # ty: ignore[invalid-assignment]
        return executor.find_missing_columns()

    assert problems("CAST(day AS DATE)") == []
    assert problems('"day"::DATE') == []
    (problem,) = problems("CAST(nope AS DATE)")
    assert "column 'nope' (in 'CAST(nope AS DATE)') not found in table 'sales' (in 'mart')" in problem
    assert problems("CAST(day AS DATE)", fetched_rows=True) == []
    # Its rows fetched by name, which the expression isn't
    (problem,) = problems("CAST(day AS DATE)", fetched_rows=True, columns_right=["revenue"])
    assert "column 'CAST(day AS DATE)' not found in table 'sales' (in 'mart')" in problem

    # And the run computes it, there or on its rows: (42 - 40) / 40
    for fetched_rows in (False, True):
        day = {"day": {"column": "CAST(day AS DATE)", "value": "2024-01-10", "type": "date"}}
        conn, config = _across(filters_right=day)
        executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)
        executor.backend_of("mart").aggregates_like_duckdb = not fetched_rows  # ty: ignore[invalid-assignment]
        (result,) = executor.run()
        assert result["VALUE"] == pytest.approx(0.05)
