# Copyright (c) 2026 koality maintainers
"""ReconciliationCheck: the difference of an aggregate between two tables, e.g. a load's target against its source."""

from typing import Any

import duckdb
import pytest

from koality.backends import BigQueryBackend, DuckDBBackend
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


# The same DOUBLEs in another order, whose sums differ in their last bit
SAME_DOUBLES = """
CREATE TABLE {p}src AS SELECT * FROM (VALUES (0.1::DOUBLE), (0.2), (0.3)) t(amount);
CREATE TABLE {p}tgt AS SELECT * FROM (VALUES (0.3::DOUBLE), (0.2), (0.1)) t(amount);
"""


def _run_same_doubles(accessor: str, **options: Any) -> tuple[dict, ReconciliationCheck]:  # noqa: ANN401
    conn = duckdb.connect()
    if accessor:
        conn.execute(f"ATTACH ':memory:' AS {accessor}")
    conn.execute(SAME_DOUBLES.format(p=f"{accessor}." if accessor else ""))
    check = {
        "check_type": "ReconciliationCheck",
        "left_table": "src",
        "right_table": "tgt",
        "name": "diff",
        "aggregate": "SUM(amount)",
        "lower_threshold": 0,
        "upper_threshold": 0,
        **options,
    }
    executor = CheckExecutor(_config(accessor, check), duckdb_client=conn, send_alerts=False)
    (result,) = executor.run()
    (reconciliation,) = executor.checks
    assert isinstance(reconciliation, ReconciliationCheck)
    return result, reconciliation


def test_the_same_doubles_in_another_order_reconcile(accessor: str) -> None:
    """The relative difference leaves out floating-point error: 0, not -1.85e-16.

    https://github.com/ottogroup/koality/issues/644
    """
    result, _ = _run_same_doubles(accessor)

    assert (result["VALUE"], result["RESULT"]) == (0, "SUCCESS")


def test_a_failure_message_tells_the_aggregates_apart(accessor: str) -> None:
    """The absolute difference isn't rounded; the message shows the aggregates with the digits that differ.

    https://github.com/ottogroup/koality/issues/644
    """
    result, check = _run_same_doubles(accessor, difference="absolute")

    assert result["RESULT"] == "FAIL"
    assert check.message is not None
    assert check.message.endswith("The left (right) aggregate: 0.6000000000000001 (0.6).")


def test_the_relative_difference_of_whole_numbers_is_exact(accessor: str) -> None:
    """Not rounded to 9 decimals: one row of 3 billion differs (https://github.com/ottogroup/koality/issues/644)."""
    check = _check(
        aggregate="COUNT(*) + 2999999997",
        aggregate_right="COUNT(*) + 2999999998",
        lower_threshold=0,
        upper_threshold=0,
    )

    (result,) = _run(accessor, check)

    assert (result["VALUE"], result["RESULT"]) == (pytest.approx(1 / 3e9), "FAIL")


@pytest.mark.parametrize(
    ("left", "right"),
    [
        # A cent of 20 billion, as DECIMALs
        (
            "MAX(CAST(amount AS DECIMAL(18, 2))) * 0 + 20000000000.01",
            "MAX(CAST(revenue AS DECIMAL(18, 2))) * 0 + 20000000000.02",
        ),
        # A row of 5 trillion, as counts
        ("COUNT(*) + 4999999999997", "COUNT(*) + 4999999999998"),
    ],
)
def test_exact_aggregates_differ_by_their_last_unit(accessor: str, left: str, right: str) -> None:
    """Only a DOUBLE aggregate's difference within floating-point error is 0.

    https://github.com/ottogroup/koality/issues/644
    """
    check = _check(aggregate=left, aggregate_right=right, lower_threshold=0, upper_threshold=0)

    (result,) = _run(accessor, check)

    assert result["RESULT"] == "FAIL"
    assert 0 < result["VALUE"] < 1e-12


@pytest.mark.parametrize(
    ("left", "right"),
    [("5", "'inf'"), ("'inf'", "5"), ("'nan'", "5"), ("'nan'", "'nan'"), ("'inf'", "'inf'")],
)
def test_a_nan_or_infinite_double_aggregate_isn_t_within_the_tolerance(left: str, right: str) -> None:
    """NaN and infinite differences fail, as without the tolerance (https://github.com/ottogroup/koality/issues/644)."""
    check = _check(
        aggregate=f"MAX(amount) * 0 + CAST({left} AS DOUBLE)",
        aggregate_right=f"MAX(revenue) * 0 + CAST({right} AS DOUBLE)",
        lower_threshold=0,
        upper_threshold=0,
    )

    (result,) = _run("", check)

    assert result["RESULT"] == "FAIL"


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
        # The check's error (`_is_check_error`), not one that stops the run
        msg = "Binder Error: transient"
        raise duckdb.BinderException(msg)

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
    """`explain` lists its aggregate query (planned with --connect); `validate --connect` binds it there."""
    conn, config = _across()
    executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)

    explanation = explain(config, executor)
    remote = [entry for entry in explanation["fetch_queries"] if "at mart" in entry["table"]]

    assert [entry["table"] for entry in remote] == ["sales (aggregate of amount_difference at mart)"]
    assert "plan" in remote[0]
    assert [entry["table"] for entry in explanation["fetch_queries"] if "at mart" not in entry["table"]] == ["orders"]

    conn, config = _across(aggregate_right="SUM({column:nope})")
    problems = CheckExecutor(config, duckdb_client=conn, send_alerts=False).find_missing_columns()
    assert problems == [
        (
            "bundle 'b', check 0 (ReconciliationCheck): errored: an aggregate couldn't be computed at its source: "
            'Binder Error: Referenced column "nope" not found in FROM clause! Candidate bindings: "revenue"'
        ),
    ]


def test_a_missing_table_only_the_aggregate_names_is_the_check_s_error() -> None:
    """Not the side's table missing, which would stop the run (https://github.com/ottogroup/koality/issues/667)."""
    options = {"aggregate_right": "SUM({column:revenue}) + (SELECT COUNT(*) FROM nowhere)"}
    conn, config = _across(**options)

    (result,) = CheckExecutor(config, duckdb_client=conn, send_alerts=False).run()

    assert result["RESULT"] == "ERROR"
    assert "nowhere" in result["DIAGNOSTICS"]["error"]
    conn, config = _across(**options)
    (problem,) = CheckExecutor(config, duckdb_client=conn, send_alerts=False).find_missing_columns()
    assert "errored: an aggregate couldn't be computed at its source: Catalog Error: Table with name nowhere" in problem


def test_a_missing_table_of_the_other_database_s_side_stops_the_run() -> None:
    """As for a fetched table; `validate --connect` reports it for the check."""
    conn, config = _across(right_table="nope")

    with pytest.raises(DatabaseError, match="Failed to compute the aggregate of nope at mart"):
        CheckExecutor(config, duckdb_client=conn, send_alerts=False).run()
    conn, config = _across(right_table="nope")
    (problem,) = CheckExecutor(config, duckdb_client=conn, send_alerts=False).find_missing_columns()
    assert problem.startswith(
        "bundle 'b', check 0 (ReconciliationCheck): Failed to compute the aggregate of nope at mart",
    )


def test_the_local_side_of_a_check_not_bound_in_duckdb_is_looked_up_by_name() -> None:
    """With the other side at a source that can't tell its query's columns (e.g. BigQuery's dry run).

    Then the check's own query isn't bound in DuckDB, so its table without a database_accessor is looked up by name
    (https://github.com/ottogroup/koality/issues/650).
    """
    filters = {"filters_left": {"day": {"column": "nope_d", "value": "2024-01-10", "type": "date"}}}
    conn, config = _across(accessor="", left_table="src.orders", **filters)
    executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)
    mart = executor.backend_of("mart")

    def bind(sql: str) -> None:
        DuckDBBackend.bind(mart, sql)

    mart.bind = bind  # ty: ignore[invalid-assignment]

    assert executor.find_missing_columns() == [
        "bundle 'b', check 0 (ReconciliationCheck): column 'nope_d' not found in table 'src.orders'",
    ]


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
    """As its query there reads it, also on its rows fetched (https://github.com/ottogroup/koality/issues/624).

    Bound there (https://github.com/ottogroup/koality/issues/650).
    """

    def problems(column: str, *, fetched_rows: bool = False, **options: Any) -> list[str]:  # noqa: ANN401
        day = {"day": {"column": column, "value": "2024-01-10", "type": "date"}}
        conn, config = _across(filters_right=day, **options)
        executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)
        if fetched_rows:
            executor.backend_of("mart").aggregates_like_duckdb = False  # ty: ignore[invalid-assignment]
        return executor.find_missing_columns()

    assert problems("CAST(day AS DATE)") == []
    assert problems('"day"::DATE') == []
    # Qualified as DuckDB binds the table there (https://github.com/ottogroup/koality/issues/668)
    assert problems("main.sales.day") == []
    (problem,) = problems("CAST(nope AS DATE)")
    assert 'Referenced column "nope" not found' in problem
    assert problems("CAST(day AS DATE)", fetched_rows=True) == []
    # Its rows fetched by name: the expression's columns, which the fetch binds
    assert problems("CAST(day AS DATE)", fetched_rows=True, columns_right=["revenue"]) == []
    (problem,) = problems("CAST(nope AS DATE)", fetched_rows=True, columns_right=["revenue"])
    assert 'Referenced column "nope" not found' in problem

    # And the run computes it, there or on its rows (all, or the expression's columns): (42 - 40) / 40
    for fetched_rows, options in ((False, {}), (True, {}), (True, {"columns_right": ["revenue"]})):
        day = {"day": {"column": "CAST(day AS DATE)", "value": "2024-01-10", "type": "date"}}
        conn, config = _across(filters_right=day, **options)
        executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)
        executor.backend_of("mart").aggregates_like_duckdb = not fetched_rows  # ty: ignore[invalid-assignment]
        (result,) = executor.run()
        assert result["VALUE"] == pytest.approx(0.05)


# The same DOUBLEs netting to about 0, in other orders: summed, 5.55e-17, 2.78e-17 and 0.0
# (https://github.com/ottogroup/koality/issues/676)
NETTING = {
    "first": "(0.1), (0.2), (-0.3)",
    "second": "(-0.3), (0.2), (0.1)",
    "zero": "(0.1), (-0.1), (0.2), (-0.2), (0.3), (-0.3), (0.0)",
    "noisy": "(0.1), (0.2), (-0.1), (-0.2), (0.3), (-0.3), (0.0)",
    "hundred": "(100.0)",
    "hundred_and_more": "(100.001), (1e9), (-1e9)",
    "netting_billions": "(1e9), (-1e9), (0.001)",
    "turnover": "(5e9), (5e9), (-1e10), (100.0)",
    "turnover_and_a_cent": "(5e9), (5e9), (-1e10), (100.01)",
    "total": "(0.0)",
    "three_thousandths": "(0.003)",
}


def _run_netting(accessor: str, left: str, right: str, *, remote: bool = False, **options: Any) -> dict[str, Any]:  # noqa: ANN401
    """Run a check of SUM(x) of `NETTING[left]` against `NETTING[right]`; with `remote`, the right one in `mart`."""
    conn = duckdb.connect()
    for name in {accessor, "mart"} - {""}:
        conn.execute(f"ATTACH ':memory:' AS {name}")
    prefix = f"{accessor}." if accessor else ""
    conn.execute(f"CREATE TABLE {prefix}l AS SELECT CAST(x AS DOUBLE) AS x FROM (VALUES {NETTING[left]}) t(x)")  # noqa: S608
    right_table = "mart.r" if remote else f"{prefix}r"
    conn.execute(f"CREATE TABLE {right_table} AS SELECT CAST(x AS DOUBLE) AS x FROM (VALUES {NETTING[right]}) t(x)")  # noqa: S608
    check = {
        "check_type": "ReconciliationCheck",
        "left_table": "l",
        "right_table": "r",
        "name": "net_difference",
        "aggregate": "SUM(x)",
        "lower_threshold": 0,
        "upper_threshold": 0,
        **({"right_accessor": "mart"} if remote else {}),
        **options,
    }
    (result,) = CheckExecutor(_config(accessor, check), duckdb_client=conn, send_alerts=False).run()
    return result


@pytest.mark.parametrize("remote", [False, True], ids=["same_database", "right_at_its_source"])
@pytest.mark.parametrize(
    ("left", "right"),
    [("first", "second"), ("second", "first"), ("zero", "noisy"), ("noisy", "zero")],
)
@pytest.mark.parametrize("aggregate", ["SUM(x)", "AVG(x)", "sum ( {column:x} ) -- net"])
def test_doubles_that_net_to_about_0_reconcile(
    accessor: str,
    left: str,
    right: str,
    aggregate: str,
    *,
    remote: bool,
) -> None:
    """Their difference is within 1e-12 of the summed values' magnitude, SUM(ABS(x)): 0, not -50% or NULL.

    https://github.com/ottogroup/koality/issues/676
    """
    result = _run_netting(accessor, left, right, remote=remote, aggregate=aggregate)

    assert (result["VALUE"], result["RESULT"]) == (0, "SUCCESS")


@pytest.mark.parametrize("remote", [False, True], ids=["same_database", "right_at_its_source"])
def test_a_difference_beyond_the_summed_values_precision_fails(accessor: str, *, remote: bool) -> None:
    """A billionth more than 0 isn't floating-point error of values summing to 0.6 in magnitude."""
    result = _run_netting(accessor, "zero", "zero", remote=remote, aggregate_right="SUM(x) + 1e-9")

    assert (result["VALUE"], result["RESULT"]) == (None, "FAIL")


@pytest.mark.parametrize("remote", [False, True], ids=["same_database", "right_at_its_source"])
def test_one_side_s_rows_that_net_to_0_don_t_widen_the_tolerance(accessor: str, *, remote: bool) -> None:
    """100 against 100.001 differs, also with 1e9 and -1e9 more on the right, whose sum carries at most 4.4e-7."""
    result = _run_netting(accessor, "hundred", "hundred_and_more", remote=remote, lower_threshold=-1e-6)

    assert (result["VALUE"], result["RESULT"]) == (pytest.approx(1e-5, rel=1e-3), "FAIL")


def test_without_a_scale_on_one_side_the_tolerance_is_of_the_aggregates(accessor: str) -> None:
    """Not of the other side's summed values alone: 0.003 against 0.001 netted from billions is 200% more."""
    result = _run_netting(accessor, "netting_billions", "three_thousandths", aggregate_right="SUM(x) * 1")

    assert (result["VALUE"], result["RESULT"]) == (pytest.approx(2, rel=1e-3), "FAIL")


@pytest.mark.parametrize("remote", [False, True], ids=["same_database", "right_at_its_source"])
def test_a_difference_beyond_the_rounding_error_of_large_sums_fails(accessor: str, *, remote: bool) -> None:
    """A cent of 100 netted from 2e10 differs: 4 rows' sum carries at most 3 * 2^-53 * 2e10 (7e-6), not 1e-12 * 2e10."""
    result = _run_netting(accessor, "turnover", "turnover_and_a_cent", remote=remote, lower_threshold=-1e-6)

    assert (result["VALUE"], result["RESULT"]) == (pytest.approx(1e-4, rel=1e-3), "FAIL")


@pytest.mark.parametrize("remote", [False, True], ids=["same_database", "right_at_its_source"])
@pytest.mark.parametrize(("left", "right"), [("first", "total"), ("total", "first")])
def test_detail_rows_netting_to_about_0_reconcile_with_a_total_of_0(
    accessor: str,
    left: str,
    right: str,
    *,
    remote: bool,
) -> None:
    """Within the detail rows' rounding error, though the total's one row carries none."""
    result = _run_netting(accessor, left, right, remote=remote)

    assert (result["VALUE"], result["RESULT"]) == (0, "SUCCESS")


# A million values of plus and minus a billion (ten million), and a few more
_BILLIONS = "IF(i % 2 = 0, 1000000000, -1000000000) AS x FROM range(1000000) t(i)"
_TEN_MILLIONS = "IF(i % 2 = 0, 10000000, -10000000) AS x FROM range(1000000) t(i)"


@pytest.mark.parametrize(
    ("left", "right", "aggregate"),
    [
        # An AVG of BIGINTs, a DOUBLE that DuckDB computes exactly: 0 against 1 / 1000001
        (
            f"SELECT CAST(x AS BIGINT) AS x FROM (SELECT {_BILLIONS})",  # noqa: S608
            f"SELECT {_BILLIONS} UNION ALL SELECT 1",
            "AVG(x)",
        ),
        # A DECIMAL SUM, exact, against one DOUBLE: 100.00 against 100.01
        (
            f"SELECT CAST(x AS DECIMAL(18, 2)) AS x FROM (SELECT {_TEN_MILLIONS} UNION ALL SELECT 100)",  # noqa: S608
            "SELECT 100.01::DOUBLE",
            "SUM(x)",
        ),
    ],
    ids=["avg_of_bigints", "decimal_against_double"],
)
def test_an_exact_side_s_summed_values_don_t_widen_the_tolerance(left: str, right: str, aggregate: str) -> None:
    """Only a floating-point SUM's or AVG's summed values carry rounding error, not an exact one's.

    https://github.com/ottogroup/koality/issues/676
    """
    conn = duckdb.connect()
    conn.execute(f"CREATE TABLE l AS SELECT x FROM ({left}) t(x)")  # noqa: S608
    conn.execute(f"CREATE TABLE r AS SELECT x FROM ({right}) t(x)")  # noqa: S608
    check = ReconciliationCheck("", None, "l", "r", "d", aggregate, lower_threshold=0, upper_threshold=0)

    assert check(conn)["RESULT"] == "FAIL"


def test_null_rows_don_t_widen_the_tolerance() -> None:
    """Only the values summed (not NULL, not 0) carry rounding error: a thousandth differs among a million NULLs."""
    conn = duckdb.connect()
    nulls = "UNION ALL SELECT NULL FROM range(1000000)"
    conn.execute(f"CREATE TABLE l AS SELECT x::DOUBLE AS x FROM (VALUES (1e9), (-1e9)) t(x) {nulls}")  # noqa: S608
    conn.execute(f"CREATE TABLE r AS SELECT x::DOUBLE AS x FROM (VALUES (1e9), (-1e9 + 0.001)) t(x) {nulls}")  # noqa: S608
    check = ReconciliationCheck("", None, "l", "r", "d", "SUM(x)", lower_threshold=0, upper_threshold=0)

    assert check(conn)["RESULT"] == "FAIL"


def test_a_side_staged_with_text_nulls_for_its_scale(monkeypatch: pytest.MonkeyPatch) -> None:
    """As a source may type a NULL (e.g. Snowflake's, staged as VARCHAR): no scale, not a binder error."""
    conn = duckdb.connect()
    conn.execute(
        "CREATE TABLE staged AS SELECT 3 AS koality_rows, 5.0::DOUBLE AS koality_value, "
        "NULL::VARCHAR AS koality_scale, NULL::VARCHAR AS koality_summed",
    )
    check = ReconciliationCheck("", None, "staged", "staged", "d", "COUNT(*)", upper_threshold=0)
    monkeypatch.setattr(check, "_remote", lambda _side: "staged")

    (row,) = conn.sql(check.assemble_query()).fetchall()

    assert row == (0.0,)


def test_an_expression_of_a_table_of_one_row() -> None:
    """Not an aggregate function: a pre-computed total's only row, as before the scale of a SUM or AVG."""
    conn = duckdb.connect()
    conn.execute("CREATE TABLE l AS SELECT 5.0::DOUBLE AS total; CREATE TABLE r AS SELECT 6.0::DOUBLE AS total")
    check = ReconciliationCheck("", None, "l", "r", "d", "total", upper_threshold=0)

    assert (check(conn)["VALUE"], check.status) == (pytest.approx(0.2), "FAIL")


def test_another_aggregate_s_tolerance_is_of_the_aggregates() -> None:
    """Not one SUM or AVG: its summed values aren't known, so the 1e-12 is of the aggregates, as documented."""
    result = _run_netting("", "first", "second", aggregate="SUM(x) * 1")

    assert result["RESULT"] == "FAIL"


@pytest.mark.parametrize("accessor", ["src", ""], ids=["fetched", "direct"])
def test_an_errored_side_in_another_database_shows_no_query(accessor: str) -> None:
    """Its diagnostics don't show the check's query, which would read the connection's own table, not the side's.

    https://github.com/ottogroup/koality/issues/723
    """
    left = {} if accessor else {"left_table": "src.orders"}
    conn, config = _across(accessor=accessor, aggregate_right="nofunc(revenue)", **left)

    (result,) = CheckExecutor(config, duckdb_client=conn, send_alerts=False).run()

    assert result["RESULT"] == "ERROR"
    assert result["DIAGNOSTICS"].keys() == {"description", "error"}
    assert "couldn't be computed at its source" in result["DIAGNOSTICS"]["error"]


def test_another_error_of_the_query_on_fetched_rows_stops_the_run(caplog: pytest.LogCaptureFixture) -> None:
    """DuckDB's, whatever the source's errors: e.g. a file it can't read (https://github.com/ottogroup/koality/issues/767).

    Once: not taken for the source's error again by its handler of the side's query.
    """
    conn, config = _across(
        aggregate_right="SUM({column:revenue}) + (SELECT COUNT(*) FROM read_parquet('missing.parquet'))",
    )
    executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)
    mart = executor.backend_of("mart")
    # Its rows are fetched, and its aggregate computed in DuckDB, at a source whose own errors don't tell
    mart.aggregates_like_duckdb = False  # ty: ignore[invalid-assignment]
    mart.parses_like_duckdb = False  # ty: ignore[invalid-assignment]

    with pytest.raises(DatabaseError, match="Failed to compute the aggregate of sales at mart") as raised:
        executor.run()
    assert type(raised.value) is DatabaseError
    assert isinstance(raised.value.__cause__, duckdb.IOException)
    assert caplog.text.count("Failed to compute the aggregate of sales at mart") == 1


# The issue's rows, in DuckDB and at the stand-in for BigQuery: 4 distinct values of status, 1 'ok', 2 below 'a'
TICKETS = (
    "SELECT * FROM (VALUES (DATE '2024-01-10', 'ok', 1), (DATE '2024-01-10', 'OK', 2), (DATE '2024-01-10', 'Ok', 3), "
    "(DATE '2024-01-10', 'no', 4)) v(d, status, amount)"
)


class _CollatedBigQuery(BigQueryBackend):
    """DuckDB standing in for BigQuery, whose `ds.tickets` has a case-insensitive `status` (NOCASE, as `und:ci`).

    Its INFORMATION_SCHEMA tells the collation if `reported`; its results arrive without it, as from BigQuery.
    """

    def __init__(self, duckdb_client: duckdb.DuckDBPyConnection, *, reported: bool) -> None:
        super().__init__(duckdb_client, "bq", None)
        self.reported = reported
        # The queries but INFORMATION_SCHEMA's
        self.sent: list[str] = []

    def query(self, sql: str) -> duckdb.DuckDBPyRelation:
        if "INFORMATION_SCHEMA.COLUMN_FIELD_PATHS" in sql:
            collation = "'und:ci'" if self.reported else "NULL"
            return self.duckdb_client.query(
                "SELECT * FROM (VALUES ('d', 'DATE', NULL), ('status', 'STRING', "  # noqa: S608
                f"{collation}), ('amount', 'INT64', NULL)) t(field_path, data_type, collation_name)",
            )
        if "INFORMATION_SCHEMA.COLUMNS" in sql:
            return self.duckdb_client.query(
                "SELECT column_name, data_type FROM information_schema.columns WHERE table_schema = 'ds' "
                "AND table_name = 'tickets' ORDER BY ordinal_position",
            )
        self.sent.append(sql)
        self.duckdb_client.execute(f"CREATE OR REPLACE TEMP TABLE {self.RESULT_TABLE} AS {sql.replace('`', '')}")
        relation = self.duckdb_client.table(self.RESULT_TABLE)
        for name, type_ in zip(relation.columns, relation.types, strict=True):
            if str(type_) == "VARCHAR":
                self.duckdb_client.execute(f'ALTER TABLE {self.RESULT_TABLE} ALTER "{name}" TYPE VARCHAR')
        return self.duckdb_client.table(self.RESULT_TABLE)


@pytest.mark.parametrize("reported", [True, False], ids=["collation reported", "collation not reported"])
def test_a_text_aggregate_of_a_side_with_a_collated_column_is_computed_in_duckdb(*, reported: bool) -> None:
    """A side at a source computing its own SQL whose table has a collated column, e.g. BigQuery's `und:ci`.

    Its aggregate reading that column is computed in DuckDB on its fetched rows, which compares exactly: 4 distinct
    values of 'ok', 'OK', 'Ok', 'no', not the collation's 2; one of other columns (`SUM(amount)`) still at the source
    (https://github.com/ottogroup/koality/issues/966). Without the collation in INFORMATION_SCHEMA (the control), the
    stand-in's case-insensitive values are those the side gets.
    """
    conn = duckdb.connect()
    conn.execute(f"ATTACH ':memory:' AS src; CREATE TABLE src.tickets AS {TICKETS}")
    conn.execute(
        "CREATE SCHEMA ds; CREATE TABLE ds.tickets AS SELECT d, status::VARCHAR COLLATE NOCASE AS status, amount "  # noqa: S608
        f"FROM ({TICKETS})",
    )
    aggregates = {
        "distinct_status": "COUNT(DISTINCT status)",
        "ok_status": "SUM(CASE WHEN status = 'ok' THEN 1 ELSE 0 END)",
        "below_a": "COUNT_IF(status < 'a')",
        "amount": "SUM(amount)",
    }
    checks = [
        {
            "check_type": "ReconciliationCheck",
            "left_table": "tickets",
            "right_table": "ds.tickets",
            "right_accessor": "bq",
            "name": name,
            "aggregate": aggregate,
            "difference": "absolute",
            "filters": {"day": {"column": "d", "value": "2024-01-10", "type": "date"}},
            "monitor_only": True,
        }
        for name, aggregate in aggregates.items()
    ]
    executor = CheckExecutor(_config("src", *checks), duckdb_client=conn, send_alerts=False)
    bigquery = _CollatedBigQuery(conn, reported=reported)
    executor._accessor_backends["bq"] = bigquery  # noqa: SLF001

    results = executor.run()

    assert not executor.check_errored, results
    values = {result["METRIC_NAME"]: result["VALUE"] for result in results}
    fetched = [sql.lstrip().startswith("SELECT") and "koality_rows" not in sql for sql in bigquery.sent]
    if reported:
        assert values == dict.fromkeys(aggregates, 0.0)
        assert fetched == [True, True, True, False]
    else:
        # 2, 3 and 0 at the source
        assert values == {"distinct_status": -2.0, "ok_status": 2.0, "below_a": -2.0, "amount": 0.0}
        assert fetched == [False, False, False, False]


def test_a_side_s_rows_are_fetched_with_only_the_columns_its_aggregate_and_filters_read() -> None:
    """Not all of them, which BigQuery bills (https://github.com/ottogroup/koality/issues/968); the values are the same.

    `*` only if the aggregate's columns can't be told, e.g. of a subquery.
    """
    conn = duckdb.connect()
    wide = f"SELECT *, repeat('x', 1000) AS note FROM ({TICKETS})"  # noqa: S608
    conn.execute(f"ATTACH ':memory:' AS src; CREATE TABLE src.tickets AS {wide}")
    conn.execute(
        "CREATE SCHEMA ds; CREATE TABLE ds.tickets AS SELECT d, status::VARCHAR COLLATE NOCASE AS status, amount, "  # noqa: S608
        f"note FROM ({wide})",
    )
    aggregates = {
        "distinct_status": ("COUNT(DISTINCT status)", "SELECT d, status FROM"),
        "ok_amount": ("""SUM(CASE WHEN "status" = 'ok' THEN amount ELSE 0 END)""", "SELECT amount, d, status FROM"),
        "qualified": ("COUNT(DISTINCT tickets.status)", "SELECT d, status FROM"),
        "unknown": ("COUNT(DISTINCT status) + (SELECT 0)", "SELECT * FROM"),
    }
    checks = [
        {
            "check_type": "ReconciliationCheck",
            "left_table": "tickets",
            "right_table": "ds.tickets",
            "right_accessor": "bq",
            "name": name,
            "aggregate": aggregate,
            "difference": "absolute",
            "filters": {"day": {"column": "d", "value": "2024-01-10", "type": "date"}},
            "monitor_only": True,
        }
        for name, (aggregate, _) in aggregates.items()
    ]
    executor = CheckExecutor(_config("src", *checks), duckdb_client=conn, send_alerts=False)
    bigquery = _CollatedBigQuery(conn, reported=True)
    executor._accessor_backends["bq"] = bigquery  # noqa: SLF001

    results = executor.run()

    assert not executor.check_errored, results
    assert {result["METRIC_NAME"]: result["VALUE"] for result in results} == dict.fromkeys(aggregates, 0.0)
    fetches = [sql.lstrip() for sql in bigquery.sent if "INFORMATION_SCHEMA" not in sql]
    assert [sql[: len(selected)] for sql, (_, selected) in zip(fetches, aggregates.values(), strict=True)] == [
        selected for _, selected in aggregates.values()
    ]
