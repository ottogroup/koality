# Copyright (c) 2026 koality maintainers
"""`defaults.aggregate_at_source`: aggregate checks' values computed at the source instead of fetching their rows.

https://github.com/ottogroup/koality/issues/238 (the contract suite compares the values on every backend)
"""

from typing import Any

import duckdb
import pytest

from koality.backends import DuckDBBackend
from koality.exceptions import DatabaseError
from koality.executor import CheckExecutor, aggregate_staging, create_checks, data_requirements
from koality.explain import explain
from koality.models import Config

pytestmark = pytest.mark.integration

ORDERS = """
CREATE TABLE src.orders AS SELECT * FROM (VALUES
    (DATE '2024-01-10', NULL, 'a', 5.0),
    (DATE '2024-01-10', 'x', 'a', 15.0),
    (DATE '2024-01-10', 'y', 'b', NULL),
    (DATE '2024-01-09', NULL, 'c', 1.0)
) v(d, status, k, amount);
"""

DAY = {"day": {"column": "d", "value": "2024-01-10", "type": "date"}}
NULLS = {"check_type": "NullRatioCheck", "check_column": "status", "upper_threshold": 0.5}
ROWS = {"check_type": "CountCheck", "check_column": "*", "lower_threshold": 1}
MEDIAN = {"check_type": "QuantileCheck", "check_column": "amount", "quantile": 0.5, "lower_threshold": 0}


def _config(*checks: dict[str, Any], aggregate_at_source: bool = True) -> Config:
    return Config.model_validate(
        {
            "name": "aggregates",
            "database_setup": "",
            "database_accessor": "src",
            "defaults": {"table": "orders", "filters": DAY, "aggregate_at_source": aggregate_at_source},
            "check_bundles": [{"name": "b", "checks": list(checks)}],
        },
    )


def _executor(config: Config) -> CheckExecutor:
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    conn.execute(ORDERS)
    return CheckExecutor(config, duckdb_client=conn, send_alerts=False)


def test_one_query_per_table_and_filters_each_aggregate_once() -> None:
    """Checks of the same table and filters share a query; the same aggregate is one column."""
    checks = create_checks(_config(NULLS, {**NULLS, "upper_threshold": 1, "metric_name": "again"}, ROWS, MEDIAN))
    backend = DuckDBBackend(duckdb.connect(), "src", None)

    staging = aggregate_staging(checks, backend)

    assert list(staging) == ["koality_aggregates_0"]
    make_query, members = staging["koality_aggregates_0"]
    query = make_query()
    assert members == checks[:3]
    assert [check.aggregate_column for check in checks] == ["koality_value_0", "koality_value_0", "koality_value_1", ""]
    assert query.count("COUNTIF") == 1
    assert "koality_rows" in query
    assert 'FROM "src"."orders"' in query
    assert "WHERE (CAST(d AS DATE) = DATE '2024-01-10')" in query


def test_only_the_other_checks_rows_are_fetched() -> None:
    """A table whose checks are all computed at the source isn't fetched; with another check, its columns only."""
    checks = create_checks(_config(NULLS, MEDIAN, {**ROWS, "table": "events"}))
    aggregate_staging(checks, DuckDBBackend(duckdb.connect(), "src", None))

    requirements = data_requirements(checks)

    assert list(requirements) == ["orders"]
    assert requirements["orders"]["columns"] == {"amount", "d"}


def test_a_run_gives_the_same_results_and_no_diagnostics() -> None:
    """The values and results equal those from fetched rows; a failed aggregated check has no diagnostics."""
    failing = {"check_type": "ValuesInSetCheck", "check_column": "status", "value_set": ["x"], "lower_threshold": 1}
    fetched = _executor(_config(failing, ROWS, MEDIAN, aggregate_at_source=False)).run()

    executor = _executor(_config(failing, ROWS, MEDIAN))
    aggregated = executor.run()

    assert [(r["VALUE"], r["RESULT"]) for r in aggregated] == [(r["VALUE"], r["RESULT"]) for r in fetched]
    assert "DIAGNOSTICS" in fetched[0]
    assert "DIAGNOSTICS" not in aggregated[0]
    assert [check.aggregate_table for check in executor.checks] == [
        "koality_aggregates_0",
        "koality_aggregates_0",
        None,
    ]


def test_missing_data_from_the_row_count() -> None:
    """A day without rows is missing data, as for fetched rows."""
    (result,) = _executor(_config({**NULLS, "filters": {"day": {"value": "2024-02-01"}}})).run()

    assert (result["METRIC_NAME"], result["TABLE"]) == ("data_exists", "orders")


def test_a_failing_aggregate_query_falls_back_to_fetched_rows(caplog: pytest.LogCaptureFixture) -> None:
    """E.g. a function the source lacks: the checks' rows are fetched instead, and they run as without the setting."""
    executor = _executor(_config(NULLS, ROWS))
    original = executor.backend.query

    def failing(sql: str) -> duckdb.DuckDBPyRelation:
        if "koality_rows" in sql:
            msg = "Binder Error: no such function"
            raise duckdb.BinderException(msg)
        return original(sql)

    executor.backend.query = failing  # ty: ignore[invalid-assignment]
    with caplog.at_level("WARNING"):
        results = executor.run()

    assert [r["RESULT"] for r in results] == ["SUCCESS", "SUCCESS"]
    assert all(check.aggregate_table is None for check in executor.checks)
    assert "fetching rows" in caplog.text


def test_a_backends_database_error_falls_back_to_fetched_rows() -> None:
    """A backend may raise a DatabaseError instead of a duckdb.Error (see `Backend`)."""
    executor = _executor(_config(NULLS))
    original = executor.backend.query

    def failing(sql: str) -> duckdb.DuckDBPyRelation:
        if "koality_rows" in sql:
            msg = "no such function"
            raise DatabaseError(msg)
        return original(sql)

    executor.backend.query = failing  # ty: ignore[invalid-assignment]
    (result,) = executor.run()

    assert result["RESULT"] == "SUCCESS"
    assert executor.checks[0].aggregate_table is None


def _broken_view(executor: CheckExecutor) -> None:
    """Make `orders` a view of a column its table no longer has, which a lookup of the view (`table_ref`) fails."""
    client = executor.duckdb_client
    client.execute("CREATE TABLE src.base AS SELECT * FROM src.orders")
    client.execute("DROP TABLE src.orders")
    client.execute("CREATE VIEW src.orders AS SELECT d, status FROM src.base")
    client.execute("ALTER TABLE src.base DROP COLUMN status")


def test_a_broken_view_is_the_fetchs_error() -> None:
    """A table that can't be looked up stops the run as when fetching its rows, not with the lookup's own error."""
    executor = _executor(_config(NULLS))
    _broken_view(executor)

    with pytest.raises(DatabaseError, match="Failed to load data for table orders"):
        executor.run()


def test_explain_connected_shows_a_broken_views_error() -> None:
    """As its plan_error, as for a fetch query, instead of failing the explanation."""
    config = _config(NULLS)
    executor = _executor(config)
    _broken_view(executor)

    [fetch] = explain(config, executor)["fetch_queries"]

    assert fetch["table"] == "orders (aggregates, as koality_aggregates_0)"
    assert fetch["query"] is None
    assert "status" in fetch["plan_error"]


def test_a_missing_table_stops_the_run() -> None:
    """As when fetching its rows."""
    executor = _executor(_config({**NULLS, "table": "nope"}))

    with pytest.raises(DatabaseError, match="aggregates at the source for nope"):
        executor.run()


def test_without_a_database_accessor_the_setting_changes_nothing() -> None:
    """The checks read the source directly then, so there are no rows to save fetching."""
    conn = duckdb.connect()
    conn.execute(ORDERS.replace("src.orders", "orders"))
    config = Config.model_validate(
        {
            "name": "direct",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {"table": "orders", "filters": DAY, "aggregate_at_source": True},
            "check_bundles": [{"name": "b", "checks": [NULLS]}],
        },
    )
    executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)

    (result,) = executor.run()

    assert result["VALUE"] == 0.333
    assert executor.checks[0].aggregate_table is None


def test_explain_shows_the_aggregate_queries() -> None:
    """In place of the fetch query of a table whose checks are all computed at the source."""
    explanation = explain(_config(NULLS, ROWS))

    [fetch] = explanation["fetch_queries"]
    assert fetch["table"] == "orders (aggregates, as koality_aggregates_0)"
    assert "COUNT(*) AS koality_rows" in fetch["query"]
    assert "koality_value_0 AS status_null_ratio" in explanation["checks"][0]["query"]
