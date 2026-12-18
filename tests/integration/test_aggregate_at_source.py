# Copyright (c) 2026 koality maintainers
"""`defaults.aggregate_at_source`: aggregate checks' values computed at the source instead of fetching their rows.

https://github.com/ottogroup/koality/issues/238 (the contract suite compares the values on every backend)
"""

import datetime as dt
from typing import Any

import duckdb
import pytest

from koality import utils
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
    assert query.count("* 1e0 / COUNT(*)") == 1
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


def test_a_failed_check_gets_its_diagnostics_from_its_rows_fetched_afterwards() -> None:
    """The results and diagnostics equal those from fetched rows; a passing run fetches no rows at all."""
    failing = {
        "check_type": "ValueSetCheck",
        "direction": "values_in_set",
        "check_column": "status",
        "value_set": ["x"],
        "lower_threshold": 1,
    }
    fetched = _executor(_config(failing, ROWS, aggregate_at_source=False)).run()

    executor = _executor(_config(failing, ROWS))
    queries: list[str] = []
    original = executor.backend.query

    def recording(sql: str) -> duckdb.DuckDBPyRelation:
        queries.append(sql)
        return original(sql)

    executor.backend.query = recording  # ty: ignore[invalid-assignment]
    aggregated = executor.run()

    assert aggregated == fetched
    assert aggregated[0]["DIAGNOSTICS"]["rows"] == [{"value": None, "count": 1}, {"value": "y", "count": 1}]
    # The aggregates, then the failed check's rows: only its column and the date filter's
    assert len(queries) == 2
    assert "koality_rows" in queries[0]
    assert queries[1].split("FROM")[0].split() == ["SELECT", "d,", "status"]

    passing = _executor(_config({**failing, "lower_threshold": 0}, ROWS))
    passing_queries: list[str] = []
    original_passing = passing.backend.query
    passing.backend.query = lambda sql: passing_queries.append(sql) or original_passing(sql)  # ty: ignore[invalid-assignment]
    passing.run()
    assert len(passing_queries) == 1


def test_a_failed_check_without_diagnostics_to_show_fetches_no_rows() -> None:
    """A failed CountCheck's rows explain nothing, so they aren't fetched: its result is the source's."""
    executor = _executor(_config({**ROWS, "lower_threshold": 10}))
    queries: list[str] = []
    original = executor.backend.query
    executor.backend.query = lambda sql: queries.append(sql) or original(sql)  # ty: ignore[invalid-assignment]

    (result,) = executor.run()

    assert (result["RESULT"], result["VALUE"], "DIAGNOSTICS" in result) == ("FAIL", 3, False)
    assert len(queries) == 1
    assert executor.checks[0].aggregate_table == "koality_aggregates_0"


def test_a_failed_check_s_keys_reach_keys_table() -> None:
    """With key columns, they're fetched with its rows, and keys_table gets them as from fetched rows."""
    check = {**NULLS, "upper_threshold": 0, "diagnostics": {"key_columns": ["k"]}}
    config = Config.model_validate(
        {
            **_config(check).model_dump(mode="json", exclude_unset=True),
            "defaults": {"table": "orders", "filters": DAY, "aggregate_at_source": True, "keys_table": "keys"},
        },
    )
    executor = _executor(config)

    executor.run()

    rows = executor.duckdb_client.execute('SELECT "KEYS" FROM src.keys ORDER BY 1').fetchall()
    assert rows == [('{"k": "a"}',)]


@pytest.mark.parametrize("aggregate_at_source", [True, False])
def test_a_failed_check_with_an_expression_filter_column_gets_its_diagnostics(aggregate_at_source: bool) -> None:  # noqa: FBT001
    """Its rows are fetched with the columns the expression reads, on which its query and diagnostics compute it.

    https://github.com/ottogroup/koality/issues/758, and fetched to run the check
    (https://github.com/ottogroup/koality/issues/765)
    """
    shop = {"shop": {"column": "upper(k)", "value": "A", "type": "identifier"}}
    keyed = {**NULLS, "upper_threshold": 0, "diagnostics": {"key_columns": ["amount"]}}
    pattern = {"check_type": "RegexMatchCheck", "check_column": "status", "regex_to_match": "y", "lower_threshold": 1}
    config = Config.model_validate(
        {
            **_config(keyed, pattern).model_dump(mode="json", exclude_unset=True),
            "defaults": {"table": "orders", "filters": {**DAY, **shop}, "aggregate_at_source": aggregate_at_source},
        },
    )

    nulls, regex = _executor(config).run()

    assert [(result["RESULT"], result["VALUE"]) for result in (nulls, regex)] == [("FAIL", 0.5), ("FAIL", 0)]
    assert nulls["DIAGNOSTICS"] == {"description": "Failing rows", "keys": [{"amount": 5.0}]}
    assert regex["DIAGNOSTICS"]["rows"] == [{"value": None, "count": 1}, {"value": "x", "count": 1}]


def test_rows_that_can_t_be_fetched_leave_the_result_without_diagnostics(caplog: pytest.LogCaptureFixture) -> None:
    """The check's result stands; a warning says why it has no diagnostics."""
    failing = {
        "check_type": "ValueSetCheck",
        "direction": "values_in_set",
        "check_column": "status",
        "value_set": ["x"],
        "lower_threshold": 1,
    }
    executor = _executor(_config(failing))
    original = executor.backend.query

    def failing_fetch(sql: str) -> duckdb.DuckDBPyRelation:
        if "koality_rows" not in sql:
            msg = "IO Error: connection lost"
            raise duckdb.IOException(msg)
        return original(sql)

    executor.backend.query = failing_fetch  # ty: ignore[invalid-assignment]
    with caplog.at_level("WARNING"):
        (result,) = executor.run()

    assert (result["RESULT"], "DIAGNOSTICS" in result) == ("FAIL", False)
    assert executor.checks[0].aggregate_table == "koality_aggregates_0"
    assert "Could not fetch rows for the diagnostics" in caplog.text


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


def test_only_the_checks_whose_aggregate_fails_fetch_rows(caplog: pytest.LogCaptureFixture) -> None:
    """The others of their table and filters stay computed at the source.

    https://github.com/ottogroup/koality/issues/559
    """
    sums = [{"check_type": "SumCheck", "check_column": column, "upper_threshold": 100} for column in ("status", "k")]
    maximum = {"check_type": "MaxCheck", "check_column": "amount", "upper_threshold": 100}
    executor = _executor(_config(NULLS, *sums, ROWS, maximum))
    queries: list[str] = []
    original = executor.backend.query
    executor.backend.query = lambda sql: queries.append(sql) or original(sql)  # ty: ignore[invalid-assignment]

    with caplog.at_level("WARNING"):
        results = executor.run()

    assert [r["RESULT"] for r in results] == ["SUCCESS", "ERROR", "ERROR", "SUCCESS", "SUCCESS"]
    assert [check.aggregate_table is not None for check in executor.checks] == [True, False, False, True, True]
    # The failing checks' columns only
    (fetch,) = [query for query in queries if "koality_rows" not in query]
    assert "SELECT d, k, status\n" in fetch
    # A warning per error, naming its checks
    assert "Could not compute aggregates at the source for orders, fetching rows for status_sum, k_sum:" in caplog.text


def test_a_source_that_can_t_count_the_rows_isn_t_split_up(caplog: pytest.LogCaptureFixture) -> None:
    """E.g. the source is gone: every part would fail, so all the checks fetch rows after one more query."""
    maximum = {"check_type": "MaxCheck", "check_column": "amount", "upper_threshold": 100}
    executor = _executor(_config(NULLS, ROWS, maximum, MEDIAN))
    queries: list[str] = []
    original = executor.backend.query

    def failing(sql: str) -> duckdb.DuckDBPyRelation:
        if "koality_rows" in sql:
            queries.append(sql)
            msg = "IO Error: connection lost"
            raise duckdb.IOException(msg)
        return original(sql)

    executor.backend.query = failing  # ty: ignore[invalid-assignment]
    with caplog.at_level("WARNING"):
        executor.run()

    assert len(queries) == 2
    assert all(check.aggregate_table is None for check in executor.checks)
    assert caplog.text.count("Could not compute aggregates at the source") == 1


def test_parts_that_all_fail_are_split_only_so_far(caplog: pytest.LogCaptureFixture) -> None:
    """E.g. a timeout of every aggregate query, though the rows can be counted: not a query per aggregate."""
    checks = [
        {"check_type": check_type, "check_column": column, "upper_threshold": 1e9}
        for check_type in ("MaxCheck", "MinCheck", "SumCheck", "AverageCheck")
        for column in ("amount", "status")
        if not (column == "status" and check_type in ("SumCheck", "AverageCheck"))
    ] + [NULLS, {**NULLS, "check_column": "k"}, {**NULLS, "check_column": "amount"}, ROWS]
    executor = _executor(_config(*checks))
    queries: list[str] = []
    original = executor.backend.query

    def timing_out(sql: str) -> duckdb.DuckDBPyRelation:
        if "koality_value" in sql:
            queries.append(sql)
            msg = "Invalid Error: canceling statement due to statement timeout"
            raise duckdb.InvalidInputException(msg)
        return original(sql)

    executor.backend.query = timing_out  # ty: ignore[invalid-assignment]
    with caplog.at_level("INFO"):
        executor.run()

    aggregates = len({check.name for check in executor.checks})
    assert aggregates == 10
    # The combined query and at most twice as many failing parts as halvings (and the split under way), not 2n - 2
    assert len(queries) <= 1 + 2 * aggregates.bit_length() + 1 < 1 + 2 * aggregates - 2
    assert all(check.aggregate_table is None for check in executor.checks)
    assert "running them in parts: Invalid Error: canceling statement" in caplog.text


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
    """A table that can't be looked up fails as when fetching its rows, not with the lookup's own error.

    Its binder error is its checks' error, as without a database_accessor (https://github.com/ottogroup/koality/issues/766).
    """
    executor = _executor(_config(NULLS))
    _broken_view(executor)

    (result,) = executor.run()

    assert result["RESULT"] == "ERROR"
    assert "the rows of orders couldn't be fetched: Binder Error" in str(executor.checks[0].message)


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


def test_a_missing_table_a_backend_wraps_stops_the_run(caplog: pytest.LogCaptureFixture) -> None:
    """In a DatabaseError (see `Backend`): no fallback to fetching rows (https://github.com/ottogroup/koality/issues/579)."""
    executor = _executor(_config({**NULLS, "table": "nope"}))
    original = executor.backend.query
    queries = []

    def wrapping(sql: str) -> duckdb.DuckDBPyRelation:
        queries.append(sql)
        try:
            return original(sql)
        except duckdb.Error as e:
            msg = "Could not read the source"
            raise DatabaseError(msg) from e

    executor.backend.query = wrapping  # ty: ignore[invalid-assignment]

    with pytest.raises(DatabaseError, match="Failed to compute aggregates at the source for nope"):
        executor.run()

    assert "fetching rows" not in caplog.text
    assert len(queries) == 1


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

    assert result["VALUE"] == pytest.approx(1 / 3)
    assert executor.checks[0].aggregate_table is None


def test_a_regex_of_a_column_that_isn_t_text_names_the_cast() -> None:
    """Its aggregate fails at the source, and its fetched rows give the error naming `cast: VARCHAR`.

    https://github.com/ottogroup/koality/issues/592
    """
    regex = {
        "check_type": "RegexMatchCheck",
        "check_column": "d",
        "regex_to_match": "^2024-01-10$",
        "lower_threshold": 1,
    }
    executor = _executor(_config(regex, {**regex, "cast": "VARCHAR"}))

    errored, cast = executor.run()

    assert errored["RESULT"] == "ERROR"
    assert "d is DATE, not text, which a regex matches: set `cast: VARCHAR`" in executor.checks[0].message
    # Cast in DuckDB at the source
    assert (cast["RESULT"], cast["VALUE"]) == ("SUCCESS", 1.0)
    assert executor.checks[1].aggregate_table is not None


def test_explain_shows_the_aggregate_queries() -> None:
    """In place of the fetch query of a table whose checks are all computed at the source."""
    explanation = explain(_config(NULLS, ROWS))

    [fetch] = explanation["fetch_queries"]
    assert fetch["table"] == "orders (aggregates, as koality_aggregates_0)"
    assert "COUNT(*) AS koality_rows" in fetch["query"]
    assert "koality_value_0 AS status_null_ratio" in explanation["checks"][0]["query"]


def test_the_source_s_value_and_result_stand_when_the_rows_differ() -> None:
    """E.g. rows changed between the two queries: the rows only give diagnostics."""
    failing = {
        "check_type": "ValueSetCheck",
        "direction": "values_in_set",
        "check_column": "status",
        "value_set": ["x"],
        "lower_threshold": 1,
    }
    executor = _executor(_config(failing))
    original = executor.backend.query

    def changed_rows(sql: str) -> duckdb.DuckDBPyRelation:
        if "koality_rows" not in sql:
            # The rows fetched afterwards all meet the check
            sql = sql.replace('FROM "src"."orders"', """FROM (SELECT * FROM "src"."orders" WHERE status = 'x') AS o""")
        return original(sql)

    executor.backend.query = changed_rows  # ty: ignore[invalid-assignment]
    (result,) = executor.run()

    assert (result["VALUE"], result["RESULT"]) == (pytest.approx(1 / 3), "FAIL")
    assert "DIAGNOSTICS" not in result
    assert executor.checks[0].aggregate_table == "koality_aggregates_0"


def test_the_message_lists_the_diagnostics_before_extra_info() -> None:
    """As for a check on fetched rows."""
    failing = {
        "check_type": "ValueSetCheck",
        "direction": "values_in_set",
        "check_column": "status",
        "value_set": ["x"],
        "lower_threshold": 1,
        "extra_info": "See the runbook.",
    }
    fetched = _executor(_config(failing, aggregate_at_source=False))
    fetched.run()
    aggregated = _executor(_config(failing))

    aggregated.run()

    assert aggregated.checks[0].message == fetched.checks[0].message
    assert aggregated.checks[0].message.endswith("Values not in the set: NULL (1), 'y' (1). See the runbook.")


def test_a_rolling_check_gets_its_window_s_query_and_diagnostics() -> None:
    """Its own query over its window's days, apart from the day's checks; on failure, its window's rows' diagnostics."""
    rolling = {
        "check_type": "RollingValuesInSetCheck",
        "check_column": "status",
        "value_set": ["x"],
        "rolling_days": 1,
        "lower_threshold": 1,
    }
    checks = create_checks(_config(rolling, NULLS))
    staging = aggregate_staging(checks, DuckDBBackend(duckdb.connect(), "src", None))

    assert [check.aggregate_table for check in checks] == ["koality_aggregates_0", "koality_aggregates_1"]
    rolling_query = staging["koality_aggregates_0"][0]()
    assert "BETWEEN DATE '2024-01-09' AND DATE '2024-01-10'" in rolling_query

    fetched = _executor(_config(rolling, aggregate_at_source=False)).run()
    aggregated = _executor(_config(rolling)).run()

    assert aggregated == fetched
    assert aggregated[0]["VALUE"] == pytest.approx(1 / 4)
    assert aggregated[0]["DIAGNOSTICS"]["rows"] == [{"value": None, "count": 2}, {"value": "y", "count": 1}]


@pytest.mark.parametrize("aggregate_at_source", [False, True], ids=["fetched", "at the source"])
def test_a_rolling_check_with_an_empty_window_is_missing_data(aggregate_at_source: bool) -> None:  # noqa: FBT001
    """Also next to a longer window with rows, and the same with and without the setting.

    https://github.com/ottogroup/koality/issues/390
    """
    window = {"check_type": "RollingValuesInSetCheck", "check_column": "status", "value_set": ["x"]}
    short = {**window, "rolling_days": 1, "lower_threshold": 0}
    long = {**window, "check_column": "k", "value_set": ["a"], "rolling_days": 5, "lower_threshold": 0}
    config = Config.model_validate(
        {
            "name": "aggregates",
            "database_setup": "",
            "database_accessor": "src",
            "defaults": {
                "table": "orders",
                "filters": {"day": {"column": "d", "value": "2024-01-12", "type": "date"}},
                "aggregate_at_source": aggregate_at_source,
            },
            "check_bundles": [{"name": "b", "checks": [short, long]}],
        },
    )

    short_result, long_result = _executor(config).run()

    assert (short_result["METRIC_NAME"], short_result["DATE"]) == ("data_exists", "2024-01-12")
    assert (long_result["METRIC_NAME"], long_result["RESULT"]) == ("k_rolling_values_in_set_ratio", "SUCCESS")


@pytest.mark.parametrize("interrupted", ["aggregates", "diagnostics rows"])
def test_an_interrupted_query_stops_the_run(interrupted: str) -> None:
    """It isn't a failure to fall back from (https://github.com/ottogroup/koality/issues/393)."""
    failing = {
        "check_type": "ValueSetCheck",
        "direction": "values_in_set",
        "check_column": "status",
        "value_set": ["x"],
        "lower_threshold": 1,
    }
    executor = _executor(_config(failing))
    original = executor.backend.query

    def interrupting(sql: str) -> duckdb.DuckDBPyRelation:
        if ("koality_rows" in sql) == (interrupted == "aggregates"):
            msg = "INTERRUPT Error: Interrupted!"
            raise duckdb.InterruptException(msg)
        return original(sql)

    executor.backend.query = interrupting  # ty: ignore[invalid-assignment]

    with pytest.raises(duckdb.InterruptException):
        executor.run()


def test_an_interruption_a_backend_wraps_stops_the_run() -> None:
    """A backend may raise a DatabaseError from it (see `Backend`) (https://github.com/ottogroup/koality/issues/393)."""
    executor = _executor(_config(NULLS))
    original = executor.backend.query

    def interrupting(sql: str) -> duckdb.DuckDBPyRelation:
        if "koality_rows" in sql:
            msg = "Could not read the source"
            raise DatabaseError(msg) from duckdb.InterruptException("INTERRUPT Error: Interrupted!")
        return original(sql)

    executor.backend.query = interrupting  # ty: ignore[invalid-assignment]

    with pytest.raises(DatabaseError) as raised:
        executor.run()

    assert isinstance(raised.value.__cause__, duckdb.InterruptException)


def test_an_interrupted_binding_stops_the_validation() -> None:
    """It isn't a query that doesn't bind (https://github.com/ottogroup/koality/issues/393,
    https://github.com/ottogroup/koality/issues/650).
    """  # noqa: D205
    executor = _executor(_config(NULLS))

    def interrupting(table: str) -> list[str]:
        msg = f"INTERRUPT Error: Interrupted! ({table})"
        raise duckdb.InterruptException(msg)

    executor.backend.bind = interrupting  # ty: ignore[invalid-assignment]

    with pytest.raises(duckdb.InterruptException):
        executor.find_missing_columns()


def _spied_lookups(monkeypatch: pytest.MonkeyPatch) -> tuple[list[str], list[str]]:
    """Return the tables described and the SQL bound to look up column types, as they're looked up."""
    described: list[str] = []
    bound: list[str] = []
    describe, bind = utils._described, utils._bind_type  # noqa: SLF001

    def spied_describe(client: duckdb.DuckDBPyConnection, table_ref: str) -> dict[str, list[str]] | None:
        described.append(table_ref)
        return describe(client, table_ref)

    def spied_bind(client: duckdb.DuckDBPyConnection, column: str, table_ref: str) -> str | None:
        bound.append(f"{column} FROM {table_ref}")
        return bind(client, column, table_ref)

    monkeypatch.setattr(utils, "_described", spied_describe)
    monkeypatch.setattr(utils, "_bind_type", spied_bind)
    return described, bound


@pytest.mark.parametrize("aggregate_at_source", [True, False])
def test_column_types_are_looked_up_once_a_table(monkeypatch: pytest.MonkeyPatch, *, aggregate_at_source: bool) -> None:
    """A table's columns' types come from one look-up of it, not one per check, column or day.

    At the source from the query that finds its reference; none of a table whose rows aren't staged, as a check
    computed at the source reads its staged aggregate (https://github.com/ottogroup/koality/issues/892).
    """
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    columns = ", ".join(f"(i * {k + 3} % 100)::DOUBLE AS w{k}" for k in range(8))
    conn.execute(
        f"CREATE TABLE src.wide AS SELECT DATE '2024-01-08' + (i % 3)::INT AS d, {columns} FROM range(30) t(i)",  # noqa: S608
    )
    types = ["AverageCheck", "MaxCheck", "MinCheck", "SumCheck"]
    config = Config.model_validate(
        {
            "name": "types",
            "database_setup": "",
            "database_accessor": "src",
            "defaults": {"table": "wide", "filters": DAY, "aggregate_at_source": aggregate_at_source},
            "check_bundles": [
                {
                    "name": "b",
                    "checks": [
                        {
                            "check_type": types[k % 4],
                            "check_column": f"w{k}",
                            "lower_threshold": -1,
                            "upper_threshold": 1e6,
                        }
                        for k in range(8)
                    ],
                },
            ],
        },
    )
    described, bound = _spied_lookups(monkeypatch)
    found: list[str] = []
    exists = DuckDBBackend._table_exists  # noqa: SLF001

    def spied_exists(backend: DuckDBBackend, table_ref: str, *, keep_types: bool = False) -> bool:
        found.append(table_ref)
        return exists(backend, table_ref, keep_types=keep_types)

    monkeypatch.setattr(DuckDBBackend, "_table_exists", spied_exists)
    days = [dt.date(2024, 1, 8), dt.date(2024, 1, 9), dt.date(2024, 1, 10)]

    results = CheckExecutor(config, duckdb_client=conn, send_alerts=False).run(days)

    assert [result["RESULT"] for result in results] == ["SUCCESS"] * 24
    assert bound == []
    # Its reference, and with it its columns' types at the source, once for the run's days
    assert found == ['"src"."wide"']
    if aggregate_at_source:
        assert described == []
    else:
        # Its staged rows, once a day
        assert len(described) == len(days)
        assert all(table.endswith('.main."wide"') for table in described)


def test_more_than_a_thousand_identifier_values_are_one_query() -> None:
    """Not a query per value: DuckDB's parser refused the sum of a term per value from 996 values.

    https://github.com/ottogroup/koality/issues/893
    """
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    conn.execute(
        "CREATE TABLE src.orders AS SELECT DATE '2024-01-10' AS d, 'S' || (i % 1200) AS k FROM range(3600) r(i)",
    )
    shops = {"shop": {"column": "k", "type": "identifier", "each": True, "value": [f"S{i}" for i in range(1201)]}}
    executor = CheckExecutor(_config({**ROWS, "filters": shops}), duckdb_client=conn, send_alerts=False)
    queries: list[str] = []
    query = executor.backend.query

    def counted(sql: str) -> duckdb.DuckDBPyRelation:
        queries.append(sql)
        return query(sql)

    executor.backend.query = counted  # ty: ignore[invalid-assignment]

    results = executor.run()

    assert [result.get("VALUE") for result in results] == [3] * 1200 + [None]
    assert results[-1]["METRIC_NAME"] == "data_exists"
    assert len([sql for sql in queries if "koality_rows" in sql]) == 1
