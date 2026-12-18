# Copyright (c) 2026 koality maintainers
"""An executor that isn't closed, and its connection, are freed with its last reference, without a garbage collection.

Its checks' errors and the executor's are kept without their tracebacks, whose frames would keep the executor in a
reference cycle, and its DuckDB connection's dozens of threads with it, until a full collection
(https://github.com/ottogroup/koality/issues/943). The tests disable the collector: only reference counting frees.
"""

import datetime as dt
import gc
import logging
import threading
import weakref
from collections.abc import Callable, Iterator
from typing import Any, ClassVar

import duckdb
import pytest

from koality.exceptions import DatabaseError, detached
from koality.executor import CheckExecutor
from koality.explain import explain
from koality.models import Config
from tests.integration.test_alerts import Webhook

pytestmark = pytest.mark.integration

#: As text, the largest value is '9' and the smallest '10': a MaxCheck of `x` is an ERROR. `v` and `w` are VARIANTs,
#: whose numbers koality reads in a check's SQL (`koality.variant`)
ROWS = """CREATE TABLE {table} AS
    SELECT DATE '2024-01-10' - day::INT AS d, x, x::INT AS n, 'shop' || (x::INT % 2) AS shop,
        IF(x = '9', 1e30::DOUBLE::VARIANT, x::INT::VARIANT) AS v, IF(x = '9', NULL, x::DOUBLE::VARIANT) AS w
    FROM (VALUES ('9'), ('10'), ('100')) v(x), range(3) days(day)"""
DAY = {"d": {"column": "d", "value": "2024-01-10", "type": "date"}}
EACH = {**DAY, "shop": {"column": "shop", "value": "*", "type": "identifier", "each": True}}
#: A date filter of a column that isn't one: an error of the data, found fetching the rows
NOT_A_DATE = {"d": {"column": "x", "value": "2024-01-10", "type": "date"}}
#: A filter of a column the table doesn't have: an error of the SQL, found binding the rows' fetch
MISSPELLED = {"d": {"column": "nope", "value": "2024-01-10", "type": "date"}}


def _of(check_type: str, column: str, **options: Any) -> dict[str, Any]:  # noqa: ANN401
    return {
        "check_type": check_type,
        "table": "t",
        "check_column": column,
        "filters": DAY,
        "upper_threshold": 100,
        **options,
    }


COUNT = _of("CountCheck", "*")
TEXT_MAX = _of("MaxCheck", "x")
FRESHNESS = {"check_type": "FreshnessCheck", "table": "t", "unit": "hours", "upper_threshold": 48}
VARIANT_CONDITION = {
    "check_type": "ConditionCheck",
    "name": "c",
    "table": "t",
    "condition": "v > w * 0.5",
    # Of a row whose VARIANT holds a number beyond a DECIMAL, whose comparisons koality rewrites
    "filters": {**DAY, "x": {"column": "x", "value": "9"}},
    "lower_threshold": 0,
}
TEXT_RECONCILIATION = {
    "check_type": "ReconciliationCheck",
    "name": "r",
    "left_table": "t",
    "right_table": "t",
    "aggregate": "MAX(x)",
    "upper_threshold": 0,
}


@pytest.fixture
def no_collection(caplog: pytest.LogCaptureFixture) -> Iterator[None]:
    """Run the test without Python's cyclic garbage collector, so only reference counting frees objects.

    Nor koality's debug records, which pytest keeps until the test's end, with a traceback (`exc_info`) of a run's stop.
    """
    caplog.set_level(logging.INFO, logger="koality")
    gc.collect()
    gc.disable()
    yield
    gc.enable()


@pytest.fixture
def hook() -> Iterator[Webhook]:
    """Serve a `Webhook` that answers 400, which isn't tried again, while the test runs."""
    server = Webhook()
    server.status = 400
    thread = threading.Thread(target=server.server.serve_forever, daemon=True)
    thread.start()
    yield server
    server.server.shutdown()
    server.server.server_close()


def _executor(*checks: dict[str, Any], accessor: str = "src", **defaults: Any) -> CheckExecutor:  # noqa: ANN401
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    conn.execute(ROWS.format(table="src.t" if accessor else "t"))
    config = Config.model_validate(
        {
            "name": "cycles",
            "database_setup": "",
            "database_accessor": accessor,
            "defaults": defaults,
            "check_bundles": [{"name": "b", "checks": list(checks)}],
        },
    )
    return CheckExecutor(config, duckdb_client=conn, send_alerts="alerts" in defaults)


def _freed(make: Callable[[], CheckExecutor], act: Callable[[CheckExecutor], object]) -> bool:
    """Return whether the executor `make` returns and its connection are freed once `act` is done and it's deleted."""
    executor = make()
    act(executor)
    refs = [weakref.ref(executor), weakref.ref(executor.duckdb_client)]
    del executor
    return all(ref() is None for ref in refs)


def _run(executor: CheckExecutor) -> list[dict]:
    return executor.run()


def _stops(executor: CheckExecutor, cause: type[Exception] = duckdb.CatalogException) -> None:
    """Run `executor`, which stops with a DatabaseError caused by a `cause`, by default of a missing table."""
    try:
        executor.run()
    except DatabaseError as e:
        # Its type only: the error itself, kept in this frame, would keep the frame its traceback has
        raised = type(e.__cause__)
    else:
        pytest.fail("The run didn't stop")
    assert issubclass(raised, cause)


def _lost(sql: str) -> None:
    """Bind `sql` as a source whose connection is lost."""
    msg = f"IO Error: Connection refused ({len(sql)})"
    raise duckdb.IOException(msg)


class _Tracked(CheckExecutor):
    """An executor whose instances are known, also one whose constructor raised."""

    instances: ClassVar[weakref.WeakSet[CheckExecutor]] = weakref.WeakSet()

    def __init__(self, *args: Any, **kwargs: Any) -> None:  # noqa: ANN401
        _Tracked.instances.add(self)
        super().__init__(*args, **kwargs)


@pytest.mark.usefixtures("no_collection")
@pytest.mark.parametrize(
    ("checks", "defaults", "results"),
    [
        pytest.param([COUNT], {}, ["SUCCESS"], id="passing"),
        pytest.param([TEXT_MAX], {"database_accessor": ""}, ["ERROR"], id="check-error"),
        pytest.param([TEXT_MAX], {}, ["ERROR"], id="check-error-fetched"),
        pytest.param([TEXT_MAX], {"aggregate_at_source": True}, ["ERROR"], id="check-error-at-source"),
        pytest.param([_of("MaxCheck", "nope")], {"database_accessor": ""}, ["ERROR"], id="missing-column"),
        pytest.param(
            [_of("MaxCheck", "n", filters=NOT_A_DATE), COUNT],
            {},
            ["ERROR", "SUCCESS"],
            id="data-error-of-a-fetch",
        ),
        pytest.param(
            [_of("MaxCheck", "n", filters=MISSPELLED), COUNT],
            {},
            ["ERROR", "SUCCESS"],
            id="sql-error-of-a-fetch",
        ),
        pytest.param(
            [_of("SumCheck", "x"), COUNT],
            {"aggregate_at_source": True},
            ["ERROR", "SUCCESS"],
            id="aggregate-failing-at-source",
        ),
        pytest.param([{**FRESHNESS, "check_column": "nope"}], {}, ["ERROR"], id="source-query-error"),
        pytest.param([TEXT_RECONCILIATION], {}, ["ERROR"], id="two-table-side-error"),
        pytest.param([VARIANT_CONDITION], {}, ["SUCCESS"], id="variant-condition"),
        pytest.param([_of("MaxCheck", "x", filters=EACH)], {}, ["ERROR", "ERROR"], id="each-distinct-error"),
        pytest.param([{**COUNT, "table": "nope"}], {"aggregate_at_source": True}, None, id="stopped-at-source"),
        pytest.param([{**FRESHNESS, "table": "nope", "check_column": "d"}], {}, None, id="stopped-source-query"),
    ],
)
def test_a_run_frees_the_executor(checks: list[dict], defaults: dict[str, Any], results: list[str] | None) -> None:
    """Its checks' results are as before; a run that stops (None) raises its DatabaseError, with its cause."""
    defaults = {**defaults}
    accessor = defaults.pop("database_accessor", "src")

    def act(executor: CheckExecutor) -> None:
        if results is None:
            _stops(executor)
        else:
            assert [result["RESULT"] for result in executor.run()] == results

    assert _freed(lambda: _executor(*checks, accessor=accessor, **defaults), act)


@pytest.mark.usefixtures("no_collection")
def test_a_run_stopped_while_binding_its_fetches_frees_the_executor() -> None:
    """By an error that isn't the checks' own, after the shared fetch failed for one check's misspelled column."""

    def make() -> CheckExecutor:
        executor = _executor(COUNT, _of("NullRatioCheck", "nope"))
        executor.backend.bind = _lost  # ty: ignore[invalid-assignment]
        return executor

    assert _freed(make, lambda executor: _stops(executor, duckdb.IOException))


@pytest.mark.usefixtures("no_collection")
@pytest.mark.parametrize(
    "act",
    [
        pytest.param(_run, id="run"),
        pytest.param(lambda executor: executor.run([dt.date(2024, 1, 9), dt.date(2024, 1, 10)]), id="days"),
        pytest.param(CheckExecutor.find_missing_columns, id="validate"),
        pytest.param(lambda executor: explain(executor.config, executor), id="explain"),
    ],
)
def test_each_entry_point_frees_the_executor(act: Callable[[CheckExecutor], object]) -> None:
    """Of checks with errors of their own and of their rows' fetch."""
    checks = [TEXT_MAX, _of("MinCheck", "n", filters=MISSPELLED), {**FRESHNESS, "check_column": "nope", "filters": DAY}]

    assert _freed(lambda: _executor(*checks), act)


@pytest.mark.usefixtures("no_collection")
def test_a_run_with_an_alert_that_fails_frees_the_executor(hook: Webhook) -> None:
    """One the webhook answers with an error, which is logged."""
    alerts = [{"type": "webhook", "url": f"{hook.url}/hook"}]

    assert _freed(lambda: _executor(TEXT_MAX, alerts=alerts), _run)
    assert len(hook.bodies("/hook")) == 1


@pytest.mark.usefixtures("no_collection")
def test_a_failing_database_setup_frees_the_executor() -> None:
    """Which the constructor's frame, in its error's traceback, has."""
    config = Config.model_validate(
        {
            "name": "cycles",
            "database_setup": "SELECT * FROM nope",
            "check_bundles": [{"name": "b", "checks": [COUNT]}],
        },
    )
    with pytest.raises(duckdb.CatalogException):
        _Tracked(config, send_alerts=False, writes_log=False)

    assert not list(_Tracked.instances)


def test_detached_drops_the_tracebacks_of_an_error_and_its_causes() -> None:
    """Their types, texts and causes stay; not the error it was raised while handling, which keeps its traceback."""
    handled, cause, outer = ValueError("handled"), KeyError("cause"), LookupError("outer")
    try:
        raise handled
    except ValueError:
        try:
            try:
                raise cause
            except KeyError as e:
                raise outer from e
        except LookupError as e:
            error = detached(e)
        # Still handled here, with its traceback, e.g. to be logged
        assert handled.__traceback__ is not None

    assert (error.__traceback__, cause.__traceback__) == (None, None)
    assert (error.__cause__, cause.__context__) == (cause, None)
    assert (str(error), str(cause)) == ("outer", "'cause'")
    assert detached("text") == "text"
    assert detached(None) is None
