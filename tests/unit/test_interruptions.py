# Copyright (c) 2026 koality maintainers
"""An interrupted query stops the run, also a check's own: it's not that check's error.

https://github.com/ottogroup/koality/issues/395 (the fetches before the checks run: #393)
"""

from collections.abc import Callable

import duckdb
import pytest

from koality.backends import DuckDBBackend
from koality.checks import DriftCheck, FreshnessCheck, NullRatioCheck

pytestmark = pytest.mark.unit

DAY = {"day": {"column": "d", "value": "2024-01-10", "type": "date"}}


class _Client:
    """A connection whose queries raise what `answer` gives for their SQL (an exception), or run."""

    def __init__(self, answer: Callable[[str], Exception | None]) -> None:
        self.answer = answer
        self.real = duckdb.connect()

    def _run(self, sql: str) -> duckdb.DuckDBPyRelation:
        if (error := self.answer(sql)) is not None:
            raise error
        return self.real.query(sql)

    query = sql = _run


def _interrupt(_: str = "") -> Exception:
    return duckdb.InterruptException("INTERRUPT Error: Interrupted!")


def test_a_check_s_query_and_its_missing_data_query() -> None:
    """Both raise the interruption, neither as the check's error nor as a DatabaseError."""
    check = NullRatioCheck("", None, "orders", "x", filters=DAY)
    client = _Client(_interrupt)

    with pytest.raises(duckdb.InterruptException):
        check.check(client)  # ty: ignore[invalid-argument-type]
    with pytest.raises(duckdb.InterruptException):
        check.data_check(client)  # ty: ignore[invalid-argument-type]


def test_a_freshness_check_s_type_lookup() -> None:
    """The lookup of its latest value's type, before its query."""
    check = FreshnessCheck("", None, "events", "ts", unit="hours", filters=DAY)

    with pytest.raises(duckdb.InterruptException):
        check.check(_Client(_interrupt))  # ty: ignore[invalid-argument-type]


@pytest.mark.parametrize("interrupted", ["quantiles lookup", "column type lookup"])
def test_a_drift_check_s_bins_lookups(interrupted: str) -> None:
    """With bins, after its query failed, the lookups of whether the column has quantiles and of its type."""
    check = DriftCheck(
        "",
        None,
        "orders",
        "x",
        reference_days=3,
        method="psi",
        bins=4,
        upper_threshold=0.2,
        filters=DAY,
    )

    def answer(sql: str) -> Exception | None:
        if not sql.lstrip().startswith("DESCRIBE"):
            return duckdb.BinderException("Binder Error: the check's query failed")
        if "QUANTILE_CONT" in sql:
            return _interrupt() if interrupted == "quantiles lookup" else duckdb.BinderException("no quantiles")
        return _interrupt()

    with pytest.raises(duckdb.InterruptException):
        check._check(_Client(answer), check.query)  # noqa: SLF001  # ty: ignore[invalid-argument-type]


def test_the_lookup_whether_a_result_table_can_be_written() -> None:
    """Not taken for a table that can't be read, which the run would then go on from.

    https://github.com/ottogroup/koality/issues/647
    """
    real = duckdb.connect()
    real.execute("CREATE TABLE results (a INTEGER)")

    class _Interrupted:
        def query(self, sql: str) -> duckdb.DuckDBPyRelation:
            if "LIMIT 0" in sql:
                raise _interrupt()
            return real.query(sql)

        def execute(self, sql: str, *args: object) -> duckdb.DuckDBPyConnection:
            return real.execute(sql, *args)

    backend = DuckDBBackend(_Interrupted(), "", None)  # ty: ignore[invalid-argument-type]

    with pytest.raises(duckdb.InterruptException):
        backend.write_problem("results")
