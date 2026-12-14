# Copyright (c) 2026 koality maintainers
"""`Backend.read_latest`: each check's latest row in result_table, of any date and result, per backend.

https://github.com/ottogroup/koality/issues/630: alerts on a change of a check's result compare with it.
"""

import datetime as dt

import duckdb
import pytest

from koality.backends import BigQueryBackend, DuckDBBackend, RedshiftBackend, SnowflakeBackend
from koality.exceptions import DatabaseError
from koality.utils import identify_database_provider

pytestmark = pytest.mark.integration


def _result(day: int, result: str, column: str | None = "email", table: str = "orders") -> dict:
    return {
        "DATE": dt.date(2024, 1, day),
        "METRIC_NAME": "null_ratio",
        "TABLE": table,
        "IDENTIFIER": "ALL",
        "COLUMN": column,
        "VALUE": None if result == "ERROR" else 0.1,
        "LOWER_THRESHOLD": None,
        "UPPER_THRESHOLD": 0.05,
        "RESULT": result,
    }


def _write_history(backend: DuckDBBackend, table: str) -> None:
    """Write a history: email FAIL, then (inserted later, for an earlier date) ERROR; a NULL column; another table."""
    first, later = dt.datetime(2024, 1, 10, 6, tzinfo=dt.UTC), dt.datetime(2024, 1, 10, 7, tzinfo=dt.UTC)
    backend.write_results(table, [_result(10, "FAIL"), _result(10, "SUCCESS", None)], "IDENTIFIER", first)
    backend.write_results(table, [_result(9, "ERROR"), _result(9, "FAIL", table="other")], "IDENTIFIER", later)


def _latest(backend: DuckDBBackend | SnowflakeBackend | RedshiftBackend, table: str) -> list[tuple]:
    rows = backend.read_latest(table, "IDENTIFIER", ["null_ratio"], ["orders"])
    return sorted((row["COLUMN"] or "", row["DATE"], row["RESULT"]) for row in rows)


@pytest.mark.parametrize("catalog", ["memory", "sqlite"])
def test_the_latest_row_of_each_key_of_any_date_and_result(catalog: str, tmp_path: object) -> None:
    """The latest INSERT_TIMESTAMP wins, also an ERROR without a value of an earlier date; NULL is a key's part."""
    client = duckdb.connect()
    if catalog == "sqlite":
        try:
            client.execute("INSTALL sqlite; LOAD sqlite")
        except duckdb.Error as e:
            pytest.skip(f"DuckDB's sqlite extension is not available: {e}")
        client.execute(f"ATTACH '{tmp_path}/results.db' AS sqlite (TYPE sqlite)")  # ty: ignore[unsupported-operator]
    backend = DuckDBBackend(client, catalog, None)

    assert backend.read_latest("dqm_results", "IDENTIFIER", ["null_ratio"], ["orders"]) == []
    _write_history(backend, "dqm_results")

    assert _latest(backend, "dqm_results") == [
        ("", dt.date(2024, 1, 10), "SUCCESS"),
        ("email", dt.date(2024, 1, 9), "ERROR"),
    ]
    (row, *_) = backend.read_latest("dqm_results", "IDENTIFIER", ["null_ratio"], ["orders"], columns=["VALUE"])
    assert set(row) == {"METRIC_NAME", "TABLE", "COLUMN", "IDENTIFIER", "VALUE", "INSERT_TIMESTAMP"}


def test_a_result_table_that_can_t_be_read_is_an_error() -> None:
    """Not one that doesn't exist yet (no rows), but e.g. one without the columns."""
    client = duckdb.connect()
    client.execute("CREATE TABLE dqm_results (x INTEGER)")

    with pytest.raises(DatabaseError, match="Could not read the latest results"):
        DuckDBBackend(client, "memory", None).read_latest("dqm_results", "IDENTIFIER", ["null_ratio"], ["orders"])


def _passthrough(backend: type[SnowflakeBackend | RedshiftBackend]) -> SnowflakeBackend | RedshiftBackend:
    """Return `backend` on a connection whose passthrough function runs its SQL in DuckDB, with the results."""
    client = duckdb.connect()
    client.execute("ATTACH ':memory:' AS src")
    if backend is SnowflakeBackend:
        client.execute("CREATE MACRO snowflake_query(sql, profile) AS TABLE SELECT * FROM query(sql)")
    else:
        client.execute("CREATE MACRO redshift_query(handle, sql) AS TABLE SELECT * FROM query(sql)")
    _write_history(DuckDBBackend(client, "memory", None), "dqm_results")
    provider = identify_database_provider(client, "src")
    provider.type = backend.type
    provider.options = {"secret": "my_secret"}
    return backend(client, "src", provider)


@pytest.mark.parametrize("backend", [SnowflakeBackend, RedshiftBackend])
def test_snowflake_and_redshift_read_the_latest_rows_through_their_passthrough(
    backend: type[SnowflakeBackend | RedshiftBackend],
) -> None:
    """Their SQL (a window function in a subquery with an alias, as Redshift needs), here run by DuckDB."""
    assert _latest(_passthrough(backend), "dqm_results") == [
        ("", dt.date(2024, 1, 10), "SUCCESS"),
        ("email", dt.date(2024, 1, 9), "ERROR"),
    ]


@pytest.mark.parametrize(
    ("backend", "missing"),
    [
        (SnowflakeBackend, "SQL compilation error:\nTable 'DQ.RESULTS' does not exist or not authorized."),
        (RedshiftBackend, 'ERROR: relation "dq.results" does not exist'),
        (BigQueryBackend, "Not found: Table koality:dq.results was not found in location US"),
    ],
)
def test_a_missing_result_table_has_no_latest_rows_and_another_error_raises(
    monkeypatch: pytest.MonkeyPatch,
    backend: type[SnowflakeBackend | RedshiftBackend | BigQueryBackend],
    missing: str,
) -> None:
    """Before the first run wrote results there are none; any other error is reported."""
    errors = [missing, "permission denied"]
    sent: list[str] = []

    def query(_: object, sql: str) -> duckdb.DuckDBPyRelation:
        sent.append(sql)
        raise duckdb.IOException(errors.pop(0))

    monkeypatch.setattr(backend, "query", query)
    instance = backend(duckdb.connect(), "src", None)

    assert instance.read_latest("dq.results", "IDENTIFIER", ["null_ratio"], ["orders", "it's"]) == []
    with pytest.raises(DatabaseError, match="Could not read the latest results"):
        instance.read_latest("dq.results", "IDENTIFIER", ["null_ratio"], ["orders"])
    quote = "`" if backend is BigQueryBackend else '"'
    # Snowflake and Redshift order NULL first by default, as the latest
    assert f"ORDER BY {quote}INSERT_TIMESTAMP{quote} DESC NULLS LAST" in sent[0]
    assert f"PARTITION BY {quote}METRIC_NAME{quote}, {quote}TABLE{quote}, {quote}COLUMN{quote}" in sent[0]
    assert "it\\'s" in sent[0] if backend is BigQueryBackend else "'it''s'" in sent[0]
