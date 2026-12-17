# Copyright (c) 2026 koality maintainers
"""A run's results and keys are written together, also while other runs write the same tables.

https://github.com/ottogroup/koality/issues/679 (in one transaction), https://github.com/ottogroup/koality/issues/678
(a table another run created meanwhile), https://github.com/ottogroup/koality/issues/680 (a database locked by another
run's write).
"""

import datetime as dt
import logging
import subprocess
import sys
from pathlib import Path

import duckdb
import pytest

from koality.backends import AthenaBackend, Backend, DuckDBBackend, duckdb_catalog
from koality.exceptions import DatabaseError

pytestmark = pytest.mark.integration

NOW = dt.datetime(2024, 1, 10, 12, tzinfo=dt.UTC)
RESULT = {
    "DATE": dt.date(2024, 1, 10),
    "METRIC_NAME": "null_ratio",
    "TABLE": "orders",
    "IDENTIFIER": "ALL",
    "COLUMN": "email",
    "VALUE": 0.1,
    "LOWER_THRESHOLD": None,
    "UPPER_THRESHOLD": 0.05,
    "RESULT": "FAIL",
}
KEY = {
    "DATE": dt.date(2024, 1, 10),
    "METRIC_NAME": "null_ratio",
    "TABLE": "orders",
    "IDENTIFIER": "ALL",
    "COLUMN": "email",
    "KEYS": '{"order_id": 1}',
}


def _count(client: duckdb.DuckDBPyConnection, table: str) -> int:
    return client.execute(f"SELECT count(*) FROM {table}").fetchall()[0][0]  # noqa: S608


def _sqlite_or_skip(client: duckdb.DuckDBPyConnection) -> None:
    try:
        client.execute("INSTALL sqlite; LOAD sqlite")
    except duckdb.Error as e:
        pytest.skip(f"DuckDB's sqlite extension is not available: {e}")


def test_results_and_keys_are_written_together() -> None:
    """Both tables are created and get the run's rows, with one INSERT_TIMESTAMP."""
    client = duckdb.connect()
    backend = DuckDBBackend(client, "memory", None)

    targets = backend.write_run(("dqm_results", [RESULT]), ("dqm_keys", [KEY]), "IDENTIFIER", NOW)

    assert targets == ('"memory"."dqm_results"', '"memory"."dqm_keys"')
    assert client.execute('SELECT "VALUE", "INSERT_TIMESTAMP" FROM dqm_results').fetchall() == [
        (0.1, NOW.replace(tzinfo=None)),
    ]
    assert client.execute('SELECT "KEYS", "INSERT_TIMESTAMP" FROM dqm_keys').fetchall() == [
        ('{"order_id": 1}', NOW.replace(tzinfo=None)),
    ]


@pytest.mark.parametrize("failing", ["dqm_keys", "dqm_results"])
def test_results_or_keys_that_can_t_be_written_leave_neither(tmp_path: Path, failing: str) -> None:
    """In one transaction: a run that failed can run again without its results written twice."""
    client = duckdb.connect()
    client.execute(f"ATTACH '{tmp_path / 'results.duckdb'}' AS res")
    # A table that the rows don't fit, e.g. an earlier version's
    client.execute(f"CREATE TABLE res.{failing} (other INTEGER)")
    backend = DuckDBBackend(client, "res", None)

    with pytest.raises(DatabaseError, match="neither the run's results nor its keys were persisted"):
        backend.write_run(("dqm_results", [RESULT]), ("dqm_keys", [KEY]), "IDENTIFIER", NOW)

    assert _count(client, "res.dqm_results") == _count(client, "res.dqm_keys") == 0


def test_results_that_can_t_be_written_to_sqlite_leave_no_keys(tmp_path: Path) -> None:
    """SQLite's catalog takes part in DuckDB's transaction too."""
    client = duckdb.connect()
    _sqlite_or_skip(client)
    client.execute(f"ATTACH '{tmp_path / 'results.sqlite'}' AS res (TYPE sqlite)")
    client.execute("CREATE TABLE res.dqm_results (other INTEGER)")
    backend = DuckDBBackend(client, "res", None)

    with pytest.raises(DatabaseError, match="Could not persist results"):
        backend.write_run(("dqm_results", [RESULT]), ("dqm_keys", [KEY]), "IDENTIFIER", NOW)

    assert _count(client, "res.dqm_keys") == 0


@pytest.mark.parametrize("database", ["duckdb", "sqlite"])
@pytest.mark.parametrize("failing", [None, "dqm_results"])
def test_keys_written_in_batches_are_in_the_transaction_too(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    database: str,
    failing: str | None,
) -> None:
    """Many keys go through a TEMP table (https://github.com/ottogroup/koality/issues/694), in the same transaction."""
    client = duckdb.connect()
    if database == "sqlite":
        _sqlite_or_skip(client)
        client.execute(f"ATTACH '{tmp_path / 'results.sqlite'}' AS res (TYPE sqlite)")
    else:
        client.execute(f"ATTACH '{tmp_path / 'results.duckdb'}' AS res")
    if failing:
        client.execute(f"CREATE TABLE res.{failing} (other INTEGER)")
    monkeypatch.setattr(DuckDBBackend, "INSERT_BATCH_SIZE", 2)
    backend = DuckDBBackend(client, "res", None)
    keys = [{**KEY, "KEYS": f'{{"order_id": {key}}}'} for key in range(5)]

    if failing:
        with pytest.raises(DatabaseError, match="neither the run's results nor its keys were persisted"):
            backend.write_run(("dqm_results", [RESULT]), ("dqm_keys", keys), "IDENTIFIER", NOW)
    else:
        backend.write_run(("dqm_results", [RESULT]), ("dqm_keys", keys), "IDENTIFIER", NOW)

    assert _count(client, "res.dqm_keys") == (0 if failing else 5)
    assert client.execute("SELECT COUNT(*) FROM duckdb_tables() WHERE temporary").fetchall() == [(0,)]


def test_in_the_caller_s_transaction_both_are_written_in_it() -> None:
    """A connection the caller passed in a transaction: no BEGIN of koality's, which would abort the caller's."""
    client = duckdb.connect()
    backend = DuckDBBackend(client, "memory", None)
    client.execute("BEGIN TRANSACTION")

    backend.write_run(("dqm_results", [RESULT]), ("dqm_keys", [KEY]), "IDENTIFIER", NOW)
    client.execute("ROLLBACK")

    assert client.execute("SELECT count(*) FROM duckdb_tables() WHERE table_name LIKE 'dqm_%'").fetchall() == [(0,)]


def test_tables_in_two_databases_get_the_keys_first(tmp_path: Path) -> None:
    """One transaction can't write two databases: then results that can't be written leave keys, and say so."""
    client = duckdb.connect()
    client.execute(f"ATTACH '{tmp_path / 'results.duckdb'}' AS res")
    client.execute(f"ATTACH '{tmp_path / 'keys.duckdb'}' AS k")
    client.execute("CREATE TABLE res.dqm_results (other INTEGER)")
    backend = DuckDBBackend(client, "res", None)

    with pytest.raises(DatabaseError) as raised:
        backend.write_run(("dqm_results", [RESULT]), ("k.main.dqm_keys", [KEY]), "IDENTIFIER", NOW)

    assert str(raised.value) == (
        'Could not persist results to "res"."dqm_results", '
        """after the run's 1 failing rows' keys were persisted to "k"."main"."dqm_keys" with the INSERT_TIMESTAMP """
        "2024-01-10 12:00:00"
    )
    assert isinstance(raised.value.__cause__, duckdb.Error)
    assert _count(client, "k.main.dqm_keys") == 1


def test_a_backend_without_transactions_writes_the_keys_first() -> None:
    """`Backend.write_run`'s default, e.g. BigQuery's: keys, then results."""
    written: list[str] = []

    class Recording(DuckDBBackend):
        def write_results(self, result_table: str, rows: list[dict], identifier_column: str, now: dt.datetime) -> str:  # noqa: ARG002
            written.append(result_table)
            return result_table

        def write_keys(self, keys_table: str, rows: list[dict], identifier_column: str, now: dt.datetime) -> str:  # noqa: ARG002
            written.append(keys_table)
            return keys_table

    backend = Recording(duckdb.connect(), "memory", None)

    assert Backend.write_run(backend, ("r", [RESULT]), ("k", [KEY]), "IDENTIFIER", NOW) == ("r", "k")
    assert written == ["k", "r"]
    assert Backend.write_run(backend, ("r", [RESULT]), None, "IDENTIFIER", NOW) == ("r", None)
    assert Backend.write_run(backend, None, ("k", [KEY]), "IDENTIFIER", NOW) == (None, "k")


def test_a_subclass_writing_its_own_way_writes_both_so() -> None:
    """E.g. a plugin's backend overriding `write_results`: not bypassed by the transaction's INSERTs."""
    written: list[str] = []

    class Own(DuckDBBackend):
        def write_results(self, result_table: str, rows: list[dict], identifier_column: str, now: dt.datetime) -> str:
            written.append(result_table)
            return super().write_results(result_table, rows, identifier_column, now)

    client = duckdb.connect()

    Own(client, "memory", None).write_run(("dqm_results", [RESULT]), ("dqm_keys", [KEY]), "IDENTIFIER", NOW)

    assert written == ["dqm_results"]
    assert _count(client, "dqm_results") == _count(client, "dqm_keys") == 1


def test_keys_that_can_t_be_written_first_say_the_results_weren_t() -> None:
    """Keys written in batches (e.g. BigQuery's) may be partly written: the error says so, and that results weren't."""

    class FailingKeys(DuckDBBackend):
        def write_keys(self, keys_table: str, rows: list[dict], identifier_column: str, now: dt.datetime) -> str:  # noqa: ARG002
            msg = f"Could not insert rows into table {keys_table}"
            raise DatabaseError(msg)

    client = duckdb.connect()

    with pytest.raises(DatabaseError) as raised:
        FailingKeys(client, "memory", None).write_run(("r", [RESULT]), ("k", [KEY]), "IDENTIFIER", NOW)

    assert str(raised.value) == (
        "Could not insert rows into table k, so the run's results weren't persisted; keys written in batches may have "
        "been in part, with the INSERT_TIMESTAMP 2024-01-10 12:00:00"
    )
    assert client.execute("SELECT COUNT(*) FROM duckdb_tables() WHERE table_name = 'r'").fetchall() == [(0,)]


def test_a_caller_s_aborted_transaction_fails_with_koality_s_error() -> None:
    """A DatabaseError, which the CLI reports as such, not DuckDB's own."""
    client = duckdb.connect()
    backend = DuckDBBackend(client, "memory", None)
    client.execute("BEGIN TRANSACTION")
    with pytest.raises(duckdb.Error):
        client.execute("SELECT 1 / 'x'")

    with pytest.raises(DatabaseError, match="Could not persist"):
        backend.write_run(("dqm_results", [RESULT]), ("dqm_keys", [KEY]), "IDENTIFIER", NOW)
    client.execute("ROLLBACK")


def test_a_backend_that_can_t_write_keys_writes_the_results_first() -> None:
    """As before `write_run`: e.g. a third party's backend without `write_keys` keeps its results."""
    written: list[str] = []

    class WithoutKeys(Backend):
        def table_ref(self, table: str) -> str:
            return table

        def query(self, sql: str) -> duckdb.DuckDBPyRelation:
            return self.duckdb_client.query(sql)

        def write_results(self, result_table: str, rows: list[dict], identifier_column: str, now: dt.datetime) -> str:  # noqa: ARG002
            written.append(result_table)
            return result_table

    backend = WithoutKeys(duckdb.connect(), "memory", None)

    with pytest.raises(DatabaseError, match="can't write keys_table"):
        backend.write_run(("r", [RESULT]), ("k", [KEY]), "IDENTIFIER", NOW)
    assert written == ["r"]


def test_athena_refuses_both_in_its_catalog_and_writes_another_database_s_together() -> None:
    """The read-only check of `AthenaBackend` holds for writing them together too."""
    client = duckdb.connect()
    client.execute("ATTACH ':memory:' AS results")
    backend = AthenaBackend(client, "ath", None)

    with pytest.raises(DatabaseError, match="Athena is read-only"):
        backend.write_run(("dqm_results", [RESULT]), ("dqm_keys", [KEY]), "IDENTIFIER", NOW)
    backend.write_run(("results.main.dqm_results", [RESULT]), ("results.main.dqm_keys", [KEY]), "IDENTIFIER", NOW)

    assert _count(client, "results.main.dqm_results") == _count(client, "results.main.dqm_keys") == 1


def test_a_table_another_run_created_meanwhile_is_used(monkeypatch: pytest.MonkeyPatch) -> None:
    """Its CREATE fails, as Postgres's CREATE TABLE IF NOT EXISTS racing another's does: the table is then used."""
    client = duckdb.connect()
    # Not there when checked, created by another run before this one's CREATE, which then fails (a plain CREATE, as
    # for MySQL, since DuckDB's own IF NOT EXISTS doesn't race)
    monkeypatch.setattr(duckdb_catalog, "_DROPS_ON_CREATE", frozenset({"duckdb"}))
    checked: list[str] = []
    table_exists = DuckDBBackend._table_exists  # noqa: SLF001

    def created_after_checking(self: DuckDBBackend, table_ref: str) -> bool:
        if table_ref not in checked:
            if not checked:
                DuckDBBackend(client, "memory", None).write_run(
                    ("dqm_results", [RESULT]),
                    ("dqm_keys", [KEY]),
                    "IDENTIFIER",
                    NOW,
                )
            checked.append(table_ref)
            return False
        return table_exists(self, table_ref)

    backend = DuckDBBackend(client, "memory", None)
    monkeypatch.setattr(backend, "_table_exists", lambda table_ref: created_after_checking(backend, table_ref))

    backend.write_run(("dqm_results", [RESULT]), ("dqm_keys", [KEY]), "IDENTIFIER", NOW)

    assert _count(client, "dqm_results") == _count(client, "dqm_keys") == 2


def test_a_failing_create_of_a_table_that_doesn_t_exist_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    """Not taken for another run's: e.g. a schema that doesn't exist."""
    client = duckdb.connect()
    backend = DuckDBBackend(client, "memory", None)
    monkeypatch.setattr(duckdb_catalog, "LOCK_RETRY_DELAYS", ())

    with pytest.raises(DatabaseError, match=r"Could not persist keys to \"memory\".\"nope\".\"dqm_keys\""):
        backend.write_run(("nope.dqm_results", [RESULT]), ("nope.dqm_keys", [KEY]), "IDENTIFIER", NOW)


# Another run's write: SQLite's RESERVED lock, held in another process, as SQLite's locks are a process's
_HOLD_LOCK = """
import sqlite3, sys, time
connection = sqlite3.connect(sys.argv[1], timeout=0, isolation_level=None)
connection.execute("BEGIN IMMEDIATE")
print("locked", flush=True)
time.sleep(float(sys.argv[2]))
connection.execute("COMMIT")
"""


def _hold_lock(path: Path, seconds: float) -> subprocess.Popen:
    """Return a process that holds SQLite's write lock on `path` for `seconds`, once it holds it."""
    holder = subprocess.Popen(  # noqa: S603 - this Python
        [sys.executable, "-c", _HOLD_LOCK, str(path), str(seconds)],
        stdout=subprocess.PIPE,
        text=True,
    )
    assert holder.stdout is not None
    # It writes nothing more: closed, the pipe isn't left open (`python -W error` reports that)
    with holder.stdout:
        assert holder.stdout.readline().strip() == "locked"
    return holder


@pytest.mark.parametrize("together", [True, False], ids=["results_and_keys", "results_only"])
def test_a_sqlite_database_locked_by_another_run_is_written_once_it_s_free(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    *,
    together: bool,
) -> None:
    """SQLite's 'database is locked' is tried again, a short while later, instead of losing the run's results."""
    client = duckdb.connect()
    _sqlite_or_skip(client)
    path = tmp_path / "results.sqlite"
    client.execute(f"ATTACH '{path}' AS res (TYPE sqlite)")
    backend = DuckDBBackend(client, "res", None)
    backend.write_run(("dqm_results", [RESULT]), ("dqm_keys", [KEY]), "IDENTIFIER", NOW)
    monkeypatch.setattr(duckdb_catalog, "LOCK_RETRY_DELAYS", (0.2,) * 50)
    holder = _hold_lock(path, 0.5)

    try:
        with caplog.at_level(logging.WARNING):
            backend.write_run(("dqm_results", [RESULT]), ("dqm_keys", [KEY]) if together else None, "IDENTIFIER", NOW)
    finally:
        holder.wait()

    assert "The database is locked, maybe by another run writing it: trying again" in caplog.text
    assert _count(client, "res.dqm_results") == 2
    assert _count(client, "res.dqm_keys") == (2 if together else 1)


DEADLOCK = (
    "IO Error: Failed to run query: Deadlock found when trying to get lock; try restarting transaction"  # MySQL's error
)


@pytest.mark.parametrize("together", [True, False], ids=["results and keys", "results only"])
@pytest.mark.parametrize("deadlocks", [2, 3])
def test_a_deadlocked_write_is_written_again_as_a_whole(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    deadlocks: int,
    *,
    together: bool,
) -> None:
    """Its transaction was rolled back: nothing is written twice, nor partly if it fails each time.

    https://github.com/ottogroup/koality/issues/823
    """
    client = duckdb.connect()
    backend = DuckDBBackend(client, "memory", None)
    monkeypatch.setattr(duckdb_catalog, "LOCK_RETRY_DELAYS", (0.0, 0.0))
    execute = backend._execute  # noqa: SLF001
    failures = []

    def deadlocked(insert: duckdb_catalog._Insert) -> None:
        # The results', after the keys were written
        if insert.what == "results" and len(failures) < deadlocks:
            failures.append(insert)
            raise duckdb.IOException(DEADLOCK)
        execute(insert)

    monkeypatch.setattr(backend, "_execute", deadlocked)
    run = (("dqm_results", [RESULT]), ("dqm_keys", [KEY]) if together else None, "IDENTIFIER", NOW)

    with caplog.at_level(logging.WARNING):
        if deadlocks > 2:
            with pytest.raises(DatabaseError) as raised:
                backend.write_run(*run)
            assert "Deadlock found" in str(raised.value.__cause__)
        else:
            backend.write_run(*run)

    written = 0 if deadlocks > 2 else 1
    assert _count(client, "dqm_results") == written
    if together:
        assert _count(client, "dqm_keys") == written
    assert caplog.text.count("A deadlock with another write, maybe another run's, rolled this one back") == 2


def test_a_locked_sqlite_database_in_the_caller_s_transaction_isn_t_tried_again(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Its failure aborted the caller's transaction: the error is the lock's, not 'Current transaction is aborted'."""
    client = duckdb.connect()
    _sqlite_or_skip(client)
    path = tmp_path / "results.sqlite"
    client.execute(f"ATTACH '{path}' AS res (TYPE sqlite)")
    backend = DuckDBBackend(client, "res", None)
    backend.write_run(("dqm_results", [RESULT]), ("dqm_keys", [KEY]), "IDENTIFIER", NOW)
    monkeypatch.setattr(duckdb_catalog, "LOCK_RETRY_DELAYS", (0.01,) * 5)
    holder = _hold_lock(path, 3)
    client.execute("BEGIN TRANSACTION")

    try:
        with caplog.at_level(logging.WARNING), pytest.raises(DatabaseError) as raised:
            backend.write_run(("dqm_results", [RESULT]), None, "IDENTIFIER", NOW)
    finally:
        client.execute("ROLLBACK")
        holder.wait()

    assert "database is locked" in str(raised.value.__cause__)
    assert "trying again" not in caplog.text


def test_a_sqlite_database_locked_for_longer_fails(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Tried again for a bounded time only (`LOCK_RETRY_DELAYS`)."""
    client = duckdb.connect()
    _sqlite_or_skip(client)
    path = tmp_path / "results.sqlite"
    client.execute(f"ATTACH '{path}' AS res (TYPE sqlite)")
    backend = DuckDBBackend(client, "res", None)
    backend.write_run(("dqm_results", [RESULT]), ("dqm_keys", [KEY]), "IDENTIFIER", NOW)
    monkeypatch.setattr(duckdb_catalog, "LOCK_RETRY_DELAYS", (0.01, 0.01))
    holder = _hold_lock(path, 3)

    try:
        with pytest.raises(DatabaseError) as raised:
            backend.write_run(("dqm_results", [RESULT]), ("dqm_keys", [KEY]), "IDENTIFIER", NOW)
    finally:
        holder.wait()

    assert "database is locked" in str(raised.value.__cause__)
    assert _count(client, "res.dqm_results") == _count(client, "res.dqm_keys") == 1
