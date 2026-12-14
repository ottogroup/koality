# Copyright (c) 2026 koality maintainers
"""`defaults.keys_table`: the keys of failed checks' failing rows, a row each.

https://github.com/ottogroup/koality/issues/368
"""

import datetime as dt
import json
from collections.abc import Sequence
from pathlib import Path
from typing import Any, cast

import duckdb
import pytest
from pydantic import ValidationError

from koality.backends import Backend, BigQueryBackend, DuckDBBackend
from koality.backends.base import keys_columns
from koality.exceptions import DatabaseError
from koality.executor import CheckExecutor
from koality.models import Config

pytestmark = pytest.mark.integration

ORDERS = """
CREATE TABLE orders AS SELECT * FROM (VALUES
    (DATE '2024-01-10', 1, NULL, 'S1'),
    (DATE '2024-01-10', 2, 'open', 'S1'),
    (DATE '2024-01-10', 3, NULL, 'S2'),
    (DATE '2024-01-10', 4, NULL, 'S2'),
    (DATE '2024-01-10', 5, 'lost', 'S2')
) v(d, order_id, status, shop);
"""

NULLS = {"check_type": "NullRatioCheck", "check_column": "status", "upper_threshold": 0}


def _config(*checks: dict[str, Any], **defaults: Any) -> Config:  # noqa: ANN401
    return Config.model_validate(
        {
            "name": "keys",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {
                "table": "orders",
                "filters": {"day": {"column": "d", "value": "2024-01-10", "type": "date"}},
                "diagnostics": {"key_columns": ["order_id", "shop"], "sample_size": 1},
                "keys_table": "failing_keys",
                **defaults,
            },
            "check_bundles": [{"name": "b", "checks": list(checks)}],
        },
    )


def _run(config: Config) -> tuple[duckdb.DuckDBPyConnection, CheckExecutor]:
    conn = duckdb.connect()
    conn.execute(ORDERS)
    executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)
    executor.run()
    return conn, executor


def _keys(conn: duckdb.DuckDBPyConnection) -> list[tuple]:
    columns = '"DATE"::VARCHAR, "METRIC_NAME", "TABLE", "IDENTIFIER", "COLUMN", "KEYS"'
    return conn.execute(f'SELECT {columns} FROM failing_keys ORDER BY "KEYS"').fetchall()  # noqa: S608


def test_every_failing_row_s_keys_a_row_each() -> None:
    """All of them, not only the diagnostics' sample; with the result's date, metric, table, identifier and column."""
    conn, executor = _run(_config(NULLS))

    assert executor.result_dicts[0]["DIAGNOSTICS"]["keys"] == [{"order_id": 1, "shop": "S1"}]
    assert _keys(conn) == [
        ("2024-01-10", "status_null_ratio", "orders", "ALL", "status", json.dumps({"order_id": key, "shop": shop}))
        for key, shop in ((1, "S1"), (3, "S2"), (4, "S2"))
    ]


def test_at_most_keys_limit_per_check_and_appended_by_each_run() -> None:
    """The first by key; a second run appends its own."""
    config = _config(NULLS, keys_limit=2)
    conn = duckdb.connect()
    conn.execute(ORDERS)
    for _ in range(2):
        CheckExecutor(config, duckdb_client=conn, send_alerts=False).run()

    keys = [json.loads(row[5])["order_id"] for row in _keys(conn)]
    assert keys == [1, 1, 3, 3]


def test_a_warning_s_keys_too_but_not_a_passing_or_monitor_only_check_s() -> None:
    """Of every check that crossed its thresholds; a check without key columns has none."""
    checks = [
        {**NULLS, "severity": "warning"},
        {**NULLS, "upper_threshold": 1, "metric_name": "passing"},
        {**NULLS, "monitor_only": True, "metric_name": "monitored"},
        {**NULLS, "diagnostics": True, "metric_name": "keyless"},
    ]

    conn, executor = _run(_config(*checks))

    assert [result["RESULT"] for result in executor.result_dicts] == ["WARN", "SUCCESS", "MONITOR_ONLY", "FAIL"]
    assert {row[1] for row in _keys(conn)} == {"status_null_ratio"}


def test_no_failing_keys_create_no_table() -> None:
    """A run without failing rows writes nothing."""
    conn, _ = _run(_config({**NULLS, "upper_threshold": 1}))

    assert conn.execute("SELECT COUNT(*) FROM duckdb_tables() WHERE table_name = 'failing_keys'").fetchone() == (0,)


def test_a_failing_write_fails_the_run(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """As for result_table: the checks ran, but the run fails, after the log file is written."""
    log_path = tmp_path / "dqm.log"
    config = _config(NULLS, log_path=str(log_path))
    conn = duckdb.connect()
    conn.execute(ORDERS)

    def failing(*_: object) -> str:
        msg = "Could not persist keys to failing_keys"
        raise DatabaseError(msg)

    monkeypatch.setattr(DuckDBBackend, "write_keys", failing)

    with pytest.raises(DatabaseError, match="Could not persist keys"):
        CheckExecutor(config, duckdb_client=conn, send_alerts=False).run()
    assert log_path.is_file()


def test_keys_that_can_t_be_written_leave_no_results() -> None:
    """Written together, so that the run can run again without its results appended twice.

    https://github.com/ottogroup/koality/issues/679
    """
    conn = duckdb.connect()
    conn.execute(ORDERS)
    columns = ", ".join(
        f'"{name}" {type_}' for name, type_ in keys_columns("IDENTIFIER", DuckDBBackend.TYPE_NAMES).items()
    )
    # It has the run's columns, so it isn't refused before the checks, but its rows can't be inserted
    conn.execute(f"CREATE TABLE failing_keys ({columns}, extra INTEGER NOT NULL)")

    with pytest.raises(DatabaseError, match="neither the run's results nor its keys were persisted"):
        CheckExecutor(_config(NULLS, result_table="dqm_results"), duckdb_client=conn, send_alerts=False).run()

    assert conn.execute("SELECT COUNT(*) FROM dqm_results").fetchone() == (0,)


def test_a_keys_table_in_a_missing_schema_fails_before_the_checks(tmp_path: Path) -> None:
    """Found before the checks query the source, not after they ran (https://github.com/ottogroup/koality/issues/552)."""
    config = _config(NULLS, keys_table="nope.failing_keys", log_path=str(tmp_path / "dqm.log"))
    conn = duckdb.connect()
    conn.execute(ORDERS)
    executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)

    with pytest.raises(DatabaseError, match=r"keys_table 'nope.failing_keys': .*schema \"nope\" does not exist"):
        executor.run()
    assert executor.result_dicts == []


def test_keys_table_can_t_be_result_table_or_malformed() -> None:
    """Its columns differ from result_table's; its name is validated like result_table's."""
    with pytest.raises(ValidationError, match="keys_table can't be result_table"):
        _config(NULLS, result_table="FAILING_KEYS")
    with pytest.raises(ValidationError, match="keys_limit"):
        _config(NULLS, keys_limit=0)
    with pytest.raises(Exception, match="keys_table"):
        CheckExecutor(_config(NULLS, keys_table="a..b"), duckdb_client=duckdb.connect(), send_alerts=False)


def test_a_backend_without_write_keys_says_so() -> None:
    """A third-party backend that doesn't override `write_keys` can't write keys_table."""

    class Minimal(DuckDBBackend):
        write_keys = Backend.write_keys

    backend = Minimal(duckdb.connect(), "", None)
    with pytest.raises(DatabaseError, match="can't write keys_table"):
        backend.write_keys("t", [], "IDENTIFIER", None)  # ty: ignore[invalid-argument-type]


def test_bigquery_writes_the_keys_in_batches(monkeypatch: pytest.MonkeyPatch) -> None:
    """One INSERT of keys_limit rows per check would exceed BigQuery's limit of a query's length."""
    backend = BigQueryBackend(duckdb.connect(), "bq", None)
    monkeypatch.setattr(BigQueryBackend, "KEYS_BATCH_SIZE", 2)
    queries: list[str] = []
    monkeypatch.setattr(backend, "query", queries.append)
    rows = [{"METRIC_NAME": "m", "KEYS": json.dumps({"id": key})} for key in range(5)]

    target = backend.write_keys("dqm.keys", rows, "IDENTIFIER", dt.datetime(2024, 1, 1, tzinfo=dt.UTC))

    assert target == "bq.dqm.keys"
    assert [query.count('{"id": ') for query in queries] == [2, 2, 1]


def test_duckdb_writes_the_keys_in_one_insert_of_a_list_per_column() -> None:
    """A parameter per value takes DuckDB about 20 KB of memory per row to prepare, gigabytes for many keys.

    https://github.com/ottogroup/koality/issues/553
    """
    conn = duckdb.connect()
    statements: list[tuple[str, list]] = []

    class Recording:
        def __getattr__(self, name: str) -> object:
            return getattr(conn, name)

        def execute(self, sql: str, parameters: list | None = None) -> duckdb.DuckDBPyConnection:
            statements.append((sql, parameters or []))
            return conn.execute(sql, parameters)

    backend = DuckDBBackend(cast("duckdb.DuckDBPyConnection", Recording()), "", None)
    rows = [{"DATE": "2024-01-10", "METRIC_NAME": "m", "KEYS": json.dumps({"id": key})} for key in range(10_000)]

    backend.write_keys("failing_keys", rows, "IDENTIFIER", dt.datetime(2024, 1, 11, tzinfo=dt.UTC))

    (insert,) = [parameters for sql, parameters in statements if sql.startswith("INSERT")]
    assert len(insert) == len(keys_columns("IDENTIFIER", DuckDBBackend.TYPE_NAMES))
    written = conn.execute(
        'SELECT COUNT(*), COUNT(DISTINCT "KEYS"), MIN("DATE"), MIN("INSERT_TIMESTAMP"), COUNT("COLUMN") '
        "FROM failing_keys",
    ).fetchone()
    assert written == (10_000, 10_000, dt.date(2024, 1, 10), dt.datetime(2024, 1, 11), 0)  # noqa: DTZ001


def test_duckdb_writes_more_keys_than_a_batch_in_one_insert_from_a_temp_table(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Bound a batch at a time into a TEMP table, then appended in one INSERT, so a failing row persists nothing.

    https://github.com/ottogroup/koality/issues/694
    """
    monkeypatch.setattr(DuckDBBackend, "INSERT_BATCH_SIZE", 3)
    conn = duckdb.connect()
    statements: list[tuple[str, list]] = []

    class Recording:
        def __getattr__(self, name: str) -> object:
            return getattr(conn, name)

        def execute(self, sql: str, parameters: list | None = None) -> duckdb.DuckDBPyConnection:
            statements.append((sql, parameters or []))
            return conn.execute(sql, parameters)

    backend = DuckDBBackend(cast("duckdb.DuckDBPyConnection", Recording()), "", None)
    rows = [{"DATE": "2024-01-10", "METRIC_NAME": "m", "KEYS": json.dumps({"id": key})} for key in range(10)]
    now = dt.datetime(2024, 1, 11, tzinfo=dt.UTC)

    backend.write_keys("failing_keys", rows, "IDENTIFIER", now)

    inserts = [(sql, parameters) for sql, parameters in statements if sql.startswith("INSERT")]
    assert [len(parameters[-2]) for _, parameters in inserts[:-1]] == [3, 3, 3, 1]
    staged = inserts[0][0].split()[2]
    assert staged.startswith('"temp".main.koality_append_rows_')
    assert all(sql.startswith(f"INSERT INTO {staged} SELECT ") for sql, _ in inserts[:-1])
    assert inserts[-1][0].startswith('INSERT INTO "failing_keys" (')
    assert inserts[-1][0].endswith(f" FROM {staged}")
    written = conn.execute('SELECT COUNT(*), COUNT(DISTINCT "KEYS"), MIN("INSERT_TIMESTAMP") FROM failing_keys')
    assert written.fetchone() == (10, 10, dt.datetime(2024, 1, 11))  # noqa: DTZ001
    assert conn.execute("SELECT COUNT(*) FROM duckdb_tables() WHERE temporary").fetchone() == (0,)

    # A row that can't be written, in the last batch: none of the batches' rows are
    with pytest.raises(DatabaseError, match='Could not persist keys to "failing_keys"'):
        backend.write_keys("failing_keys", [*rows, {"DATE": "not a date"}], "IDENTIFIER", now)
    assert conn.execute("SELECT COUNT(*) FROM failing_keys").fetchone() == (10,)
    assert conn.execute("SELECT COUNT(*) FROM duckdb_tables() WHERE temporary").fetchone() == (0,)


@pytest.mark.parametrize("batch_size", [10, 3])
def test_the_keys_insert_timestamp_is_the_instant_in_a_timestamptz_column(
    batch_size: int,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """In one INSERT and through the TEMP table, in a session time zone other than UTC.

    https://github.com/ottogroup/koality/issues/684, https://github.com/ottogroup/koality/issues/694
    """
    monkeypatch.setattr(DuckDBBackend, "INSERT_BATCH_SIZE", batch_size)
    conn = duckdb.connect()
    conn.execute("SET TimeZone = 'America/Los_Angeles'")
    names = {**keys_columns("IDENTIFIER", DuckDBBackend.TYPE_NAMES), "INSERT_TIMESTAMP": "TIMESTAMPTZ"}
    conn.execute(f"CREATE TABLE failing_keys ({', '.join(f'"{name}" {type_}' for name, type_ in names.items())})")
    rows = [{"DATE": "2024-01-10", "METRIC_NAME": "m", "KEYS": json.dumps({"id": key})} for key in range(5)]

    DuckDBBackend(conn, "", None).write_keys(
        "failing_keys",
        rows,
        "IDENTIFIER",
        dt.datetime(2024, 1, 11, tzinfo=dt.UTC),
    )

    written = conn.execute(
        """SELECT DISTINCT timezone('UTC', "INSERT_TIMESTAMP"), COUNT(*) FROM failing_keys GROUP BY 1""",
    )
    assert written.fetchall() == [(dt.datetime(2024, 1, 11), 5)]  # noqa: DTZ001


def test_the_run_s_keys_are_made_as_the_backend_reads_them(monkeypatch: pytest.MonkeyPatch) -> None:
    """Not a list of them all: a backend writing them in batches holds a batch's rows.

    https://github.com/ottogroup/koality/issues/694
    """
    monkeypatch.setattr(DuckDBBackend, "INSERT_BATCH_SIZE", 2)
    written: list[Sequence[dict]] = []
    append = DuckDBBackend._append  # noqa: SLF001

    def recording(self: DuckDBBackend, table: str, rows: Sequence[dict], *arguments: Any) -> str:  # noqa: ANN401
        if table == "failing_keys":
            written.append(rows)
        return append(self, table, rows, *arguments)

    monkeypatch.setattr(DuckDBBackend, "_append", recording)
    second = {**NULLS, "metric_name": "second", "diagnostics": {"key_columns": ["order_id"]}}

    conn, _ = _run(_config(NULLS, second))

    (rows,) = written
    assert not isinstance(rows, list)
    assert len(rows) == 6
    as_listed = list(rows)
    assert [rows[index] for index in range(6)] == as_listed == rows[:]
    assert rows[-1] == as_listed[5]
    assert rows[2:4] == as_listed[2:4]
    assert as_listed[3] == {
        "DATE": "2024-01-10",
        "METRIC_NAME": "second",
        "TABLE": "orders",
        "IDENTIFIER": "ALL",
        "COLUMN": "status",
        "KEYS": '{"order_id": 1}',
    }
    with pytest.raises(IndexError):
        rows[6]
    assert len(_keys(conn)) == 6


def test_each_row_is_made_once_and_a_third_party_backend_gets_a_list(monkeypatch: pytest.MonkeyPatch) -> None:
    """DuckDB reads a column at a time, from the rows made once; a backend of a third party gets a list, as before.

    https://github.com/ottogroup/koality/issues/694
    """
    from koality import executor as executor_module  # noqa: PLC0415

    made: list[str] = []
    row = executor_module._KeysRows._row  # noqa: SLF001

    def counted(check: object, keys: dict[str, Any]) -> dict[str, Any]:
        made.append(json.dumps(keys))
        return row(check, keys)  # ty: ignore[invalid-argument-type]

    monkeypatch.setattr(executor_module._KeysRows, "_row", staticmethod(counted))  # noqa: SLF001

    conn, _ = _run(_config(NULLS))

    assert len(made) == len(_keys(conn)) == 3

    received: list[object] = []

    class ThirdParty(DuckDBBackend):
        def write_keys(self, keys_table: str, rows: Sequence[dict], *arguments: Any) -> str:  # noqa: ANN401
            received.append(rows)
            return super().write_keys(keys_table, rows, *arguments)

    monkeypatch.setattr(
        CheckExecutor,
        "result_backend",
        property(lambda self: ThirdParty(self.duckdb_client, "", None)),
    )
    _run(_config(NULLS))

    (rows,) = received
    assert isinstance(rows, list)
    assert len(rows) == 3


def test_the_keys_are_strict_json() -> None:
    """A whole DECIMAL key as a number, as in the reports, not as a string."""
    conn = duckdb.connect()
    conn.execute(ORDERS)
    conn.execute("ALTER TABLE orders ALTER order_id TYPE DECIMAL(20, 0)")

    CheckExecutor(
        _config(NULLS, diagnostics={"key_columns": ["order_id"]}),
        duckdb_client=conn,
        send_alerts=False,
    ).run()

    keys = conn.execute('SELECT "KEYS" FROM failing_keys ORDER BY ALL').fetchall()
    assert keys == [('{"order_id": 1}',), ('{"order_id": 3}',), ('{"order_id": 4}',)]


def test_the_keys_share_their_results_insert_timestamp() -> None:
    """So that a run's keys can be joined to its results."""
    conn, _ = _run(_config(NULLS, result_table="dqm_results"))

    joined = conn.execute(
        """
        SELECT COUNT(*) FROM failing_keys k JOIN dqm_results r
        USING ("DATE", "METRIC_NAME", "TABLE", "IDENTIFIER", "COLUMN", "INSERT_TIMESTAMP")
        """,
    ).fetchone()
    assert joined == (3,)


def test_keys_table_without_key_columns_warns(caplog: pytest.LogCaptureFixture) -> None:
    """It would never get a row."""
    with caplog.at_level("WARNING"):
        _run(_config(NULLS, diagnostics=True))

    assert "no check has diagnostics.key_columns" in caplog.text
