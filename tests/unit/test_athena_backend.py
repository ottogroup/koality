# Copyright (c) 2026 koality maintainers
"""The Athena backend, without Athena: it's chosen for an `athena` catalog and refuses to write into it.

https://github.com/ottogroup/koality/issues/189 (not tested against a real Athena workgroup yet)
"""

import datetime as dt
from pathlib import Path

import duckdb
import pytest

from koality.backends import AthenaBackend, DuckDBBackend, backend_for
from koality.exceptions import DatabaseError
from koality.executor import CheckExecutor
from koality.models import Config, DatabaseProvider

pytestmark = pytest.mark.unit

NOW = dt.datetime(2024, 1, 10, tzinfo=dt.UTC)


def _provider(type_: str) -> DatabaseProvider:
    return DatabaseProvider(
        database_name="ath",
        database_oid=1,
        path="",
        comment=None,
        tags={},
        internal=False,
        type=type_,
        readonly=True,
        encrypted=False,
        cipher=None,
    )


def test_an_athena_catalog_gets_the_athena_backend() -> None:
    """By the attached database's type, as DuckDB's `athena` extension attaches it."""
    client = duckdb.connect()

    assert type(backend_for(client, "ath", _provider("athena"))) is AthenaBackend
    assert type(backend_for(client, "src", _provider("postgres"))) is DuckDBBackend


@pytest.mark.parametrize("table", ["dqm_results", "my_db.dqm_results", "ath.my_db.dqm_results"])
def test_results_aren_t_written_into_athena(table: str) -> None:
    """Athena is read-only: a result_table or keys_table in its catalog fails with a message that says so."""
    backend = AthenaBackend(duckdb.connect(), "ath", None)

    with pytest.raises(DatabaseError, match="Athena is read-only"):
        backend.write_results(table, [{"DATE": "2024-01-10"}], "IDENTIFIER", NOW)
    with pytest.raises(DatabaseError, match="Athena is read-only"):
        backend.write_keys(table, [{"DATE": "2024-01-10"}], "IDENTIFIER", NOW)


def test_results_are_written_into_another_database() -> None:
    """E.g. a DuckDB file attached in database_setup, named as catalog.schema.table."""
    client = duckdb.connect()
    client.execute("ATTACH ':memory:' AS results")
    backend = AthenaBackend(client, "ath", None)
    row = {"DATE": "2024-01-10", "METRIC_NAME": "row_count", "TABLE": "orders", "IDENTIFIER": "ALL", "VALUE": 3.0}

    target = backend.write_results("results.main.dqm_results", [row], "IDENTIFIER", NOW)

    assert target == '"results"."main"."dqm_results"'
    assert client.execute('SELECT "VALUE" FROM results.main.dqm_results').fetchall() == [(3.0,)]


def _executor(result_table: str, **defaults: str) -> CheckExecutor:
    """Return an executor reading an attached catalog `ath` through the Athena backend, with `result_table`."""
    client = duckdb.connect()
    client.execute("ATTACH ':memory:' AS ath; ATTACH ':memory:' AS results")
    client.execute("CREATE TABLE ath.orders AS SELECT 1 AS id")
    config = Config.model_validate(
        {
            "name": "athena",
            "database_setup": "",
            "database_accessor": "ath",
            "defaults": {"table": "orders", "result_table": result_table, **defaults},
            "check_bundles": [
                {"name": "b", "checks": [{"check_type": "CountCheck", "check_column": "*", "lower_threshold": 1}]},
            ],
        },
    )
    executor = CheckExecutor(config, duckdb_client=client, send_alerts=False)
    executor.backend = AthenaBackend(client, "ath", None)
    return executor


def test_a_result_table_in_athena_fails_before_the_checks_query_it() -> None:
    """Not after every check scanned Athena (https://github.com/ottogroup/koality/issues/400); validate finds it."""
    executor = _executor("dqm_results")
    queries: list[str] = []
    original = executor.backend.query
    executor.backend.query = lambda sql: queries.append(sql) or original(sql)  # ty: ignore[invalid-assignment]

    with pytest.raises(DatabaseError, match="result_table 'dqm_results': Athena is read-only"):
        executor.run()

    assert queries == []
    assert any("Athena is read-only" in problem for problem in _executor("dqm_results").find_missing_columns())
    assert _executor("results.main.dqm_results").find_missing_columns() == []


def test_result_accessor_writes_a_plain_result_table_into_another_database() -> None:
    """With result_accessor, a result_table without a catalog is that database's, not Athena's.

    https://github.com/ottogroup/koality/issues/561; one that isn't attached is reported by validate --connect.
    """
    executor = _executor("dqm_results", result_accessor="results")

    executor.run()

    assert executor.duckdb_client.execute('SELECT "VALUE" FROM results.main.dqm_results').fetchall() == [(1.0,)]
    assert _executor("dqm_results", result_accessor="nowhere").find_missing_columns() == [
        "result_accessor: Database accessor 'nowhere' isn't an attached database; attached databases: ath, results.",
    ]


def test_a_result_table_in_another_read_only_database_is_refused_too(tmp_path: Path) -> None:
    """As by the default backend (https://github.com/ottogroup/koality/issues/552)."""
    path = tmp_path / "results.duckdb"
    duckdb.connect(str(path)).close()
    executor = _executor("results.main.dqm_results")
    executor.duckdb_client.execute(f"DETACH results; ATTACH '{path}' AS results (READ_ONLY)")

    (problem,) = executor.find_missing_columns()

    assert "its database 'results' is attached read-only" in problem
