# Copyright (c) 2026 koality maintainers
"""Integration tests for the backend layer: registry, entry points and the backend contract."""

import datetime as dt
import logging
from types import SimpleNamespace
from typing import ClassVar

import duckdb
import pytest

import koality.backends
import koality.exceptions
from koality.backends import (
    AthenaBackend,
    Backend,
    BigQueryBackend,
    DuckDBBackend,
    backend_for,
    register_backend,
)
from koality.executor import CheckExecutor
from koality.models import Config, DatabaseProvider

pytestmark = [pytest.mark.integration, pytest.mark.usefixtures("no_installed_plugins")]


def _provider(type_: str) -> DatabaseProvider:
    return DatabaseProvider(
        database_name="src",
        database_oid=1,
        path="",
        comment=None,
        tags={},
        internal=False,
        type=type_,
        readonly=False,
        encrypted=False,
        cipher=None,
    )


@pytest.mark.parametrize(
    ("provider", "expected"),
    [
        (None, DuckDBBackend),
        (_provider("duckdb"), DuckDBBackend),
        (_provider("postgres"), DuckDBBackend),
        (_provider("bigquery"), BigQueryBackend),
        (_provider("BigQuery"), BigQueryBackend),
        (_provider("athena"), AthenaBackend),
        (_provider("Athena"), AthenaBackend),
    ],
)
def test_backend_for_attached_database_type(provider: DatabaseProvider | None, expected: type[Backend]) -> None:
    """The backend is chosen by the database type; anything DuckDB attaches without its own backend uses DuckDB's."""
    backend = backend_for(duckdb.connect(), "src", provider)
    assert type(backend) is expected
    assert backend.database_accessor == "src"


def test_register_backend(registry: None) -> None:  # noqa: ARG001
    """A registered backend is used for its database type."""

    @register_backend
    class SnowflakeBackend(DuckDBBackend):
        type: ClassVar[str] = "snowflake"

    assert type(backend_for(duckdb.connect(), "src", _provider("Snowflake"))) is SnowflakeBackend


@pytest.mark.parametrize("backend", [Backend, object])
def test_register_backend_rejects_non_concrete_backends(registry: None, backend: type) -> None:  # noqa: ARG001
    """Registering an abstract backend or a non-backend fails at once, not when koality first uses it."""
    with pytest.raises(TypeError, match="not a concrete koality Backend subclass"):
        register_backend(backend)


def test_entry_point_backends_are_registered(
    registry: None,  # noqa: ARG001
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Backends from the `koality.backends` entry point group are registered once; broken ones are logged."""

    class MysqlBackend(DuckDBBackend):
        type: ClassVar[str] = "mysql"

    def broken() -> type[Backend]:
        msg = "plugin is broken"
        raise ImportError(msg)

    entries = [
        SimpleNamespace(load=lambda: MysqlBackend, value="good:MysqlBackend"),
        SimpleNamespace(load=broken, value="bad:Backend"),
        SimpleNamespace(load=lambda: object, value="other:NotABackend"),
        SimpleNamespace(load=lambda: Backend, value="abstract:Backend"),
    ]
    calls: list[str] = []

    def fake_entry_points(group: str) -> list[SimpleNamespace]:
        calls.append(group)
        return entries

    monkeypatch.setattr(koality.backends, "entry_points", fake_entry_points)
    monkeypatch.setattr(koality.backends, "_entry_points_loaded", False)

    with caplog.at_level(logging.ERROR):
        assert type(backend_for(duckdb.connect(), "src", _provider("mysql"))) is MysqlBackend
        backend_for(duckdb.connect(), "src", _provider("mysql"))

    assert calls == ["koality.backends"]
    assert "Could not load koality backend bad:Backend" in caplog.text
    assert "Could not load koality backend other:NotABackend" in caplog.text
    assert "Could not load koality backend abstract:Backend" in caplog.text


def test_entry_points_do_not_replace_backends_registered_in_code(
    registry: None,  # noqa: ARG001
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A backend registered in code before entry points are loaded keeps its type."""

    @register_backend
    class OwnMysqlBackend(DuckDBBackend):
        type: ClassVar[str] = "mysql"

    class PluginMysqlBackend(DuckDBBackend):
        type: ClassVar[str] = "mysql"

    entries = [SimpleNamespace(load=lambda: PluginMysqlBackend, value="plugin:MysqlBackend")]
    monkeypatch.setattr(koality.backends, "entry_points", lambda group: entries)  # noqa: ARG005
    monkeypatch.setattr(koality.backends, "_entry_points_loaded", False)

    assert type(backend_for(duckdb.connect(), "src", _provider("mysql"))) is OwnMysqlBackend


def test_entry_points_registering_on_import_do_not_replace_backends_registered_in_code(
    registry: None,  # noqa: ARG001
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A plugin that registers itself with the decorator when imported doesn't replace a backend registered in code."""

    @register_backend
    class OwnMysqlBackend(DuckDBBackend):
        type: ClassVar[str] = "mysql"

    def load() -> type[Backend]:
        @register_backend
        class PluginMysqlBackend(DuckDBBackend):
            type: ClassVar[str] = "mysql"

        return PluginMysqlBackend

    entries = [SimpleNamespace(load=load, value="plugin:MysqlBackend")]
    monkeypatch.setattr(koality.backends, "entry_points", lambda group: entries)  # noqa: ARG005
    monkeypatch.setattr(koality.backends, "_entry_points_loaded", False)

    assert type(backend_for(duckdb.connect(), "src", _provider("mysql"))) is OwnMysqlBackend


def test_failing_entry_point_registering_on_import_does_not_replace_backends_registered_in_code(
    registry: None,  # noqa: ARG001
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A plugin that registers itself on import and then fails to load doesn't replace a backend registered in code."""

    @register_backend
    class OwnMysqlBackend(DuckDBBackend):
        type: ClassVar[str] = "mysql"

    def load() -> type[Backend]:
        @register_backend
        class PluginMysqlBackend(DuckDBBackend):
            type: ClassVar[str] = "mysql"

        msg = "entry point names a missing attribute"
        raise AttributeError(msg)

    entries = [SimpleNamespace(load=load, value="plugin:missing")]
    monkeypatch.setattr(koality.backends, "entry_points", lambda group: entries)  # noqa: ARG005
    monkeypatch.setattr(koality.backends, "_entry_points_loaded", False)

    assert type(backend_for(duckdb.connect(), "src", _provider("mysql"))) is OwnMysqlBackend


def test_failing_entry_point_registering_on_import_does_not_replace_built_in_backends(
    registry: None,  # noqa: ARG001
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A plugin that registers itself on import and then fails to load doesn't replace a built-in backend."""

    def load() -> type[Backend]:
        @register_backend
        class PluginBigQueryBackend(BigQueryBackend):
            pass

        msg = "entry point names a missing attribute"
        raise AttributeError(msg)

    entries = [SimpleNamespace(load=load, value="plugin:missing")]
    monkeypatch.setattr(koality.backends, "entry_points", lambda group: entries)  # noqa: ARG005
    monkeypatch.setattr(koality.backends, "_entry_points_loaded", False)

    assert type(backend_for(duckdb.connect(), "src", _provider("bigquery"))) is BigQueryBackend


def test_executor_backend_follows_connection() -> None:
    """The executor's backend is rebuilt on the executor's current connection."""
    config = Config.model_validate(
        {"name": "b", "database_setup": "", "database_accessor": "", "defaults": {}, "check_bundles": []},
    )
    executor = CheckExecutor(config)
    assert executor.backend.duckdb_client is executor.duckdb_client

    executor.duckdb_client = duckdb.connect()

    assert executor.backend.duckdb_client is executor.duckdb_client


def test_duckdb_backend_contract() -> None:
    """DuckDBBackend resolves tables in its catalog, queries them, formats DuckDB literals and appends results."""
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src; CREATE TABLE src.main.orders AS SELECT 'O''Brien' AS shop")
    backend = DuckDBBackend(conn, "src", _provider("duckdb"))

    ref = backend.table_ref("orders")
    value = backend.format_filter_value("O'Brien", "=")
    assert ref == '"src"."orders"'
    assert value == "'O''Brien'"
    assert backend.query(f"SELECT count(*) FROM {ref} WHERE shop = {value}").fetchall() == [(1,)]  # noqa: S608

    row = {
        "DATE": "2024-01-01",
        "METRIC_NAME": "row_count",
        "TABLE": "orders",
        "IDENTIFIER": "ALL",
        "COLUMN": "*",
        "VALUE": 1.0,
        "LOWER_THRESHOLD": 0.0,
        "UPPER_THRESHOLD": 10.0,
        "RESULT": "SUCCESS",
    }
    now = dt.datetime(2024, 1, 2, tzinfo=dt.UTC)
    assert backend.write_results("dqm_results", [row, row], "IDENTIFIER", now) == '"src"."dqm_results"'
    assert conn.execute('SELECT count(*), max("INSERT_TIMESTAMP") FROM src.main.dqm_results').fetchall() == [
        (2, dt.datetime(2024, 1, 2)),  # noqa: DTZ001 - stored as naive UTC
    ]


@pytest.mark.parametrize("refreshes", [True, False])
def test_a_sql_server_table_another_run_created_is_found_after_refreshing_the_catalog(
    monkeypatch: pytest.MonkeyPatch,
    refreshes: bool,  # noqa: FBT001
) -> None:
    """The mssql extension's cached catalog doesn't know it until it's refreshed, so the results are appended to it.

    Here the table exists, but isn't found before `mssql_refresh_cache` (a stand-in) is called, and the CREATE fails,
    as SQL Server's does (https://github.com/ottogroup/koality/issues/900). If the refresh fails, the CREATE's error is
    reported.
    """
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    backend = DuckDBBackend(conn, "src", _provider("mssql"))
    row = {"DATE": "2024-01-01", "METRIC_NAME": "row_count", "TABLE": "t", "IDENTIFIER": "ALL", "RESULT": "SUCCESS"}
    now = dt.datetime(2024, 1, 2, tzinfo=dt.UTC)
    # Another run's
    backend.write_results("dqm_results", [row], "IDENTIFIER", now)
    refreshed: list[object] = []
    found = DuckDBBackend._table_exists  # noqa: SLF001
    monkeypatch.setattr(DuckDBBackend, "_table_exists", lambda self, ref: bool(refreshed) and found(self, ref))
    monkeypatch.setattr(DuckDBBackend, "_attached_database", lambda _self, _table: ("src", None, "mssql", False))

    class Connection:
        """The session: SQL Server fails a CREATE TABLE IF NOT EXISTS of a table the extension's catalog lacks."""

        def __getattr__(self, name: str) -> object:
            return getattr(conn, name)

        def execute(self, sql: str, parameters: list | None = None) -> duckdb.DuckDBPyConnection:
            if sql.startswith("SELECT mssql_refresh_cache("):
                if not refreshes:
                    return conn.execute("SELECT no_such_function()")
                refreshed.extend(parameters or [])
                return conn.execute("SELECT true")
            return conn.execute(sql.replace("CREATE TABLE IF NOT EXISTS", "CREATE TABLE"), parameters)

    backend.duckdb_client = Connection()  # ty: ignore[invalid-assignment]
    if not refreshes:
        with pytest.raises(koality.exceptions.DatabaseError) as raised:
            backend.write_results("dqm_results", [row], "IDENTIFIER", now)
        assert "already exists" in str(raised.value.__cause__)
        return

    assert backend.write_results("dqm_results", [row], "IDENTIFIER", now) == '"src"."dqm_results"'
    assert refreshed == ["src"]
    assert conn.execute("SELECT count(*) FROM src.dqm_results").fetchall() == [(2,)]


class _ApiBackend(Backend):
    """A backend whose data doesn't come from a DuckDB catalog, e.g. an API: rows are served from Python."""

    type: ClassVar[str] = "duckdb"
    rows: ClassVar[dict[str, list[tuple]]] = {"orders": [("2024-01-01", 1), ("2024-01-01", 2), ("2023-12-31", 3)]}
    written: ClassVar[list[dict]] = []

    def table_ref(self, table: str) -> str:
        values = ", ".join(f"(DATE '{d}', {i})" for d, i in self.rows[table])
        return f"(SELECT * FROM (VALUES {values}) t(d, id))"  # noqa: S608

    def query(self, sql: str) -> duckdb.DuckDBPyRelation:
        return self.duckdb_client.query(sql)

    def write_results(self, result_table: str, rows: list[dict], identifier_column: str, now: dt.datetime) -> str:  # noqa: ARG002
        self.written.extend(rows)
        return f"api:{result_table}"


def test_custom_backend_runs_checks_end_to_end(registry: None) -> None:  # noqa: ARG001
    """A registered backend for a source that isn't a DuckDB catalog serves the data and receives the results."""
    register_backend(_ApiBackend)
    _ApiBackend.written.clear()
    config = Config.model_validate(
        {
            "name": "api",
            "database_setup": "ATTACH ':memory:' AS api;",
            "database_accessor": "api",
            "defaults": {
                "result_table": "results",
                "filters": {"d": {"column": "d", "value": "2024-01-01", "type": "date"}},
            },
            "check_bundles": [
                {
                    "name": "b",
                    "checks": [
                        {"check_type": "CountCheck", "table": "orders", "check_column": "*", "lower_threshold": 1},
                    ],
                },
            ],
        },
    )

    executor = CheckExecutor(config)
    results = executor.run()

    assert type(executor.backend) is _ApiBackend
    assert results[0]["VALUE"] == 2
    assert [row["METRIC_NAME"] for row in _ApiBackend.written] == ["row_count"]


def test_executor_backend_follows_database_provider() -> None:
    """The executor's backend is rebuilt when its database_provider changes, so they never disagree."""
    config = Config.model_validate(
        {"name": "b", "database_setup": "", "database_accessor": "", "defaults": {}, "check_bundles": []},
    )
    executor = CheckExecutor(config)
    assert type(executor.backend) is DuckDBBackend

    executor.config.database_accessor = "bq"
    executor.database_provider = _provider("bigquery")

    assert type(executor.backend) is BigQueryBackend
    assert executor.backend is executor.backend
    assert executor.backend.database_accessor == "bq"

    executor.database_provider.type = "duckdb"

    assert type(executor.backend) is DuckDBBackend


@pytest.mark.parametrize("provider", [None, _provider("postgres")])
def test_backend_registered_for_duckdb_is_the_default(registry: None, provider: DatabaseProvider | None) -> None:  # noqa: ARG001
    """Replacing the "duckdb" backend also replaces the default for no accessor and types without a backend."""

    @register_backend
    class AuditedDuckDBBackend(DuckDBBackend):
        type: ClassVar[str] = "duckdb"

    assert type(backend_for(duckdb.connect(), "", provider)) is AuditedDuckDBBackend


def test_athena_keeps_its_backend_unless_one_is_registered_for_athena(registry: None) -> None:  # noqa: ARG001
    """A backend registered for "duckdb" doesn't apply to Athena, one registered for "athena" does.

    https://github.com/ottogroup/koality/issues/401
    """

    @register_backend
    class AuditedDuckDBBackend(DuckDBBackend):
        type: ClassVar[str] = "duckdb"

    assert type(backend_for(duckdb.connect(), "ath", _provider("athena"))) is AthenaBackend

    @register_backend
    class AuditedAthenaBackend(AthenaBackend):
        type: ClassVar[str] = "athena"

    assert type(backend_for(duckdb.connect(), "ath", _provider("athena"))) is AuditedAthenaBackend


def test_executor_keeps_an_assigned_backend() -> None:
    """A backend assigned to the executor is used as is, even if it was built for another database."""
    config = Config.model_validate(
        {"name": "b", "database_setup": "", "database_accessor": "", "defaults": {}, "check_bundles": []},
    )
    executor = CheckExecutor(config)
    backend = BigQueryBackend(executor.duckdb_client, "bq", _provider("bigquery"))

    executor.backend = backend

    assert executor.backend is backend


def test_columns_of_a_duckdb_table(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """The default Backend.columns binds a query on the table, keeping its column names; a missing table raises."""
    duckdb_client.execute("ATTACH ':memory:' AS src")
    duckdb_client.execute('CREATE TABLE src."Orders" (d DATE, "skuCode" VARCHAR, info STRUCT(shop VARCHAR))')
    backend = DuckDBBackend(duckdb_client, "src", _provider("duckdb"))

    assert backend.columns("Orders") == ["d", "skuCode", "info"]
    assert backend.column_types("Orders") == {"d": "DATE", "skuCode": "VARCHAR", "info": "STRUCT(shop VARCHAR)"}
    with pytest.raises(duckdb.CatalogException):
        backend.columns("returns")


def test_bigquery_columns_reads_information_schema(monkeypatch: pytest.MonkeyPatch) -> None:
    """BigQueryBackend.columns asks the dataset's INFORMATION_SCHEMA, so the table itself is never scanned."""
    duckdb_client = duckdb.connect()
    queries: list[str] = []

    def fake_query(_: BigQueryBackend, sql: str) -> duckdb.DuckDBPyRelation:
        queries.append(sql)
        found = "orders" in sql
        return duckdb_client.query(
            "SELECT * FROM (VALUES ('d', 'DATE'), ('shop', 'STRING')) t(column_name, data_type) WHERE ?",
            params=[found],
        )

    monkeypatch.setattr(BigQueryBackend, "query", fake_query)
    backend = BigQueryBackend(duckdb_client, "bq", _provider("bigquery"))

    assert backend.columns("my-project.sales.orders") == ["d", "shop"]
    assert queries == [
        (
            "SELECT column_name, data_type FROM `my-project.sales`.INFORMATION_SCHEMA.COLUMNS "
            "WHERE table_name = 'orders' ORDER BY ordinal_position"
        ),
    ]
    assert backend.column_types("my-project.sales.orders") == {"d": "DATE", "shop": "STRING"}
    with pytest.raises(koality.exceptions.DatabaseError, match=r"'sales\.returns' not found in BigQuery"):
        backend.columns("sales.returns")


def test_bigquery_columns_of_a_wildcard_table(monkeypatch: pytest.MonkeyPatch) -> None:
    """A wildcard table (events_*) has the columns of its newest table, as in BigQuery, and _TABLE_SUFFIX."""
    duckdb_client = duckdb.connect()
    queries: list[str] = []

    def fake_query(_: BigQueryBackend, sql: str) -> duckdb.DuckDBPyRelation:
        queries.append(sql)
        return duckdb_client.query(
            "SELECT * FROM (VALUES ('d', 'DATE'), ('shop', 'STRING')) t(column_name, data_type)",
        )

    monkeypatch.setattr(BigQueryBackend, "query", fake_query)
    backend = BigQueryBackend(duckdb_client, "bq", _provider("bigquery"))

    assert backend.columns("analytics.events_*") == ["d", "shop", "_TABLE_SUFFIX"]
    assert queries == [
        (
            "SELECT column_name, data_type FROM `analytics`.INFORMATION_SCHEMA.COLUMNS "
            "WHERE table_name = (SELECT table_name FROM `analytics`.INFORMATION_SCHEMA.TABLES "
            "WHERE STARTS_WITH(table_name, 'events_') AND table_type = 'BASE TABLE' "
            "ORDER BY creation_time DESC LIMIT 1) ORDER BY ordinal_position"
        ),
    ]
    assert backend.column_types("analytics.events_*")["_TABLE_SUFFIX"] == "STRING"


def test_bigquery_columns_of_an_ingestion_time_partitioned_table(monkeypatch: pytest.MonkeyPatch) -> None:
    """INFORMATION_SCHEMA lists _PARTITIONTIME but not _PARTITIONDATE, which can be filtered on as well."""
    duckdb_client = duckdb.connect()

    def fake_query(_: BigQueryBackend, __: str) -> duckdb.DuckDBPyRelation:
        return duckdb_client.query(
            "SELECT * FROM (VALUES ('d', 'DATE'), ('_PARTITIONTIME', 'TIMESTAMP')) t(column_name, data_type)",
        )

    monkeypatch.setattr(BigQueryBackend, "query", fake_query)
    backend = BigQueryBackend(duckdb_client, "bq", _provider("bigquery"))

    assert backend.columns("sales.orders") == ["d", "_PARTITIONTIME", "_PARTITIONDATE"]
    assert backend.column_types("sales.orders") == {
        "d": "DATE",
        "_PARTITIONTIME": "TIMESTAMP",
        "_PARTITIONDATE": "DATE",
    }


@pytest.mark.parametrize("table", ["orders", "sales.`orders", "`orders`"])
def test_bigquery_columns_rejects_names_it_cannot_look_up(table: str) -> None:
    """A BigQuery table must be dataset.table or project.dataset.table, each part quoted or not."""
    backend = BigQueryBackend(duckdb.connect(), "bq", _provider("bigquery"))

    with pytest.raises(koality.exceptions.DatabaseError, match=r"must be written as dataset\.table"):
        backend.columns(table)


@pytest.mark.parametrize(
    ("table", "ref", "dataset"),
    [
        ("sales.orders", "`sales.orders`", "`sales`"),
        ("my-project.sales.orders", "`my-project.sales.orders`", "`my-project.sales`"),
        ("`sales`.orders", "`sales`.`orders`", "`sales`"),
        ('"sales"."order"', "`sales`.`order`", "`sales`"),
        ("sales . orders", "`sales`.`orders`", "`sales`"),
        # As BigQuery's own SQL writes it
        ("`my-project.sales.orders`", "`my-project.sales.orders`", "`my-project`.`sales`"),
        ("my-project.`sales.orders`", "`my-project`.`sales.orders`", "`my-project`.`sales`"),
        # A domain-scoped project's ID has a dot (https://github.com/ottogroup/koality/issues/820)
        ("`example.com:shop`.sales.orders", "`example.com:shop`.`sales`.`orders`", "`example.com:shop`.`sales`"),
        ("`example.com:shop.sales.orders`", "`example.com:shop.sales.orders`", "`example.com:shop`.`sales`"),
    ],
)
def test_bigquery_resolves_a_table_with_quoted_parts_part_by_part(
    monkeypatch: pytest.MonkeyPatch,
    table: str,
    ref: str,
    dataset: str,
) -> None:
    """A table written with quoted parts is in backticks part by part (https://github.com/ottogroup/koality/issues/319).

    Wrapped as a whole, `` `sales`.orders `` was `` ``sales`.orders` ``.
    """
    duckdb_client = duckdb.connect()
    queries: list[str] = []

    def fake_query(_: BigQueryBackend, sql: str) -> duckdb.DuckDBPyRelation:
        queries.append(sql)
        return duckdb_client.query("SELECT * FROM (VALUES ('d', 'DATE')) t(column_name, data_type)")

    monkeypatch.setattr(BigQueryBackend, "query", fake_query)
    backend = BigQueryBackend(duckdb_client, "bq", _provider("bigquery"))

    assert backend.table_ref(table) == ref
    assert backend.columns(table) == ["d"]
    assert f" FROM {dataset}.INFORMATION_SCHEMA.COLUMNS " in queries[0]


TRANSIENT = (
    "Binder Error: Query execution failed: Error in non-idempotent operation: Error encountered during execution. "
    "Retrying may solve the problem."
)


class _FlakyConnection:
    """A DuckDB connection whose first `failures` BigQuery statements fail with `error`."""

    def __init__(self, failures: int, error: str) -> None:
        self.failures, self.error, self.bigquery = failures, error, []

    def _run(self, statement: str) -> str:
        if "bigquery_query(" in statement or "bigquery_execute(" in statement:
            self.bigquery.append(statement)
            if len(self.bigquery) <= self.failures:
                raise duckdb.BinderException(self.error)
        return f"relation of {statement}"

    execute = query = _run


@pytest.mark.parametrize(
    ("failures", "error", "attempts", "succeeds"),
    [
        pytest.param(2, TRANSIENT, 3, True, id="transient, then succeeds"),
        pytest.param(3, TRANSIENT, 3, False, id="transient each time"),
        pytest.param(1, "Exceeded rate limits: too many table update operations", 2, True, id="rate limit"),
        pytest.param(1, "Not found: Table p:ds.t was not found in location US", 1, False, id="not transient"),
        pytest.param(1, "Not found: Table p:ds.ratelimit_log was not found in location US", 1, False, id="name"),
        pytest.param(
            1,
            "Binder Error: Access Denied\n\nLINE 1: SELECT 'rate limit'\n               ^",
            1,
            False,
            id="statement",
        ),
        # https://github.com/ottogroup/koality/issues/791
        pytest.param(1, f"Binder Error: 'a\nLINE 2: b': {TRANSIENT}", 2, True, id="after a quoted line break"),
    ],
)
def test_bigquery_retries_a_read_that_failed_transiently(
    monkeypatch: pytest.MonkeyPatch,
    failures: int,
    error: str,
    attempts: int,
    succeeds: bool,  # noqa: FBT001
) -> None:
    """A read whose job failed transiently runs again, with backoff (https://github.com/ottogroup/koality/issues/222).

    It runs to completion into a TEMP table, which the returned relation reads, so using the relation doesn't run the
    BigQuery job again (outside the retry).
    """
    delays: list[float] = []
    monkeypatch.setattr("koality.backends.bigquery.time.sleep", delays.append)
    backend = BigQueryBackend(duckdb.connect(), "bq", _provider("bigquery"))
    connection = _FlakyConnection(failures, error)
    backend.duckdb_client = connection  # ty: ignore[invalid-assignment]

    if succeeds:
        assert backend.query("SELECT 1") == 'relation of SELECT * FROM "temp".main.koality_bigquery_result'
    else:
        with pytest.raises(duckdb.BinderException):
            backend.query("SELECT 1")

    assert len(connection.bigquery) == attempts
    assert all(statement.startswith("CREATE OR REPLACE TEMP TABLE") for statement in connection.bigquery)
    assert delays == [1.0, 2.0][: attempts - 1]


def test_bigquery_masks_the_executors_values_in_its_retry_warning(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The error may repeat a -dsv value (https://github.com/ottogroup/koality/issues/465)."""
    monkeypatch.setattr("koality.backends.bigquery.time.sleep", lambda _: None)
    duckdb_client = duckdb.connect()
    duckdb_client.execute("ATTACH ':memory:' AS bq")
    config = Config.model_validate(
        {
            "name": "masked",
            "database_setup": "",
            "database_accessor": "bq",
            "defaults": {},
            "check_bundles": [
                {
                    "name": "b",
                    "defaults": {"table": "t"},
                    "checks": [{"check_type": "CountCheck", "check_column": "*", "lower_threshold": 1}],
                },
            ],
        },
    )
    executor = CheckExecutor(config, duckdb_client=duckdb_client, masked_values=["s3cr3t-token"])
    executor.database_provider = _provider("bigquery")
    backend = executor.backend
    assert isinstance(backend, BigQueryBackend)
    backend.duckdb_client = _FlakyConnection(1, f"{TRANSIENT} (token s3cr3t-token)")  # ty: ignore[invalid-assignment]

    with caplog.at_level(logging.WARNING, logger="koality.backends.bigquery"):
        backend.query("SELECT 1")

    assert "retrying (1 of 2)" in caplog.text
    assert "(token ***)" in caplog.text
    assert "s3cr3t" not in caplog.text
    # Also the backends of other databases (a ReconciliationCheck's) and one assigned
    duckdb_client.execute("ATTACH ':memory:' AS other")
    assert executor.backend_of("other").masked_values == ("s3cr3t-token",)
    executor.backend = DuckDBBackend(duckdb_client, "bq", None)
    assert executor.backend.masked_values == ("s3cr3t-token",)


def test_bigquery_does_not_retry_a_write(monkeypatch: pytest.MonkeyPatch) -> None:
    """A failed write may have taken effect ("non-idempotent operation"): run again, it could write results twice."""
    monkeypatch.setattr("koality.backends.bigquery.time.sleep", lambda _: pytest.fail("a write was retried"))
    backend = BigQueryBackend(duckdb.connect(), "bq", _provider("bigquery"))
    connection = _FlakyConnection(1, TRANSIENT)
    backend.duckdb_client = connection  # ty: ignore[invalid-assignment]

    with pytest.raises(duckdb.BinderException):
        backend.query("INSERT INTO ds.t VALUES (1)")

    (call,) = connection.bigquery
    assert call.startswith("CALL bigquery_execute")


def test_bigquery_reads_run_into_a_temp_table() -> None:
    """A read's rows are in a DuckDB TEMP table, which the next read replaces."""
    conn = duckdb.connect()
    backend = BigQueryBackend(conn, "bq", _provider("bigquery"))
    conn.execute("CREATE MACRO bigquery_query(accessor, sql) AS TABLE SELECT sql AS q")

    relation = backend.query("SELECT 1")

    assert relation.fetchall() == [("SELECT 1",)]
    assert conn.execute("SELECT q FROM temp.main.koality_bigquery_result").fetchall() == [("SELECT 1",)]
