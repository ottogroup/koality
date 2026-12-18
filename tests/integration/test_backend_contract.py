# Copyright (c) 2026 koality maintainers
"""Contract suite: every check type gives the same results on every backend.

The same fixture data and check configs run through `CheckExecutor` once per backend: the session's in-memory DuckDB
database, an attached DuckDB file, an attached SQLite file, a DuckLake and Delta tables in a directory, and (marked
`services`, opt-in with KOALITY_SERVICES=1) emulated services started with testcontainers: Postgres, MySQL, MariaDB,
SQL Server, ClickHouse, Oracle, Parquet and CSV files on S3 (moto), Parquet files on Azure Blob Storage (Azurite) and
Google Cloud Storage (fake-gcs-server), Iceberg through a REST catalog, BigQuery (goccy/bigquery-emulator) and Delta
tables in Unity Catalog OSS. The data is adversarial on purpose: quotes in values and filter values, NULLs, a
mixed-case table and column, an empty table and (where the backend has structs) a dotted struct column.
"""

import base64
import datetime as dt
import difflib
import email.utils
import functools
import hashlib
import hmac
import json
import logging
import math
import os
import platform
import statistics
import threading
import time
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterator, Mapping
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, ClassVar

import duckdb
import pytest
from duckdb.sqltypes import DuckDBPyType

from koality.backends import (
    BigQueryBackend,
    DuckDBBackend,
    SnowflakeBackend,
    bigquery_literal,
    duckdb_catalog,
    register_backend,
)
from koality.exceptions import DatabaseError
from koality.executor import (
    CHECK_MAP,
    CheckExecutor,
    create_checks,
    data_requirements,
    fetch_parts,
    fetches_remote_rows,
    source_aggregate,
)
from koality.models import Config
from koality.utils import DUCKDB_DIALECT, sql_literal

if TYPE_CHECKING:
    from testcontainers.core.network import Network

pytestmark = [pytest.mark.integration, pytest.mark.usefixtures("no_installed_plugins")]

DATE = "2024-01-10"
DATE_FILTER = {"d": {"column": "d", "value": DATE, "type": "date"}}

# `{p}` is the catalog prefix ("" for the session's database, "src." for an attached one)
FIXTURE_SQL = """
CREATE TABLE {p}"ShopOrders" (d DATE, shop VARCHAR, amount DOUBLE, "skuCode" VARCHAR, status VARCHAR);
INSERT INTO {p}"ShopOrders"
    SELECT DATE '2024-01-01' + CAST(i AS INTEGER), s.shop, s.amount, s.sku, 'ok'
    FROM range(9) t(i), (VALUES ('A', 10.0, 'A-1'), ('B', 20.0, 'B-1')) s(shop, amount, sku);
INSERT INTO {p}"ShopOrders" VALUES
    (DATE '2024-01-10', 'A', 10.0, 'A-1', 'ok'),
    (DATE '2024-01-10', 'O''Brien', NULL, 'X 1', 'ok'),
    (DATE '2024-01-10', 'O''Brien', 30.0, 'O-2', NULL),
    (DATE '2024-01-10', 'B', 40.0, 'A-1', 'cancelled');
CREATE TABLE {p}shops (shop VARCHAR);
INSERT INTO {p}shops VALUES ('A'), ('O''Brien');
CREATE TABLE {p}daily_metrics (d DATE, revenue DOUBLE);
INSERT INTO {p}daily_metrics VALUES
    (DATE '2024-01-01', 100), (DATE '2024-01-02', 102), (DATE '2024-01-03', 98), (DATE '2024-01-04', 101),
    (DATE '2024-01-05', 99), (DATE '2024-01-06', 100), (DATE '2024-01-07', 103), (DATE '2024-01-08', 97),
    (DATE '2024-01-09', 100), (DATE '2024-01-10', 150);
CREATE TABLE {p}empty_orders (d DATE, shop VARCHAR);
CREATE TABLE {p}flags (d DATE, shop VARCHAR, active BOOLEAN);
INSERT INTO {p}flags VALUES
    (DATE '2024-01-10', 'A', TRUE), (DATE '2024-01-10', 'B', TRUE), (DATE '2024-01-10', 'C', FALSE),
    (DATE '2024-01-10', 'D', NULL), (DATE '2024-01-09', 'A', TRUE);
CREATE TABLE {p}keywords ("select" DATE, "order" VARCHAR, "group" VARCHAR);
INSERT INTO {p}keywords VALUES
    (DATE '2024-01-10', 'A', 'x'), (DATE '2024-01-10', 'A', NULL), (DATE '2024-01-10', 'B', NULL),
    (DATE '2024-01-09', 'A', NULL);
CREATE TABLE {p}loads (d DATE, event_time TIMESTAMP, loaded_at TIMESTAMPTZ);
INSERT INTO {p}loads VALUES
    (DATE '2024-01-10', TIMESTAMP '2024-01-10 10:00:00', TIMESTAMPTZ '2024-01-10 10:30:00+00'),
    (DATE '2024-01-10', TIMESTAMP '2024-01-10 11:00:00', TIMESTAMPTZ '2024-01-10 13:00:00+01'),
    (DATE '2024-01-10', TIMESTAMP '2024-01-10 23:00:00', TIMESTAMPTZ '2024-01-11 01:00:00+00'),
    (DATE '2024-01-10', TIMESTAMP '2024-01-10 12:00:00', NULL),
    (DATE '2024-01-09', TIMESTAMP '2024-01-09 10:00:00', TIMESTAMPTZ '2024-01-10 10:00:00+00');
CREATE TABLE {p}raw_orders (d DATE, amount VARCHAR, ordered_at VARCHAR);
INSERT INTO {p}raw_orders VALUES
    (DATE '2024-01-10', '10.5', '2024-01-10 08:00:00'), (DATE '2024-01-10', 'n/a', 'yesterday'),
    (DATE '2024-01-10', NULL, '2024-01-09 22:30:00'), (DATE '2024-01-10', '25', '2024-01-11 06:00:00'),
    (DATE '2024-01-09', '7', '2024-01-09 12:00:00');
"""

STRUCT_SQL = """
CREATE TABLE {p}events (d DATE, info STRUCT(shop VARCHAR));
INSERT INTO {p}events VALUES
    (DATE '2024-01-10', {{'shop': 'A'}}), (DATE '2024-01-10', {{'shop': NULL}}),
    (DATE '2024-01-10', NULL), (DATE '2024-01-10', {{'shop': 'O''Brien'}});
"""


def _fixture_sql(p: str, *, structs: bool) -> str:
    """Return the fixture SQL with catalog prefix `p`, with the struct table if the backend has structs."""
    return FIXTURE_SQL.format(p=p) + (STRUCT_SQL.format(p=p) if structs else "")


@dataclass(frozen=True)
class Backend:
    """A backend: how to set up the fixture data and how a config reaches it."""

    name: str
    accessor: str
    has_structs: bool
    # Returns the config's database_setup; a service backend's from the session fixture named by `service`
    database_setup: Callable[[Path], str] | None = field(default=None, repr=False)
    service: str | None = None
    # Prepended to the cases' table names, e.g. BigQuery's dataset
    table_prefix: str = ""


def _setup_delta(tmp_path: Path) -> str:
    """Write each fixture table as a Delta table (partitioned by its date `d`, if any); return views over them."""
    conn = duckdb.connect()
    conn.execute("LOAD delta")
    conn.execute(_fixture_sql("", structs=True))
    views = []
    for (table,) in conn.execute("SHOW TABLES").fetchall():
        path = tmp_path / "delta" / table
        partitioned = "d" in conn.table(f'"{table}"').columns
        conn.execute(f"COPY \"{table}\" TO '{path}' (FORMAT delta{', PARTITION_BY (d)' if partitioned else ''})")
        views.append(f"CREATE VIEW \"{table}\" AS SELECT * FROM delta_scan('{path}')")  # noqa: S608
    conn.close()
    return "LOAD delta; " + "; ".join(views)


def _setup_attached(attach: str, *, structs: bool) -> Callable[[Path], str]:
    def setup(tmp_path: Path) -> str:
        statement = attach.format(path=tmp_path / "source.db")
        conn = duckdb.connect()
        conn.execute(statement)
        conn.execute(_fixture_sql("src.", structs=structs))
        conn.close()
        return statement

    return setup


BACKENDS = [
    Backend(
        "duckdb_memory",
        accessor="",
        has_structs=True,
        database_setup=lambda _: _fixture_sql("", structs=True),
    ),
    Backend(
        "duckdb_file",
        accessor="src",
        has_structs=True,
        database_setup=_setup_attached("ATTACH '{path}' AS src", structs=True),
    ),
    Backend(
        "sqlite",
        accessor="src",
        has_structs=False,
        database_setup=_setup_attached("ATTACH '{path}' AS src (TYPE sqlite)", structs=False),
    ),
    # A DuckLake catalog: metadata in a DuckDB file, data as Parquet files in a local directory
    # (https://github.com/ottogroup/koality/issues/446)
    Backend(
        "ducklake",
        accessor="src",
        has_structs=True,
        database_setup=_setup_attached("ATTACH 'ducklake:{path}' AS src (DATA_PATH '{path}.files')", structs=True),
    ),
    # A Delta table per fixture table in a local directory, read through views over delta_scan
    # (https://github.com/ottogroup/koality/issues/570)
    Backend("delta", accessor="memory", has_structs=True, database_setup=_setup_delta),
]


# Service backends: containers are started once per session, and only with KOALITY_SERVICES=1 (see CONTRIBUTING.md)
SERVICES_ENV = "KOALITY_SERVICES"
POSTGRES_IMAGE = "postgres:17-alpine"
MYSQL_IMAGE = "mysql:8.4"
MARIADB_IMAGE = "mariadb:11.4"
# SQL Server's image is amd64-only and doesn't run emulated on arm64, where Azure SQL Edge (T-SQL as well) stands in
SQLSERVER_IMAGE = (
    "mcr.microsoft.com/azure-sql-edge:1.0.7"
    if platform.machine().lower() in {"arm64", "aarch64"}
    else "mcr.microsoft.com/mssql/server:2022-CU28-GDR1-ubuntu-22.04"
)
# The container's throwaway sa password, which SQL Server requires to be complex
SQLSERVER_PASSWORD = "Koality-1234"  # noqa: S105
MOTO_IMAGE = "motoserver/moto:5.2.6"
AZURITE_IMAGE = "mcr.microsoft.com/azure-storage/azurite:3.35.0"
FAKE_GCS_IMAGE = "fsouza/fake-gcs-server:1.52.2"
# Azurite's well-known development account and key
AZURITE_ACCOUNT = "devstoreaccount1"
AZURITE_KEY = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="
ICEBERG_REST_IMAGE = "apache/iceberg-rest-fixture:1.10.1"
BIGQUERY_EMULATOR_IMAGE = "ghcr.io/goccy/bigquery-emulator:0.8.1"
UNITY_CATALOG_IMAGE = "unitycatalog/unitycatalog:v0.7.0"
CLICKHOUSE_IMAGE = "clickhouse/clickhouse-server:25.8-alpine"
ORACLE_IMAGE = "gvenzl/oracle-free:23.26.4-slim-faststart"
# Oracle Free takes about 1.6 GB for itself, so it's killed during its start in a Docker VM with less than this
ORACLE_MEMORY = 3 * 1024**3
S3_KEY = "koality"

SERVICE_BACKENDS = [
    Backend("postgres", accessor="src", has_structs=False, service="postgres_service"),
    Backend("mysql", accessor="src", has_structs=False, service="mysql_service"),
    Backend("mariadb", accessor="src", has_structs=False, service="mariadb_service"),
    Backend("sqlserver", accessor="src", has_structs=False, service="sqlserver_service"),
    Backend("s3_parquet", accessor="", has_structs=True, service="s3_parquet_service"),
    Backend("s3_csv", accessor="", has_structs=False, service="s3_csv_service"),
    Backend("azure_parquet", accessor="", has_structs=True, service="azure_parquet_service"),
    Backend("gcs_parquet", accessor="", has_structs=True, service="gcs_parquet_service"),
    Backend("iceberg_rest", accessor="src", has_structs=True, service="iceberg_service", table_prefix="contract."),
    Backend("bigquery_emulator", accessor="bq", has_structs=True, service="bigquery_service", table_prefix="contract."),
    Backend("unity_catalog", accessor="src", has_structs=True, service="unity_catalog_service"),
    Backend("clickhouse", accessor="src", has_structs=False, service="clickhouse_service"),
    # Read without a database_accessor, where DuckDB evaluates some expressions wrongly on the extension's scan
    # (https://github.com/ottogroup/koality/issues/580)
    Backend("clickhouse_direct", accessor="", has_structs=False, service="clickhouse_service", table_prefix="src."),
    # Read without a database_accessor, where MySQL's extension sends a whole query to MySQL
    # (https://github.com/ottogroup/koality/issues/891) and SQL Server's loses a filter of a CTE read twice
    # (https://github.com/ottogroup/koality/issues/901)
    Backend("mysql_direct", accessor="", has_structs=False, service="mysql_service", table_prefix="src."),
    Backend("sqlserver_direct", accessor="", has_structs=False, service="sqlserver_service", table_prefix="src."),
    Backend("oracle", accessor="src", has_structs=False, service="oracle_service"),
    Backend("oracle_oci", accessor="src", has_structs=False, service="oracle_oci_service"),
]


@dataclass(frozen=True)
class Service:
    """A started service with the fixture data: the database_setup reaching it, and the backend to use for it."""

    database_setup: str
    backend: type[BigQueryBackend] | None = None


@dataclass(frozen=True)
class S3:
    """The moto S3 server: its endpoint from the host, and the network other containers reach it on as `moto`."""

    endpoint: str
    network: "Network"
    secret_sql: str


@dataclass(frozen=True)
class FileStore:
    """An object store with a bucket (container) `files`: the secret reaching it and the bucket's URL.

    `upload` puts a local file at a path in the bucket, for a store DuckDB can't write to (the GCS emulator); without
    it, DuckDB writes the files itself.
    """

    secret_sql: str
    url: str
    upload: Callable[[Path, str], None] | None = None


class EmulatorBigQueryBackend(BigQueryBackend):
    """The BigQuery backend, reading results through the REST API.

    The bigquery extension always opens the Storage Read API's gRPC channel with TLS, which the emulator
    doesn't serve.
    """

    query_options: ClassVar[Mapping[str, object]] = {"use_rest_api": True}


def _fixture_tables(*, structs: bool) -> duckdb.DuckDBPyConnection:
    """Return an in-memory connection with the fixture tables, to copy into a service."""
    conn = duckdb.connect()
    conn.execute(_fixture_sql("", structs=structs))
    return conn


def _connect(
    setup: str,
    attempts: int = 30,
    retry_on: type[duckdb.Error] | tuple[type[duckdb.Error], ...] = duckdb.IOException,
) -> duckdb.DuckDBPyConnection:
    """Return a connection that ran `setup`, retrying while a just-started service refuses connections."""
    for _ in range(attempts - 1):
        conn = duckdb.connect()
        try:
            return conn.execute(setup)
        except retry_on:
            conn.close()
            time.sleep(1)
    return duckdb.connect().execute(setup)


def _execute_each(conn: duckdb.DuckDBPyConnection, sql: str) -> None:
    """Run each statement of `sql` in its own transaction (Iceberg can't insert into a table it created in one)."""
    for statement in duckdb.extract_statements(sql):
        conn.execute(statement)


@pytest.fixture(scope="session")
def services_enabled() -> None:
    """Skip the service backends unless enabled (they need Docker and the `services` dependency group)."""
    if not os.environ.get(SERVICES_ENV):
        pytest.skip(f"Set {SERVICES_ENV}=1 to run the contract suite against emulated services (needs Docker).")
    try:
        import testcontainers  # noqa: F401, PLC0415
    except ImportError:
        pytest.fail("The service backends need testcontainers: install it with `uv sync --group services`.")


@pytest.fixture(scope="session")
def postgres_service(services_enabled: None) -> Iterator[Service]:  # noqa: ARG001
    """Start Postgres with the fixture tables, attached through DuckDB's postgres extension."""
    from testcontainers.core.container import DockerContainer  # noqa: PLC0415
    from testcontainers.core.wait_strategies import LogMessageWaitStrategy  # noqa: PLC0415

    container = (
        DockerContainer(POSTGRES_IMAGE)
        .with_envs(**{f"POSTGRES_{name}": "koality" for name in ("USER", "PASSWORD", "DB")})
        .with_exposed_ports(5432)
        # The server restarts once after initializing the database
        .waiting_for(LogMessageWaitStrategy("database system is ready to accept connections", times=2))
    )
    with container:
        host, port = container.get_container_host_ip(), container.get_exposed_port(5432)
        setup = (
            "INSTALL postgres; LOAD postgres; "
            f"ATTACH 'host={host} port={port} user=koality password=koality dbname=koality' AS src (TYPE postgres)"
        )
        conn = _connect(setup)
        _execute_each(conn, _fixture_sql("src.", structs=False))
        conn.close()
        yield Service(setup)


def _mysql_service(image: str, env_prefix: str, ready: str) -> Iterator[Service]:
    """Start MySQL or MariaDB (`image`) with the fixture tables, attached through DuckDB's mysql extension.

    https://github.com/ottogroup/koality/issues/447
    """
    from testcontainers.core.container import DockerContainer  # noqa: PLC0415
    from testcontainers.core.wait_strategies import LogMessageWaitStrategy  # noqa: PLC0415

    container = (
        DockerContainer(image)
        .with_envs(**{f"{env_prefix}_ROOT_PASSWORD": "koality", f"{env_prefix}_DATABASE": "koality"})
        .with_exposed_ports(3306)
        # The server starts twice: once to initialize the database, then to serve on 3306
        .waiting_for(LogMessageWaitStrategy(ready))
    )
    with container:
        host, port = container.get_container_host_ip(), container.get_exposed_port(3306)
        setup = (
            "INSTALL mysql; LOAD mysql; "
            f"ATTACH 'host={host} port={port} user=root password=koality database=koality' AS src (TYPE mysql)"
        )
        conn = _connect(setup)
        # The extension writes a TIMESTAMPTZ as the session time zone's local time, without its offset, and koality
        # reads in UTC: write in UTC too, so the fixture's instants don't depend on the machine's time zone
        conn.execute("SET TimeZone = 'UTC'")
        _execute_each(conn, _fixture_sql("src.", structs=False))
        conn.close()
        yield Service(setup)


@pytest.fixture(scope="session")
def mysql_service(services_enabled: None) -> Iterator[Service]:  # noqa: ARG001
    """Start MySQL with the fixture tables."""
    yield from _mysql_service(MYSQL_IMAGE, "MYSQL", "port: 3306  MySQL Community Server")


@pytest.fixture(scope="session")
def mariadb_service(services_enabled: None) -> Iterator[Service]:  # noqa: ARG001
    """Start MariaDB with the fixture tables, which DuckDB's mysql extension attaches too."""
    yield from _mysql_service(MARIADB_IMAGE, "MARIADB", "port: 3306  mariadb.org binary distribution")


@pytest.fixture(scope="session")
def sqlserver_service(services_enabled: None) -> Iterator[Service]:  # noqa: ARG001
    """Start SQL Server with the fixture tables, attached through the community mssql extension.

    https://github.com/ottogroup/koality/issues/450
    """
    from testcontainers.core.container import DockerContainer  # noqa: PLC0415
    from testcontainers.core.wait_strategies import LogMessageWaitStrategy  # noqa: PLC0415

    container = (
        DockerContainer(SQLSERVER_IMAGE)
        .with_envs(ACCEPT_EULA="Y", MSSQL_SA_PASSWORD=SQLSERVER_PASSWORD)
        .with_exposed_ports(1433)
        .waiting_for(LogMessageWaitStrategy("SQL Server is now ready for client connections"))
    )
    with container:
        host, port = container.get_container_host_ip(), container.get_exposed_port(1433)
        login = f"Server={host},{port};User Id=sa;Password={SQLSERVER_PASSWORD};Encrypt=no"
        # The server logs that it's ready before it accepts the login, which the extension raises as invalid input
        not_ready = (duckdb.IOException, duckdb.InvalidInputException)
        conn = _connect(
            f"INSTALL mssql FROM community; LOAD mssql; ATTACH '{login};Database=master' AS master (TYPE mssql)",
            retry_on=not_ready,
        )
        try:
            conn.execute("SELECT mssql_exec('master', 'CREATE DATABASE koality')")
        finally:
            conn.close()
        # The extension's own text types, MSSQL_VARCHAR(n) (https://github.com/ottogroup/koality/issues/477)
        setup = f"INSTALL mssql FROM community; LOAD mssql; ATTACH '{login};Database=koality' AS src (TYPE mssql)"
        conn = _connect(setup, retry_on=not_ready)
        try:
            _execute_each(conn, _fixture_sql("src.", structs=False))
        finally:
            conn.close()
        yield Service(setup)


@pytest.fixture(scope="session")
def clickhouse_service(services_enabled: None) -> Iterator[Service]:  # noqa: ARG001
    """Start ClickHouse with the fixture tables, attached through the community clickhouse_scanner extension.

    https://github.com/ottogroup/koality/issues/568
    """
    from testcontainers.core.container import DockerContainer  # noqa: PLC0415
    from testcontainers.core.wait_strategies import HttpWaitStrategy  # noqa: PLC0415

    container = (
        DockerContainer(CLICKHOUSE_IMAGE)
        .with_envs(**{f"CLICKHOUSE_{name}": "koality" for name in ("DB", "USER", "PASSWORD")})
        .with_exposed_ports(8123, 9000)
        .waiting_for(HttpWaitStrategy(8123, "/ping"))
    )
    with container:
        host, port = container.get_container_host_ip(), container.get_exposed_port(9000)
        setup = (
            "INSTALL clickhouse_scanner FROM community; LOAD clickhouse_scanner; "
            f"CREATE SECRET clickhouse (TYPE clickhouse, HOST '{host}', PORT {port}, USER 'koality', "
            "PASSWORD 'koality', DATABASE 'koality'); "
            "ATTACH '' AS src (TYPE clickhouse, SECRET clickhouse)"
        )
        conn = _connect(setup)
        try:
            # The extension writes a TIMESTAMP as the session time zone's local time, which koality's connection
            # has in UTC: write in UTC too, so the fixture's instants don't depend on the machine's time zone
            conn.execute("SET TimeZone = 'UTC'")
            _execute_each(conn, _fixture_sql("src.", structs=False))
        finally:
            conn.close()
        yield Service(setup)


@pytest.fixture(scope="session")
def oracle_address(services_enabled: None) -> Iterator[tuple[str, int]]:  # noqa: ARG001
    """Start Oracle Free with the fixture tables; return its host and port.

    https://github.com/ottogroup/koality/issues/571
    """
    from testcontainers.core.container import DockerContainer  # noqa: PLC0415
    from testcontainers.core.docker_client import DockerClient  # noqa: PLC0415
    from testcontainers.core.wait_strategies import LogMessageWaitStrategy  # noqa: PLC0415

    if (memory := DockerClient().client.info()["MemTotal"]) < ORACLE_MEMORY:
        pytest.skip(f"Oracle Free needs about 3 GB of memory, Docker has {memory / 1024**3:.1f} GB")
    container = (
        DockerContainer(ORACLE_IMAGE)
        .with_envs(**dict.fromkeys(("ORACLE_PASSWORD", "APP_USER", "APP_USER_PASSWORD"), "koality"))
        .with_exposed_ports(1521)
        .waiting_for(LogMessageWaitStrategy("DATABASE IS READY TO USE!").with_startup_timeout(300))
    )
    with container:
        address = container.get_container_host_ip(), container.get_exposed_port(1521)
        conn = _connect(_oracle_scanner_setup(*address))
        try:
            conn.execute("SET TimeZone = 'UTC'")
            _execute_each(conn, _fixture_sql("src.", structs=False))
        finally:
            conn.close()
        yield address


def _oracle_scanner_setup(host: str, port: int) -> str:
    """Return the setup attaching Oracle through the community oracle_scanner extension."""
    return (
        "INSTALL oracle_scanner FROM community; LOAD oracle_scanner; "
        f"CREATE SECRET ora (TYPE oracle, HOST '{host}', PORT {port}, SERVICE_NAME 'FREEPDB1', USER 'koality', "
        "PASSWORD 'koality'); ATTACH 'ora' AS src (TYPE oracle_scanner)"
    )


@pytest.fixture(scope="session")
def oracle_service(oracle_address: tuple[str, int]) -> Service:
    """Oracle, attached through the community oracle_scanner extension."""
    return Service(_oracle_scanner_setup(*oracle_address))


@pytest.fixture(scope="session")
def oracle_oci_service(oracle_address: tuple[str, int]) -> Service:
    """Oracle, attached through the community oracle extension, which needs Oracle Instant Client."""
    if not os.environ.get("OCI_LIB_DIR"):
        pytest.skip("Set OCI_LIB_DIR to the directory of Oracle Instant Client to test the oracle extension.")
    host, port = oracle_address
    return Service(
        "INSTALL oracle FROM community; LOAD oracle; "
        f"CREATE SECRET ora (TYPE oracle, HOST '{host}', PORT {port}, SERVICE 'FREEPDB1', USER 'koality', "
        "PASSWORD 'koality'); ATTACH '' AS src (TYPE oracle, SECRET ora)",
    )


@pytest.fixture(scope="session")
def s3_service(services_enabled: None) -> Iterator[S3]:  # noqa: ARG001
    """Start a moto S3 server, for files and for the Iceberg warehouse."""
    from testcontainers.core.container import DockerContainer  # noqa: PLC0415
    from testcontainers.core.network import Network  # noqa: PLC0415
    from testcontainers.core.wait_strategies import HttpWaitStrategy  # noqa: PLC0415

    with Network() as network:
        container = (
            DockerContainer(MOTO_IMAGE)
            .with_exposed_ports(5000)
            .with_network(network)
            .with_network_aliases("moto")
            .waiting_for(HttpWaitStrategy(5000, "/moto-api/"))
        )
        with container:
            endpoint = f"{container.get_container_host_ip()}:{container.get_exposed_port(5000)}"
            secret_sql = (
                f"INSTALL httpfs; LOAD httpfs; CREATE SECRET (TYPE s3, KEY_ID '{S3_KEY}', SECRET '{S3_KEY}', "
                f"REGION 'us-east-1', ENDPOINT '{endpoint}', URL_STYLE 'path', USE_SSL false); "
            )
            for bucket in ("files", "warehouse"):
                # moto accepts unsigned requests
                bucket_url = f"http://{endpoint}/{bucket}"
                with urllib.request.urlopen(urllib.request.Request(bucket_url, method="PUT"), timeout=30):
                    pass
            yield S3(endpoint, network, secret_sql)


def _files_service(store: FileStore, file_format: str, *, structs: bool, local: Path | None = None) -> Service:
    """Copy the fixture tables to `store` as `file_format` files, and return views over them.

    A store with `upload` gets the files written to the directory `local` first.
    """
    conn = _fixture_tables(structs=structs)
    conn.execute(store.secret_sql)
    views = []
    for (table,) in conn.execute("SHOW TABLES").fetchall():
        name = f"{table}.{file_format}"
        if store.upload is None:
            conn.execute(f"COPY \"{table}\" TO '{store.url}/{name}' (FORMAT {file_format})")
        else:
            assert local is not None
            conn.execute(f"COPY \"{table}\" TO '{local / name}' (FORMAT {file_format})")
            store.upload(local / name, name)
        views.append(f"CREATE VIEW \"{table}\" AS SELECT * FROM read_{file_format}('{store.url}/{name}')")  # noqa: S608
    conn.close()
    return Service(store.secret_sql + "; ".join(views))


@pytest.fixture(scope="session")
def s3_parquet_service(s3_service: S3) -> Service:
    """Put the fixture tables on S3 as Parquet files, read through views."""
    return _files_service(FileStore(s3_service.secret_sql, "s3://files"), "parquet", structs=True)


@pytest.fixture(scope="session")
def s3_csv_service(s3_service: S3) -> Service:
    """Put the fixture tables on S3 as CSV files, read through views."""
    return _files_service(FileStore(s3_service.secret_sql, "s3://files"), "csv", structs=False)


def _azurite_create_container(endpoint: str, container: str) -> None:
    """Create a blob container in Azurite, with a request signed by the account's key (Shared Key authorization).

    DuckDB's azure extension writes blobs, but creates no container.
    """
    headers = {
        "Content-Type": "application/octet-stream",
        "x-ms-date": email.utils.formatdate(usegmt=True),
        "x-ms-version": "2021-08-06",
    }
    # https://learn.microsoft.com/en-us/rest/api/storageservices/authorize-with-shared-key: the verb, 11 standard
    # headers (empty but Content-Type), the x-ms- headers, the resource (Azurite's has the account twice) and query
    signed = "\n".join(
        [
            "PUT",
            *[""] * 4,
            headers["Content-Type"],
            *[""] * 6,
            *(f"{name}:{value}" for name, value in sorted(headers.items()) if name.startswith("x-ms-")),
            f"/{AZURITE_ACCOUNT}/{AZURITE_ACCOUNT}/{container}\nrestype:container",
        ],
    )
    signature = base64.b64encode(
        hmac.new(base64.b64decode(AZURITE_KEY), signed.encode(), hashlib.sha256).digest(),
    ).decode()
    request = urllib.request.Request(  # noqa: S310
        f"{endpoint}/{container}?restype=container",
        data=b"",
        method="PUT",
        headers={**headers, "Authorization": f"SharedKey {AZURITE_ACCOUNT}:{signature}"},
    )
    with urllib.request.urlopen(request, timeout=30):  # noqa: S310
        pass


@pytest.fixture(scope="session")
def azure_service(services_enabled: None) -> Iterator[FileStore]:  # noqa: ARG001
    """Start Azurite (Azure Blob Storage's emulator) with a container `files`, reached through DuckDB's azure extension.

    https://github.com/ottogroup/koality/issues/573
    """
    from testcontainers.core.container import DockerContainer  # noqa: PLC0415
    from testcontainers.core.wait_strategies import LogMessageWaitStrategy  # noqa: PLC0415

    container = (
        DockerContainer(AZURITE_IMAGE)
        .with_command("azurite-blob --blobHost 0.0.0.0 --skipApiVersionCheck --loose")
        .with_exposed_ports(10000)
        .waiting_for(LogMessageWaitStrategy("Azurite Blob service successfully listens on"))
    )
    with container:
        endpoint = f"http://{container.get_container_host_ip()}:{container.get_exposed_port(10000)}/{AZURITE_ACCOUNT}"
        _azurite_create_container(endpoint, "files")
        connection_string = (
            f"DefaultEndpointsProtocol=http;AccountName={AZURITE_ACCOUNT};AccountKey={AZURITE_KEY};"
            f"BlobEndpoint={endpoint};"
        )
        secret_sql = f"INSTALL azure; LOAD azure; CREATE SECRET (TYPE azure, CONNECTION_STRING '{connection_string}'); "
        yield FileStore(secret_sql, "az://files")


@pytest.fixture(scope="session")
def azure_parquet_service(azure_service: FileStore) -> Service:
    """Put the fixture tables on Azure Blob Storage as Parquet files, read through views."""
    return _files_service(azure_service, "parquet", structs=True)


@pytest.fixture(scope="session")
def gcs_service(services_enabled: None) -> Iterator[FileStore]:  # noqa: ARG001
    """Start fake-gcs-server with a bucket `files`, reached through httpfs and a secret of type gcs.

    The emulator serves the XML API's reads that httpfs sends (HEAD, ranged GET, listing), but not its uploads, so
    files are uploaded through the emulator's JSON API (https://github.com/ottogroup/koality/issues/573). It serves
    the XML API only to requests for its public host, Google's `storage.googleapis.com`, so DuckDB reaches it as its
    HTTP proxy, over HTTP.
    """
    from testcontainers.core.container import DockerContainer  # noqa: PLC0415
    from testcontainers.core.wait_strategies import HttpWaitStrategy  # noqa: PLC0415

    container = (
        DockerContainer(FAKE_GCS_IMAGE)
        .with_command("-scheme http -port 4443")
        .with_exposed_ports(4443)
        .waiting_for(HttpWaitStrategy(4443, "/storage/v1/b"))
    )
    with container:
        endpoint = f"{container.get_container_host_ip()}:{container.get_exposed_port(4443)}"
        request = urllib.request.Request(
            f"http://{endpoint}/storage/v1/b",
            data=json.dumps({"name": "files"}).encode(),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(request, timeout=30):  # noqa: S310
            pass

        def upload(path: Path, name: str) -> None:
            request = urllib.request.Request(
                f"http://{endpoint}/upload/storage/v1/b/files/o?uploadType=media&name="
                + urllib.parse.quote(name, safe=""),
                data=path.read_bytes(),
                headers={"Content-Type": "application/octet-stream"},
                method="POST",
            )
            with urllib.request.urlopen(request, timeout=30):  # noqa: S310
                pass

        # The emulator accepts any HMAC key
        secret_sql = (
            f"INSTALL httpfs; LOAD httpfs; SET http_proxy = '{endpoint}'; "
            "CREATE SECRET (TYPE gcs, KEY_ID 'koality', SECRET 'koality', USE_SSL false); "
        )
        yield FileStore(secret_sql, "gs://files", upload)


@pytest.fixture(scope="session")
def gcs_parquet_service(gcs_service: FileStore, tmp_path_factory: pytest.TempPathFactory) -> Service:
    """Put the fixture tables on Google Cloud Storage as Parquet files, read through views."""
    return _files_service(gcs_service, "parquet", structs=True, local=tmp_path_factory.mktemp("gcs"))


@pytest.fixture(scope="session")
def iceberg_service(s3_service: S3) -> Iterator[Service]:
    """Start an Iceberg REST catalog with its warehouse on S3, attached through DuckDB's iceberg extension."""
    from testcontainers.core.container import DockerContainer  # noqa: PLC0415
    from testcontainers.core.wait_strategies import HttpWaitStrategy  # noqa: PLC0415

    container = (
        DockerContainer(ICEBERG_REST_IMAGE)
        .with_envs(
            AWS_ACCESS_KEY_ID=S3_KEY,
            AWS_SECRET_ACCESS_KEY=S3_KEY,
            AWS_REGION="us-east-1",
            CATALOG_WAREHOUSE="s3://warehouse/",
            CATALOG_IO__IMPL="org.apache.iceberg.aws.s3.S3FileIO",
            CATALOG_S3_ENDPOINT="http://moto:5000",
            CATALOG_S3_PATH__STYLE__ACCESS="true",
        )
        .with_exposed_ports(8181)
        .with_network(s3_service.network)
        .waiting_for(HttpWaitStrategy(8181, "/v1/config"))
    )
    with container:
        endpoint = f"http://{container.get_container_host_ip()}:{container.get_exposed_port(8181)}"
        setup = (
            f"{s3_service.secret_sql}INSTALL iceberg; LOAD iceberg; "
            f"ATTACH 'warehouse' AS src (TYPE iceberg, ENDPOINT '{endpoint}', AUTHORIZATION_TYPE 'none')"
        )
        conn = _connect(setup)
        # The REST fixture's table metadata has no metadata log, which DuckDB otherwise needs to insert
        conn.execute("SET iceberg_use_metadata_log = false")
        # An Iceberg catalog has no default namespace, so the tables are named `contract.<table>`
        conn.execute("CREATE SCHEMA src.contract")
        _execute_each(conn, _fixture_sql("src.contract.", structs=True))
        conn.close()
        yield Service(setup)


def _bigquery_type(type_: DuckDBPyType) -> str:
    if type_.id == "struct":
        return "STRUCT<" + ", ".join(f"{name} {_bigquery_type(child)}" for name, child in type_.children) + ">"
    return {
        "date": "DATE",
        "varchar": "STRING",
        "double": "FLOAT64",
        "boolean": "BOOL",
        "timestamp": "DATETIME",
        "timestamp with time zone": "TIMESTAMP",
    }[type_.id]


def _bigquery_value(value: object, type_: DuckDBPyType) -> str:
    if value is None:
        return f"CAST(NULL AS {_bigquery_type(type_)})"
    if type_.id == "struct":
        assert isinstance(value, dict)
        fields = ", ".join(f"{_bigquery_value(value[name], child)} AS {name}" for name, child in type_.children)
        return f"STRUCT({fields})"
    return f"CAST({bigquery_literal(value)} AS {_bigquery_type(type_)})"


@pytest.fixture(scope="session")
def bigquery_service(services_enabled: None) -> Iterator[Service]:  # noqa: ARG001
    """Start the BigQuery emulator with the fixture tables in dataset `contract`, attached as `bq`.

    The extension's catalog can't be used: the emulator doesn't resolve the project-qualified
    `INFORMATION_SCHEMA.COLUMNS` it looks columns up in, and without that the catalog reads and writes through the
    Storage APIs over gRPC with TLS, which the emulator doesn't serve. So the tables are created with BigQuery SQL
    through `bigquery_execute`; koality's BigQuery backend only runs SQL in BigQuery anyway.
    """
    from testcontainers.core.container import DockerContainer  # noqa: PLC0415
    from testcontainers.core.wait_strategies import LogMessageWaitStrategy  # noqa: PLC0415

    container = (
        DockerContainer(BIGQUERY_EMULATOR_IMAGE)
        .with_command("--project=koality --dataset=contract")
        .with_exposed_ports(9050)
        .waiting_for(LogMessageWaitStrategy("REST server listening"))
    )
    with container:
        endpoint = f"http://{container.get_container_host_ip()}:{container.get_exposed_port(9050)}"
        setup = (
            "INSTALL bigquery FROM community; LOAD bigquery; "
            # The emulator accepts any token
            "CREATE SECRET (TYPE bigquery, SCOPE 'bq://koality', ACCESS_TOKEN 'emulator'); "
            f"ATTACH 'project=koality api_endpoint={endpoint}' AS bq (TYPE bigquery)"
        )
        conn = _fixture_tables(structs=True)
        conn.execute(setup)
        for (table,) in conn.execute("SHOW TABLES").fetchall():
            relation = conn.table(f'"{table}"')
            columns = list(zip(relation.columns, relation.types, strict=True))
            statements = [
                f"CREATE TABLE contract.{table} ("
                + ", ".join(f"`{name}` {_bigquery_type(type_)}" for name, type_ in columns)
                + ")",
            ]
            if rows := relation.fetchall():
                values = ", ".join(
                    "("
                    + ", ".join(_bigquery_value(value, type_) for value, (_, type_) in zip(row, columns, strict=True))
                    + ")"
                    for row in rows
                )
                columns_list = ", ".join(f"`{name}`" for name in relation.columns)
                statements.append(f"INSERT INTO contract.{table} ({columns_list}) VALUES {values}")  # noqa: S608
            for statement in statements:
                conn.execute("CALL bigquery_execute('bq', ?)", [statement])
        conn.close()
        yield Service(setup, EmulatorBigQueryBackend)


def _unity_catalog_create(endpoint: str, securable: str, body: dict) -> None:
    """Create a catalog or schema through Unity Catalog's REST API (DuckDB's extension creates neither)."""
    request = urllib.request.Request(  # noqa: S310
        f"{endpoint}/api/2.1/unity-catalog/{securable}",
        data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=30):  # noqa: S310
            pass
    except urllib.error.HTTPError as e:
        msg = f"Unity Catalog refused to create {body['name']}: {e.read().decode()}"
        raise RuntimeError(msg) from e


@pytest.fixture(scope="session")
def unity_catalog_service(
    services_enabled: None,  # noqa: ARG001
    tmp_path_factory: pytest.TempPathFactory,
) -> Iterator[Service]:
    """Start Unity Catalog OSS with the fixture tables in schema `contract`, attached through `unity_catalog`.

    The catalog's managed storage is a local directory: DuckDB writes and reads the tables' Delta files itself, and
    the server only keeps their metadata and commits, so it needn't reach the directory
    (https://github.com/ottogroup/koality/issues/449).
    """
    from testcontainers.core.container import DockerContainer  # noqa: PLC0415
    from testcontainers.core.wait_strategies import HttpWaitStrategy  # noqa: PLC0415

    container = (
        DockerContainer(UNITY_CATALOG_IMAGE)
        .with_exposed_ports(8080)
        .waiting_for(HttpWaitStrategy(8080, "/api/2.1/unity-catalog/catalogs"))
    )
    with container:
        endpoint = f"http://{container.get_container_host_ip()}:{container.get_exposed_port(8080)}"
        storage = tmp_path_factory.mktemp("unity_catalog")
        _unity_catalog_create(endpoint, "catalogs", {"name": "koality", "storage_root": storage.as_uri()})
        # `dqm` for the results, apart from the fixture tables
        for schema in ("contract", "dqm"):
            _unity_catalog_create(endpoint, "schemas", {"name": schema, "catalog_name": "koality"})
        setup = (
            "INSTALL unity_catalog; INSTALL delta; LOAD unity_catalog; LOAD delta; "
            # The OSS server, without authorization, ignores the token
            f"CREATE SECRET (TYPE unity_catalog, TOKEN 'oss', ENDPOINT '{endpoint}', AWS_REGION 'us-east-1'); "
            # Unity Catalog OSS reports no default schema
            "ATTACH 'koality' AS src (TYPE unity_catalog, DEFAULT_SCHEMA 'contract')"
        )
        conn = _connect(setup)
        _execute_each(conn, _fixture_sql("src.contract.", structs=True))
        conn.close()
        yield Service(setup)


@dataclass(frozen=True)
class Case:
    """One check config and the result it must give on every backend."""

    id: str
    check: dict
    value: float
    result: str = "SUCCESS"
    needs_structs: bool = False


CASES = [
    # The latest day up to the date filter's (2024-01-10) is that day: 24 hours to its end
    Case(
        "freshness",
        {
            "check_type": "FreshnessCheck",
            "unit": "hours",
            "table": "ShopOrders",
            "check_column": "d",
            "upper_threshold": 24,
        },
        24,
    ),
    # shop is VARCHAR (STRING in BigQuery), not BOOLEAN, and there is no column nope; the names ignore case
    Case(
        "schema",
        {
            "check_type": "SchemaCheck",
            "table": "ShopOrders",
            "expected": {"SHOP": "BOOLEAN", "nope": "VARCHAR"},
            "upper_threshold": 2,
        },
        2,
    ),
    # shop's type, and the columns not expected: d, amount, skuCode and status
    # (https://github.com/ottogroup/koality/issues/540)
    Case(
        "schema_extra_columns",
        {
            "check_type": "SchemaCheck",
            "table": "ShopOrders",
            "expected": {"SHOP": "BOOLEAN"},
            "allow_extra_columns": False,
            "upper_threshold": 5,
        },
        5,
    ),
    # shop's type, and the forbidden skuCode and status (the patterns ignore case)
    Case(
        "schema_forbidden",
        {
            "check_type": "SchemaCheck",
            "table": "ShopOrders",
            "expected": {"SHOP": "BOOLEAN"},
            "forbidden": ["SKU*", "stat?s", "nope"],
            "upper_threshold": 3,
        },
        3,
    ),
    # O'Brien's two rows on 2024-01-10, one with an amount of 30; all columns fetched
    Case(
        "custom_sql",
        {
            "check_type": "CustomSqlCheck",
            "table": "ShopOrders",
            "name": "rows_plus_amount",
            "sql": "SELECT COUNT(*) + SUM(amount) FROM {table} {where}",
            "filters": {"shop": {"column": "shop", "value": "O'Brien"}},
            "upper_threshold": 32,
        },
        32,
    ),
    # The day's 4 rows: O'Brien's with a NULL amount has a NULL condition, which isn't met; B's is met by its status
    Case(
        "condition",
        {
            "check_type": "ConditionCheck",
            "table": "ShopOrders",
            "name": "small_or_cancelled",
            "condition": "{column:amount} < 35 OR status = 'cancelled'",
            "columns": ["amount", "status"],
            "lower_threshold": 0.75,
        },
        0.75,
    ),
    # The day's amounts, 80 (O'Brien's NULL left out), against those of shops A and B, 50: (50 - 80) / 80
    Case(
        "reconciliation",
        {
            "check_type": "ReconciliationCheck",
            "left_table": "ShopOrders",
            "right_table": "ShopOrders",
            "name": "amount_difference",
            "aggregate": "SUM({column:amount})",
            "filters_right": {"shop": {"column": "shop", "value": ["A", "B"], "operator": "IN"}},
            "lower_threshold": -0.5,
            "upper_threshold": 0,
        },
        -0.375,
    ),
    # The day's shops A and B against the day before's: A's amount and status are equal, B's differ; O'Brien's two
    # rows have no key in the day before (https://github.com/ottogroup/koality/issues/454)
    Case(
        "row_diff",
        {
            "check_type": "RowDiffCheck",
            "left_table": "ShopOrders",
            "right_table": "ShopOrders",
            "join_columns": ["shop"],
            "compare_columns": ["amount", "status"],
            "filters_right": {"d": {"value": "2024-01-09"}},
            "upper_threshold": 0.5,
        },
        0.5,
    ),
    # The same, O'Brien missing in the day before counting too: B and O'Brien of A, B and O'Brien
    Case(
        "row_diff_count_missing",
        {
            "check_type": "RowDiffCheck",
            "left_table": "ShopOrders",
            "right_table": "ShopOrders",
            "join_columns": ["shop"],
            "compare_columns": ["amount", "status"],
            "count_missing": True,
            "filters_right": {"d": {"value": "2024-01-09"}},
            "upper_threshold": 0.7,
        },
        2 / 3,
    ),
    # Text read as a number (https://github.com/ottogroup/koality/issues/455): of the day's '10.5', 'n/a' (NULL), NULL
    # and '25', only 10.5 is from 0 to 20
    Case(
        "range_ratio_cast",
        {
            "check_type": "RangeRatioCheck",
            "table": "raw_orders",
            "check_column": "amount",
            "cast": "DECIMAL(18, 2)",
            "min_value": 0,
            "max_value": 20,
            "lower_threshold": 0.25,
        },
        0.25,
    ),
    # Its `{column:amount}` cast: only '25' is above 20
    Case(
        "condition_cast",
        {
            "check_type": "ConditionCheck",
            "table": "raw_orders",
            "name": "large_amount_share",
            "condition": "{column:amount} > 20",
            "cast": {"amount": "DOUBLE"},
            "upper_threshold": 0.25,
        },
        0.25,
    ),
    # Text read as a timestamp at the source (BigQuery's SAFE_CAST): the latest up to the day is 08:00, 16 hours before
    # its end; 'yesterday' isn't one, and the 11th's is after the day
    Case(
        "freshness_cast",
        {
            "check_type": "FreshnessCheck",
            "unit": "hours",
            "table": "raw_orders",
            "check_column": "ordered_at",
            "cast": "TIMESTAMP",
            "upper_threshold": 24,
        },
        16,
    ),
    # The checked day's shops A, O'Brien (twice) and B against A and B on each of the 3 days before
    Case(
        "drift_psi",
        {
            "check_type": "DriftCheck",
            "upper_threshold": 5,
            "table": "ShopOrders",
            "check_column": "shop",
            "reference_days": 3,
            "method": "psi",
        },
        2 * (0.25 - 0.5) * math.log(0.25 / 0.5) + (0.5 - 0.0001) * math.log(0.5 / 0.0001),
    ),
    # Amounts 10, 30 and 40 (and a NULL) against 10 and 20: up to 20, 1/3 against all
    Case(
        "drift_ks",
        {
            "check_type": "DriftCheck",
            "upper_threshold": 0.7,
            "table": "ShopOrders",
            "check_column": "amount",
            "reference_days": 3,
            "method": "ks",
        },
        2 / 3,
    ),
    # Binned (https://github.com/ottogroup/koality/issues/278): the reference days' median 15 splits 10 | 20 into
    # halves, the checked day's 10 | 30, 40 into 1/3 and 2/3, so (1/3 - 1/2) * LN(2/3) + (2/3 - 1/2) * LN(4/3)
    Case(
        "drift_psi_bins",
        {
            "check_type": "DriftCheck",
            "table": "ShopOrders",
            "check_column": "amount",
            "reference_days": 3,
            "method": "psi",
            "bins": 2,
            "upper_threshold": 0.25,
        },
        math.log(2) / 6,
    ),
    Case("count", {"check_type": "CountCheck", "table": "ShopOrders", "check_column": "*", "lower_threshold": 1}, 4),
    # A boolean filter value is written TRUE, which every source (BigQuery too) compares with a boolean column
    Case(
        "count_boolean_filter",
        {
            "check_type": "CountCheck",
            "lower_threshold": 1,
            "table": "flags",
            "check_column": "*",
            "filters": {"active": {"column": "active", "value": True}},
        },
        2,
    ),
    Case(
        "count_distinct",
        {
            "check_type": "CountCheck",
            "table": "ShopOrders",
            "check_column": "shop",
            "distinct": True,
            "upper_threshold": 2,
        },
        3,
        "FAIL",
    ),
    Case(
        "count_quoted_identifier",
        {
            "check_type": "CountCheck",
            "lower_threshold": 1,
            "table": "ShopOrders",
            "check_column": "*",
            "filters": {"shop": {"column": "shop", "value": "O'Brien", "type": "identifier"}},
        },
        2,
    ),
    Case(
        "count_quoted_in_filter",
        {
            "check_type": "CountCheck",
            "lower_threshold": 1,
            "table": "ShopOrders",
            "check_column": "*",
            "filters": {"shop": {"column": "shop", "value": ["O'Brien", "B"], "operator": "IN"}},
        },
        3,
    ),
    Case(
        "null_ratio",
        {"check_type": "NullRatioCheck", "table": "ShopOrders", "check_column": "amount", "upper_threshold": 0.1},
        0.25,
        "FAIL",
    ),
    # The 3 days' 8 rows, of which the day's O'Brien is NULL (https://github.com/ottogroup/koality/issues/479)
    Case(
        "null_ratio_window",
        {
            "check_type": "NullRatioCheck",
            "table": "ShopOrders",
            "check_column": "amount",
            "window_days": 3,
            "upper_threshold": 0.1,
        },
        0.125,
        "FAIL",
    ),
    Case(
        "regex_match_mixed_case_column",
        {
            "check_type": "RegexMatchCheck",
            "table": "ShopOrders",
            "check_column": "skuCode",
            "regex_to_match": "^[A-Z]-[0-9]$",
            "lower_threshold": 0.5,
        },
        0.75,
    ),
    # Three of the four ordered_at on 2024-01-10 are timestamps, not 'yesterday'
    # (https://github.com/ottogroup/koality/issues/542)
    Case(
        "regex_format",
        {
            "check_type": "RegexMatchCheck",
            "table": "raw_orders",
            "check_column": "ordered_at",
            "format": "iso_timestamp",
            "lower_threshold": 0.5,
        },
        0.75,
    ),
    Case(
        "values_in_set",
        {
            "check_type": "ValueSetCheck",
            "direction": "values_in_set",
            "lower_threshold": 0.5,
            "table": "ShopOrders",
            "check_column": "status",
            "value_set": ["ok"],
        },
        0.5,
    ),
    Case(
        "rolling_values_in_set",
        {
            "check_type": "RollingValuesInSetCheck",
            "lower_threshold": 0.9,
            "table": "ShopOrders",
            "check_column": "status",
            "value_set": ["ok"],
        },
        20 / 22,
    ),
    # A and O'Brien of the set occur on the day, Z doesn't (https://github.com/ottogroup/koality/issues/452)
    Case(
        "value_set_expected",
        {
            "check_type": "ValueSetCheck",
            "lower_threshold": 0.5,
            "table": "ShopOrders",
            "check_column": "shop",
            "value_set": ["A", "O'Brien", "Z"],
            "direction": "set_in_values",
        },
        2 / 3,
    ),
    # The 3 days before have A-1 and B-1; the day has A-1 (twice), X 1 and O-2, not B-1
    Case(
        "value_set_reference",
        {
            "check_type": "ValueSetCheck",
            "lower_threshold": 0.5,
            "table": "ShopOrders",
            "check_column": "skuCode",
            "reference_days": 3,
            "direction": "set_in_values",
        },
        0.5,
    ),
    # A set with numbers: 10 and 40 of the day's amounts, not 50; at a source whose SQL is DuckDB's computed there
    # too (https://github.com/ottogroup/koality/issues/585)
    Case(
        "value_set_numbers",
        {
            "check_type": "ValueSetCheck",
            "lower_threshold": 0.5,
            "table": "ShopOrders",
            "check_column": "amount",
            "value_set": [10, 40, 50],
            "direction": "set_in_values",
        },
        2 / 3,
    ),
    # 10 and 40 of the day's amounts 10, NULL, 30 and 40 are in the set
    Case(
        "value_set_numbers_in_set",
        {
            "check_type": "ValueSetCheck",
            "lower_threshold": 0.5,
            "table": "ShopOrders",
            "check_column": "amount",
            "value_set": [10, 40],
            "direction": "values_in_set",
        },
        0.5,
    ),
    # A set with text and a number, compared as text with the text column: A occurs, 5 doesn't
    Case(
        "value_set_numbers_on_text",
        {
            "check_type": "ValueSetCheck",
            "lower_threshold": 0.5,
            "table": "ShopOrders",
            "check_column": "shop",
            "value_set": ["A", 5],
            "direction": "set_in_values",
        },
        0.5,
    ),
    # Of the day's A-1 (twice), X 1 and O-2, A-1 occurred in the 3 days before
    Case(
        "value_set_known",
        {
            "check_type": "ValueSetCheck",
            "lower_threshold": 0.5,
            "table": "ShopOrders",
            "check_column": "skuCode",
            "reference_days": 3,
            "direction": "values_in_set",
        },
        0.5,
    ),
    # The day's shops A, O'Brien (twice) and B (https://github.com/ottogroup/koality/issues/457)
    Case(
        "distinct_ratio",
        {"check_type": "DistinctRatioCheck", "lower_threshold": 0.5, "table": "ShopOrders", "check_column": "shop"},
        0.75,
    ),
    # The 12 days up to 2024-01-10 start on 2023-12-30: no rows on it and 2023-12-31
    # (https://github.com/ottogroup/koality/issues/453)
    Case(
        "date_gaps",
        {"check_type": "DateGapCheck", "upper_threshold": 2, "table": "ShopOrders", "window_days": 12},
        2,
    ),
    # 2 rows on 2024-01-08 and 2024-01-09, 4 on 2024-01-10
    Case(
        "date_gaps_min_rows",
        {"check_type": "DateGapCheck", "upper_threshold": 2, "table": "ShopOrders", "window_days": 3, "min_rows": 3},
        2,
    ),
    Case(
        "duplicates",
        {"check_type": "DuplicateCheck", "upper_threshold": 1, "table": "ShopOrders", "check_column": "skuCode"},
        1,
    ),
    # A-1 twice on the day
    Case(
        "duplicates_composite",
        {
            "check_type": "DuplicateCheck",
            "upper_threshold": 1,
            "table": "ShopOrders",
            "check_columns": ["d", "skuCode"],
        },
        1,
    ),
    Case(
        "sum",
        {"check_type": "SumCheck", "upper_threshold": 100, "table": "ShopOrders", "check_column": "amount"},
        80,
    ),
    Case(
        "stddev",
        {"check_type": "StddevCheck", "upper_threshold": 20, "table": "ShopOrders", "check_column": "amount"},
        statistics.stdev([10, 30, 40]),
    ),
    Case(
        "quantile",
        {
            "check_type": "QuantileCheck",
            "upper_threshold": 30,
            "table": "ShopOrders",
            "check_column": "amount",
            "quantile": 0.5,
        },
        30,
    ),
    # O'Brien
    Case(
        "string_length",
        {
            "check_type": "StringLengthCheck",
            "upper_threshold": 7,
            "table": "ShopOrders",
            "check_column": "shop",
            "aggregate": "max",
        },
        7,
    ),
    # 10 and 30 of 10, NULL, 30 and 40
    Case(
        "range_ratio",
        {
            "check_type": "RangeRatioCheck",
            "lower_threshold": 0.5,
            "table": "ShopOrders",
            "check_column": "amount",
            "min_value": 0,
            "max_value": 30,
        },
        0.5,
    ),
    Case(
        "average",
        {"check_type": "AverageCheck", "upper_threshold": 30, "table": "ShopOrders", "check_column": "amount"},
        80 / 3,
    ),
    Case("max", {"check_type": "MaxCheck", "upper_threshold": 40, "table": "ShopOrders", "check_column": "amount"}, 40),
    Case("min", {"check_type": "MinCheck", "lower_threshold": 10, "table": "ShopOrders", "check_column": "amount"}, 10),
    Case(
        "occurrence_max",
        {
            "check_type": "OccurrenceCheck",
            "upper_threshold": 2,
            "table": "ShopOrders",
            "check_column": "shop",
            "max_or_min": "max",
        },
        2,
    ),
    Case(
        "occurrence_min",
        {
            "check_type": "OccurrenceCheck",
            "lower_threshold": 1,
            "table": "ShopOrders",
            "check_column": "shop",
            "max_or_min": "min",
        },
        1,
    ),
    Case(
        "match_rate",
        {
            "check_type": "MatchRateCheck",
            "lower_threshold": 0.75,
            "left_table": "ShopOrders",
            "right_table": "shops",
            "check_column": "shop",
            "join_columns": ["shop"],
            "filters_left": DATE_FILTER,
        },
        0.75,
    ),
    Case(
        "rel_count_change",
        {
            "check_type": "RelCountChangeCheck",
            "upper_threshold": 1,
            "table": "ShopOrders",
            "check_column": "shop",
            "rolling_days": 7,
        },
        0.5,
    ),
    # 4 rows on the day, 2 on each of the 7 days before
    Case(
        "rel_count_change_rows",
        {
            "check_type": "RelCountChangeCheck",
            "upper_threshold": 2,
            "table": "ShopOrders",
            "check_column": "*",
            "rolling_days": 7,
        },
        1.0,
    ),
    # The day's amounts, 80 (a NULL left out), against 30 on each of the 7 days before: (80 - 30) / 30
    Case(
        "rel_change",
        {
            "check_type": "RelChangeCheck",
            "upper_threshold": 2,
            "table": "ShopOrders",
            "check_column": "amount",
            "rolling_days": 7,
            "aggregate": "sum",
        },
        (80 - 30) / 30,
    ),
    # 150 against 2024-01-03's 98 only, the one day 7 days apart (the same weekday) in the 9 before
    Case(
        "rel_change_same_weekday",
        {
            "check_type": "RelChangeCheck",
            "upper_threshold": 0.5,
            "table": "daily_metrics",
            "check_column": "revenue",
            "rolling_days": 9,
            "period": 7,
            "aggregate": "max",
        },
        (150 - 98) / 98,
        "FAIL",
    ),
    # Lags of 30, 60 (to a time an hour ahead of UTC) and 120 minutes (into the next day); a NULL left out
    Case(
        "lag",
        {
            "check_type": "LagCheck",
            "upper_threshold": 90,
            "table": "loads",
            "start_column": "event_time",
            "end_column": "loaded_at",
            "quantile": 0.5,
            "unit": "minutes",
        },
        60,
    ),
    # A date filter on a TIMESTAMP, a range of it (https://github.com/ottogroup/koality/issues/937): the day's 4 rows,
    # the 1 before it, and the null ratio of loaded_at in the 5 rows of a window of 2 days
    Case(
        "count_timestamp_day",
        {
            "check_type": "CountCheck",
            "check_column": "*",
            "table": "loads",
            "filters": {"d": {"column": "event_time", "value": DATE, "type": "date"}},
            "lower_threshold": 4,
            "upper_threshold": 4,
        },
        4,
    ),
    Case(
        "count_before_timestamp_day",
        {
            "check_type": "CountCheck",
            "check_column": "*",
            "table": "loads",
            "filters": {"d": {"column": "event_time", "value": DATE, "operator": "<", "type": "date"}},
            "lower_threshold": 1,
            "upper_threshold": 1,
        },
        1,
    ),
    Case(
        "null_ratio_timestamp_window",
        {
            "check_type": "NullRatioCheck",
            "check_column": "loaded_at",
            "table": "loads",
            "window_days": 2,
            "filters": {"d": {"column": "event_time", "value": DATE, "type": "date"}},
            "upper_threshold": 0.5,
        },
        0.2,
    ),
    Case(
        "iqr_outlier",
        {
            "check_type": "IqrOutlierCheck",
            "table": "daily_metrics",
            "check_column": "revenue",
            "interval_days": 9,
            "how": "both",
            "iqr_factor": 1.5,
            "min_history": 1,
        },
        150,
        "FAIL",
    ),
    # The table's name quoted, as `` `keywords` `` after the backend's prefix: on BigQuery, the reference was
    # `` `contract.`keywords`` `` (https://github.com/ottogroup/koality/issues/319)
    Case(
        "null_ratio_quoted_table",
        {
            "check_type": "NullRatioCheck",
            "upper_threshold": 1,
            "table": "`keywords`",
            "check_column": "group",
            "filters": {
                "d": {"column": "select", "value": DATE, "type": "date"},
                "shop": {"column": "order", "value": "A", "type": "identifier"},
            },
        },
        0.5,
    ),
    # Columns named like keywords of DuckDB and BigQuery: the date, the identifier and the checked column
    # (https://github.com/ottogroup/koality/issues/207, https://github.com/ottogroup/koality/issues/305)
    Case(
        "null_ratio_keyword_columns",
        {
            "check_type": "NullRatioCheck",
            "upper_threshold": 1,
            "table": "keywords",
            "check_column": "group",
            "filters": {
                "d": {"column": "select", "value": DATE, "type": "date"},
                "shop": {"column": "order", "value": "A", "type": "identifier"},
            },
        },
        0.5,
    ),
    # The same, quoted as in DuckDB: BigQuery read `"group"` as a string (https://github.com/ottogroup/koality/issues/313)
    Case(
        "null_ratio_double_quoted_columns",
        {
            "check_type": "NullRatioCheck",
            "upper_threshold": 1,
            "table": "keywords",
            "check_column": '"group"',
            "filters": {
                "d": {"column": '"select"', "value": DATE, "type": "date"},
                "shop": {"column": '"order"', "value": "A", "type": "identifier"},
            },
        },
        0.5,
    ),
    Case(
        "null_ratio_struct_field",
        {"check_type": "NullRatioCheck", "upper_threshold": 0.5, "table": "events", "check_column": "info.shop"},
        0.5,
        needs_structs=True,
    ),
    Case(
        "null_ratio_double_quoted_struct_field",
        {"check_type": "NullRatioCheck", "upper_threshold": 0.5, "table": "events", "check_column": 'info."shop"'},
        0.5,
        needs_structs=True,
    ),
]


def _config(backend: Backend, database_setup: str, check: dict, **defaults: object) -> Config:
    # MatchRateCheck filters its left table only; its right table is a dimension table without a date
    if check["check_type"] != "MatchRateCheck":
        check = {**check, "filters": {**DATE_FILTER, **check.get("filters", {})}}
    tables = {key: backend.table_prefix + check[key] for key in ("table", "left_table", "right_table") if key in check}
    check = {**check, **tables}
    return Config.model_validate(
        {
            "name": "contract",
            "database_setup": database_setup,
            "database_accessor": backend.accessor,
            "defaults": defaults,
            "check_bundles": [{"name": "bundle", "checks": [check]}],
        },
    )


@functools.cache
def _extension_unavailable(name: str) -> str | None:
    """Return why DuckDB cannot load the extension `name` (e.g. offline without it installed), or None."""
    conn = duckdb.connect()
    try:
        conn.execute(f"INSTALL {name}; LOAD {name}")
    except duckdb.Error as e:
        return str(e)
    finally:
        conn.close()
    return None


@pytest.fixture(
    params=[
        *BACKENDS,
        *(pytest.param(backend, marks=pytest.mark.services, id=backend.name) for backend in SERVICE_BACKENDS),
    ],
    ids=lambda backend: backend.name,
)
def backend(request: pytest.FixtureRequest) -> Backend:
    """Each backend, skipped if DuckDB cannot load its extension (a service is skipped by `services_enabled`)."""
    backend: Backend = request.param
    if backend.name in ("sqlite", "ducklake", "delta") and (reason := _extension_unavailable(backend.name)):
        pytest.skip(f"DuckDB's {backend.name} extension is not available: {reason}")
    return backend


@pytest.fixture
def database_setup(backend: Backend, tmp_path: Path, request: pytest.FixtureRequest) -> str:
    """Return the database_setup that reaches the backend's fixture data, creating the data if needed."""
    if backend.service is None:
        assert backend.database_setup is not None
        return backend.database_setup(tmp_path)
    service: Service = request.getfixturevalue(backend.service)
    if service.backend is not None:
        request.getfixturevalue("registry")
        register_backend(service.backend)
    return service.database_setup


@pytest.fixture
def make_executor() -> Iterator[Callable[[Config], CheckExecutor]]:
    """Create executors, closing their connections (and so the attached database files) after the test."""
    executors: list[CheckExecutor] = []

    def make(config: Config) -> CheckExecutor:
        executors.append(CheckExecutor(config))
        return executors[-1]

    yield make
    for executor in executors:
        executor.duckdb_client.close()


@pytest.mark.parametrize("case", CASES, ids=lambda case: case.id)
def test_check_gives_the_same_result_on_every_backend(
    backend: Backend,
    case: Case,
    database_setup: str,
    make_executor: Callable[[Config], CheckExecutor],
) -> None:
    """The check's value and result match the expectation computed by hand from the fixture data.

    And `koality validate --connect`, binding its queries, finds no problem (https://github.com/ottogroup/koality/issues/650).
    """
    if case.needs_structs and not backend.has_structs:
        pytest.skip(f"{backend.name} has no STRUCT type")
    executor = make_executor(_config(backend, database_setup, case.check))

    assert executor.find_missing_columns() == []
    results = executor.run()

    assert not executor.check_errored, executor.result_dicts
    assert len(results) == 1
    (result,) = results
    assert result["VALUE"] == pytest.approx(case.value), result
    assert result["RESULT"] == case.result, result


def test_a_fetch_in_parts_gives_each_check_its_rows(
    backend: Backend,
    database_setup: str,
    make_executor: Callable[[Config], CheckExecutor],
) -> None:
    """A rolling check reading other columns gets its days from a part of its own, the day's check the day's part.

    Its rows of the day that the other check's filter doesn't select, also the one whose status is NULL, come from its
    part (https://github.com/ottogroup/koality/issues/669).
    """
    if not backend.accessor:
        pytest.skip("Without a database_accessor, the checks read the source directly")
    checks = [
        # 'ok' rows of the day: amounts 10 and NULL
        {
            "check_type": "NullRatioCheck",
            "check_column": "amount",
            "filters": {"status": {"column": "status", "value": "ok"}},
            "upper_threshold": 1,
        },
        # 4 rows on the day against 2 on each of the 7 days before
        {
            "check_type": "RelCountChangeCheck",
            "check_column": "*",
            "rolling_days": 7,
            "lower_threshold": -1,
            "upper_threshold": 2,
        },
    ]
    table = backend.table_prefix + "ShopOrders"
    config = Config.model_validate(
        {
            "name": "contract",
            "database_setup": database_setup,
            "database_accessor": backend.accessor,
            "defaults": {"table": table, "filters": DATE_FILTER},
            "check_bundles": [{"name": "bundle", "checks": checks}],
        },
    )
    executor = make_executor(config)

    results = executor.run()

    assert not executor.check_errored, executor.result_dicts
    assert [result["VALUE"] for result in results] == pytest.approx([0.5, 1.0])
    assert len(fetch_parts(data_requirements(executor.checks)[table])) == 2


def _computed_at_the_source(case: Case) -> bool:
    """Return whether the case's check has a source aggregate (https://github.com/ottogroup/koality/issues/238)."""
    (check,) = create_checks(_config(BACKENDS[0], "", case.check))
    return check.source_aggregate(DUCKDB_DIALECT) is not None


AGGREGATE_CASES = [case for case in CASES if _computed_at_the_source(case)]


@pytest.mark.parametrize("case", AGGREGATE_CASES, ids=lambda case: case.id)
def test_check_computed_at_the_source_gives_the_same_result(
    backend: Backend,
    case: Case,
    database_setup: str,
    make_executor: Callable[[Config], CheckExecutor],
) -> None:
    """With aggregate_at_source, the value is computed in the source's SQL, and equals the one from fetched rows."""
    if case.needs_structs and not backend.has_structs:
        pytest.skip(f"{backend.name} has no STRUCT type")
    if not backend.accessor:
        pytest.skip("Without a database_accessor, the checks read the source directly")
    executor = make_executor(_config(backend, database_setup, case.check, aggregate_at_source=True))

    # Binding its source's aggregate (https://github.com/ottogroup/koality/issues/650)
    assert executor.find_missing_columns() == []
    results = executor.run()

    assert not executor.check_errored, executor.result_dicts
    (result,) = results
    assert result["VALUE"] == pytest.approx(case.value), result
    assert result["RESULT"] == case.result, result
    # Computed at the source where its dialect computes it (not e.g. a MinCheck in BigQuery, whose NaN differs:
    # https://github.com/ottogroup/koality/issues/385), not fallen back to fetching rows; the value is the source's,
    # also for a failed check, whose diagnostics come from its rows fetched afterwards
    computed = source_aggregate(executor.checks[0], executor.backend) is not None
    assert (executor.checks[0].aggregate_table is not None) == computed


INTEGER_DIVISION_CASES = [
    *(pytest.param(case, False, id=f"fetched-{case.id}") for case in CASES),
    *(pytest.param(case, True, id=f"at_source-{case.id}") for case in AGGREGATE_CASES),
]


@pytest.mark.parametrize(("case", "at_source"), INTEGER_DIVISION_CASES)
def test_integer_division_doesn_t_change_a_value(
    case: Case,
    at_source: bool,  # noqa: FBT001
    tmp_path: Path,
    make_executor: Callable[[Config], CheckExecutor],
) -> None:
    """Under `SET integer_division = true` (e.g. in database_setup), koality's SQL still divides as DOUBLEs.

    Of fetched rows and at the source, which a DuckDB file is in DuckDB's SQL
    (https://github.com/ottogroup/koality/issues/675).
    """
    backend = next(backend for backend in BACKENDS if backend.name == "duckdb_file")
    assert backend.database_setup is not None
    setup = "SET integer_division = true;\n" + backend.database_setup(tmp_path)
    executor = make_executor(_config(backend, setup, case.check, aggregate_at_source=at_source))

    (result,) = executor.run()

    assert not executor.check_errored, executor.result_dicts
    assert result["VALUE"] == pytest.approx(case.value), result
    assert result["RESULT"] == case.result, result


@pytest.mark.parametrize("at_source", [False, True], ids=["fetched", "at_source"])
def test_each_identifier_value_gives_its_result(
    backend: Backend,
    database_setup: str,
    make_executor: Callable[[Config], CheckExecutor],
    at_source: bool,  # noqa: FBT001
) -> None:
    """An identifier filter's `each` gives a result per listed value, also computed at the source (`GROUP BY`).

    A value without rows has missing data (https://github.com/ottogroup/koality/issues/538).
    """
    shop = {"shop": {"column": "shop", "value": ["A", "B", "O'Brien", "Z"], "type": "identifier", "each": True}}
    config = Config.model_validate(
        {
            "name": "contract",
            "database_setup": database_setup,
            "database_accessor": backend.accessor,
            "defaults": {
                "table": f"{backend.table_prefix}ShopOrders",
                "filters": {**DATE_FILTER, **shop},
                "aggregate_at_source": at_source,
            },
            "check_bundles": [
                {
                    "name": "bundle",
                    "checks": [
                        {"check_type": "NullRatioCheck", "check_column": "amount", "upper_threshold": 0.6},
                        {"check_type": "CountCheck", "check_column": "*", "lower_threshold": 1},
                    ],
                },
            ],
        },
    )
    executor = make_executor(config)

    results = executor.run()

    assert not executor.check_errored, executor.result_dicts
    assert [(result["IDENTIFIER"], result["METRIC_NAME"], result.get("VALUE")) for result in results] == [
        ("shop=A", "amount_null_ratio", pytest.approx(0)),
        ("shop=B", "amount_null_ratio", pytest.approx(0)),
        ("shop=O'Brien", "amount_null_ratio", pytest.approx(0.5)),
        ("shop=Z", "data_exists", None),
        ("shop=A", "row_count", 1),
        ("shop=B", "row_count", 1),
        ("shop=O'Brien", "row_count", 2),
        ("shop=Z", "data_exists", None),
    ]
    if at_source and backend.accessor and source_aggregate(executor.checks[0], executor.backend) is not None:
        # One query, a row per value; the value without rows has a row of none, staged in DuckDB
        assert [(check.aggregate_table, check.aggregate_segment) for check in executor.checks] == [
            ("koality_aggregates_0", segment) for segment in range(4)
        ] * 2


@pytest.mark.parametrize("at_source", [False, True], ids=["fetched", "at_source"])
def test_a_text_with_a_backslash_is_read_as_duckdb_reads_it(
    backend: Backend,
    database_setup: str,
    make_executor: Callable[[Config], CheckExecutor],
    at_source: bool,  # noqa: FBT001
) -> None:
    r"""`'\\'` is two backslashes in DuckDB, one in BigQuery: a check of it and a filter on it are computed as DuckDB's.

    Also with aggregate_at_source, which doesn't change a value (https://github.com/ottogroup/koality/issues/938).
    """
    column = r"LENGTH(CONCAT(shop, '\\'))"
    checks = [
        {"check_type": "AverageCheck", "check_column": column, "lower_threshold": 0},
        {
            "check_type": "CountCheck",
            "check_column": "*",
            "lower_threshold": 0,
            "filters": {"len": {"column": column, "value": 3}},
        },
    ]
    config = Config.model_validate(
        {
            "name": "contract",
            "database_setup": database_setup,
            "database_accessor": backend.accessor,
            "defaults": {
                "table": f"{backend.table_prefix}ShopOrders",
                "filters": DATE_FILTER,
                "aggregate_at_source": at_source,
            },
            "check_bundles": [{"name": "bundle", "checks": checks}],
        },
    )
    executor = make_executor(config)

    results = executor.run()

    assert not executor.check_errored, executor.result_dicts
    # A, O'Brien, O'Brien and B, each with two characters more; A and B have three
    assert [result["VALUE"] for result in results] == [pytest.approx(6), 2]


@pytest.mark.parametrize("at_source", [False, True], ids=["fetched", "at_source"])
def test_each_distinct_value_gives_its_result(
    backend: Backend,
    database_setup: str,
    make_executor: Callable[[Config], CheckExecutor],
    at_source: bool,  # noqa: FBT001
) -> None:
    """An identifier filter's `each` with `value: "*"` gives a result per value of the day, NULL as `status=NULL`.

    Computed at the source with one `GROUP BY` where the source groups the column as DuckDB does
    (https://github.com/ottogroup/koality/issues/538).
    """
    status = {"status": {"column": "status", "value": "*", "type": "identifier", "each": True}}
    config = Config.model_validate(
        {
            "name": "contract",
            "database_setup": database_setup,
            "database_accessor": backend.accessor,
            "defaults": {
                "table": f"{backend.table_prefix}ShopOrders",
                "filters": {**DATE_FILTER, **status},
                "aggregate_at_source": at_source,
            },
            "check_bundles": [
                {
                    "name": "bundle",
                    "checks": [
                        {"check_type": "NullRatioCheck", "check_column": "amount", "upper_threshold": 0.6},
                        {"check_type": "CountCheck", "check_column": "*", "lower_threshold": 1},
                    ],
                },
            ],
        },
    )
    executor = make_executor(config)

    assert executor.find_missing_columns() == []
    results = executor.run()

    assert not executor.check_errored, executor.result_dicts
    assert [(result["IDENTIFIER"], result["METRIC_NAME"], result.get("VALUE")) for result in results] == [
        ("status=cancelled", "amount_null_ratio", pytest.approx(0)),
        ("status=ok", "amount_null_ratio", pytest.approx(0.5)),
        ("status=NULL", "amount_null_ratio", pytest.approx(0)),
        ("status=cancelled", "row_count", 1),
        ("status=ok", "row_count", 2),
        ("status=NULL", "row_count", 1),
    ]
    if at_source and backend.accessor and executor.checks[0].aggregate_table is not None:
        # One query, a row per value
        assert {check.aggregate_table for check in executor.checks} == {"koality_aggregates_0"}


def test_empty_table_reports_missing_data(
    backend: Backend,
    database_setup: str,
    make_executor: Callable[[Config], CheckExecutor],
) -> None:
    """A check on a table without rows for the date gives a data_exists record (no value) and fails the run."""
    check = {"check_type": "CountCheck", "table": "empty_orders", "check_column": "*", "lower_threshold": 1}
    executor = make_executor(_config(backend, database_setup, check))

    results = executor.run()

    assert results == [
        {
            "DATE": DATE,
            "METRIC_NAME": "data_exists",
            "IDENTIFIER": "ALL",
            "TABLE": f"{backend.table_prefix}empty_orders",
        },
    ]
    assert executor.check_failed
    assert not executor.check_errored


def test_every_check_type_is_covered() -> None:
    """The suite has a case for every registered check type."""
    assert {case.check["check_type"] for case in CASES} == set(CHECK_MAP)


SNAPSHOTS = Path(__file__).parent / "snapshots" / "check_sql"


def _rendered_sql(case: Case) -> str:
    """Return the SQL the case's check runs on the staged data of an attached database (not the fetch query)."""
    # An attached DuckDB file: filters, dotted columns and quoting as for any source
    backend = next(backend for backend in BACKENDS if backend.name == "duckdb_file")
    executor = CheckExecutor(_config(backend, "ATTACH ':memory:' AS src", case.check))
    try:
        (check,) = executor._instantiate_checks()  # noqa: SLF001
    finally:
        executor.duckdb_client.close()
    # A fixed name instead of the executor's random one, so the staged table references are pinned too
    check.staging_catalog = "koality_stage"
    sections = {"query": check.query, "data exists query": check.assemble_data_exists_query()}
    # Its value computed at the source with aggregate_at_source, in DuckDB's, BigQuery's and Snowflake's SQL
    dialects = (
        ("duckdb", DUCKDB_DIALECT),
        ("bigquery", BigQueryBackend(duckdb.connect(), "bq", None)),
        ("snowflake", SnowflakeBackend(duckdb.connect(), "sf", None)),
    )
    for name, dialect in dialects:
        if (aggregate := check.source_aggregate(dialect)) is not None:
            sections[f"source aggregate ({name})"] = aggregate
    text = "".join(f"-- {name}\n{sql.strip()}\n\n" for name, sql in sections.items())
    return "\n".join(line.rstrip() for line in text.splitlines()).strip() + "\n"


@pytest.mark.parametrize("case", CASES, ids=lambda case: case.id)
def test_generated_sql_matches_snapshot(case: Case) -> None:
    """Each check's SQL is pinned, so any change to it shows up as a diff (KOALITY_UPDATE_SNAPSHOTS=1 rewrites)."""
    snapshot = SNAPSHOTS / f"{case.id}.sql"
    rendered = _rendered_sql(case)
    if os.environ.get("KOALITY_UPDATE_SNAPSHOTS") == "1":
        snapshot.parent.mkdir(parents=True, exist_ok=True)
        snapshot.write_text(rendered)
    assert snapshot.exists(), f"No snapshot {snapshot.name}; run with KOALITY_UPDATE_SNAPSHOTS=1 to create it"
    expected = snapshot.read_text()
    diff = "".join(
        difflib.unified_diff(
            expected.splitlines(keepends=True),
            rendered.splitlines(keepends=True),
            "snapshot",
            "generated",
        ),
    )
    assert rendered == expected, f"SQL of {case.id} changed (KOALITY_UPDATE_SNAPSHOTS=1 to accept):\n{diff}"


def test_every_snapshot_belongs_to_a_case() -> None:
    """A renamed or removed case leaves no stale snapshot behind."""
    snapshots, cases = {path.stem for path in SNAPSHOTS.glob("*.sql")}, {case.id for case in CASES}
    if os.environ.get("KOALITY_UPDATE_SNAPSHOTS") == "1":
        # A new case's snapshot is written by its own test, which another pytest-xdist worker may run after this one
        # (https://github.com/ottogroup/koality/issues/942)
        assert snapshots <= cases
    else:
        assert snapshots == cases


@pytest.mark.services
@pytest.mark.parametrize("result_table", ["dqm_results", "dqm.results"])
def test_results_persist_to_postgres(
    postgres_service: Service,
    result_table: str,
    make_executor: Callable[[Config], CheckExecutor],
) -> None:
    """Results are written to a Postgres table, in the default or a named schema, with Postgres types, and appended."""
    setup = postgres_service.database_setup
    conn = _connect(setup)
    try:
        if "." in result_table:
            conn.execute("CALL postgres_execute('src', 'CREATE SCHEMA IF NOT EXISTS dqm')")
        conn.execute(f"CALL postgres_execute('src', 'DROP TABLE IF EXISTS {result_table}')")
    finally:
        conn.close()
    config = Config.model_validate(
        {
            "name": "postgres-results",
            "database_setup": setup,
            "database_accessor": "src",
            "defaults": {"result_table": result_table, "filters": DATE_FILTER},
            "check_bundles": [
                {
                    "name": "bundle",
                    "checks": [
                        {"check_type": "CountCheck", "table": "ShopOrders", "check_column": "*", "lower_threshold": 1},
                    ],
                },
            ],
        },
    )

    for _ in range(2):
        executor = make_executor(config)
        executor.run()
        assert not executor.check_errored, executor.result_dicts

    schema, _, table = result_table.rpartition(".")
    conn = _connect(setup)
    try:
        rows = conn.execute(
            f'SELECT "METRIC_NAME", "VALUE", "LOWER_THRESHOLD", "UPPER_THRESHOLD", "RESULT" FROM src.{result_table}',  # noqa: S608
        ).fetchall()
        types = dict(
            conn.execute(
                "SELECT * FROM postgres_query('src', 'SELECT column_name, data_type FROM information_schema.columns "  # noqa: S608
                f"WHERE table_schema = ''{schema or 'public'}'' AND table_name = ''{table}''')",
            ).fetchall(),
        )
    finally:
        conn.close()

    # Two runs append; the upper threshold, unbounded, is stored as Postgres' Infinity
    assert rows == [("row_count", 4.0, 1.0, float("inf"), "SUCCESS")] * 2
    assert types == {
        "DATE": "date",
        "METRIC_NAME": "character varying",
        "TABLE": "character varying",
        "IDENTIFIER": "character varying",
        "COLUMN": "character varying",
        "VALUE": "double precision",
        "LOWER_THRESHOLD": "double precision",
        "UPPER_THRESHOLD": "double precision",
        "RESULT": "character varying",
        "INSERT_TIMESTAMP": "timestamp without time zone",
    }


@pytest.mark.services
@pytest.mark.usefixtures("registry")
@pytest.mark.parametrize(
    ("result_table", "reference"),
    [
        ("contract.koality_results", "`contract.koality_results`"),
        # Put in backticks as a check's table is (https://github.com/ottogroup/koality/issues/554)
        ("contract.koality-results", "`contract.koality-results`"),
        ('"contract".koality_results2', "`contract`.`koality_results2`"),
    ],
)
def test_results_persist_to_bigquery(
    bigquery_service: Service,
    make_executor: Callable[[Config], CheckExecutor],
    result_table: str,
    reference: str,
) -> None:
    """The first run creates the result table, the second finds it and only inserts.

    So an account that may only insert into the table needn't create tables
    (https://github.com/ottogroup/koality/issues/331).
    """
    assert bigquery_service.backend is not None
    register_backend(bigquery_service.backend)
    conn = _connect(bigquery_service.database_setup)
    try:
        conn.execute("CALL bigquery_execute('bq', ?)", [f"DROP TABLE IF EXISTS {reference}"])
    finally:
        conn.close()
    config = Config.model_validate(
        {
            "name": "bigquery-results",
            "database_setup": bigquery_service.database_setup,
            "database_accessor": "bq",
            "defaults": {"result_table": result_table, "filters": DATE_FILTER},
            "check_bundles": [
                {
                    "name": "bundle",
                    "checks": [
                        {
                            "check_type": "CountCheck",
                            "table": "contract.ShopOrders",
                            "check_column": "*",
                            # Both thresholds: the emulator can't parse the infinity an open one is stored as
                            "lower_threshold": 1,
                            "upper_threshold": 100,
                        },
                    ],
                },
            ],
        },
    )
    statements: list[str] = []
    for _ in range(2):
        executor = make_executor(config)
        backend = executor.backend
        original = backend.query

        def recording(
            sql: str,
            original: Callable[[str], duckdb.DuckDBPyRelation] = original,
        ) -> duckdb.DuckDBPyRelation:
            statements.append(sql)
            return original(sql)

        backend.query = recording  # ty: ignore[invalid-assignment]
        executor.run()
        assert not executor.check_errored, executor.result_dicts

    assert sum(statement.startswith("CREATE TABLE") for statement in statements) == 1
    day = dt.date.fromisoformat(DATE)
    history = executor.backend.read_results(result_table, "IDENTIFIER", ["row_count"], (day, day + dt.timedelta(1)))
    conn = _connect(bigquery_service.database_setup)
    try:
        [(count,)] = conn.execute(
            "SELECT * FROM bigquery_query('bq', ?, use_rest_api := true)",
            [f"SELECT COUNT(*) FROM {reference}"],  # noqa: S608
        ).fetchall()
    finally:
        conn.close()
    assert count == 2
    assert len(history) == 2


@pytest.mark.services
def test_bigquery_plans_a_query_with_a_dry_run(bigquery_service: Service) -> None:
    """A valid query's plan is its dry run's bytes; an invalid one raises (https://github.com/ottogroup/koality/issues/373)."""
    assert bigquery_service.backend is not None
    conn = _connect(bigquery_service.database_setup)
    try:
        backend = bigquery_service.backend(conn, "bq", None)

        plan = backend.plan("SELECT shop, amount FROM `contract.ShopOrders`")

        assert plan.startswith("BigQuery dry run: ")
        assert " processed" in plan
        assert "unknown bytes" not in plan
        with pytest.raises(duckdb.Error):
            backend.plan("SELECT nope FROM `contract.ShopOrders`")
    finally:
        conn.close()


@pytest.mark.services
@pytest.mark.usefixtures("registry")
@pytest.mark.parametrize(("aggregate", "value"), [("SUM(amount)", 0.0), ("COUNT(*)", 0.0)])
def test_reconciliation_across_postgres_and_bigquery(
    postgres_service: Service,
    bigquery_service: Service,
    make_executor: Callable[[Config], CheckExecutor],
    aggregate: str,
    value: float,
) -> None:
    """A Postgres source against a BigQuery target: BigQuery's side is computed there, in its SQL.

    https://github.com/ottogroup/koality/issues/370
    """
    assert bigquery_service.backend is not None
    register_backend(bigquery_service.backend)
    check = {
        "check_type": "ReconciliationCheck",
        "left_table": "ShopOrders",
        "right_table": "contract.ShopOrders",
        "right_accessor": "bq",
        "name": "orders_difference",
        "aggregate": aggregate,
        "filters": DATE_FILTER,
        "lower_threshold": -0.001,
        "upper_threshold": 0.001,
    }
    config = Config.model_validate(
        {
            "name": "across",
            "database_setup": f"{postgres_service.database_setup}; {bigquery_service.database_setup}",
            "database_accessor": "src",
            "defaults": {},
            "check_bundles": [{"name": "bundle", "checks": [check]}],
        },
    )
    executor = make_executor(config)

    (result,) = executor.run()

    assert not executor.check_errored, executor.result_dicts
    assert (result["VALUE"], result["RESULT"]) == (pytest.approx(value), "SUCCESS")
    assert executor.checks[0].remote_staged.keys() == {"right"}


@pytest.mark.services
@pytest.mark.usefixtures("registry")
def test_failing_keys_persist_to_bigquery(
    bigquery_service: Service,
    make_executor: Callable[[Config], CheckExecutor],
) -> None:
    """`keys_table` gets a row per failing row, with its keys as JSON (https://github.com/ottogroup/koality/issues/368)."""
    assert bigquery_service.backend is not None
    register_backend(bigquery_service.backend)
    conn = _connect(bigquery_service.database_setup)
    try:
        conn.execute("CALL bigquery_execute('bq', 'DROP TABLE IF EXISTS contract.koality_keys')")
    finally:
        conn.close()
    config = Config.model_validate(
        {
            "name": "bigquery-keys",
            "database_setup": bigquery_service.database_setup,
            "database_accessor": "bq",
            "defaults": {"keys_table": "contract.koality_keys", "filters": DATE_FILTER},
            "check_bundles": [
                {
                    "name": "bundle",
                    "checks": [
                        {
                            "check_type": "NullRatioCheck",
                            "table": "contract.ShopOrders",
                            "check_column": "amount",
                            "upper_threshold": 0,
                            "diagnostics": {"key_columns": ["skuCode"]},
                        },
                    ],
                },
            ],
        },
    )

    executor = make_executor(config)
    executor.run()

    assert executor.result_dicts[0]["RESULT"] == "FAIL"
    conn = _connect(bigquery_service.database_setup)
    try:
        rows = conn.execute(
            "SELECT * FROM bigquery_query('bq', 'SELECT METRIC_NAME, KEYS FROM contract.koality_keys', "
            "use_rest_api := true)",
        ).fetchall()
    finally:
        conn.close()
    assert rows == [("amount_null_ratio", '{"skuCode": "X 1"}')]


@pytest.mark.services
def test_results_persist_to_an_existing_postgres_table_with_only_insert(
    postgres_service: Service,
    make_executor: Callable[[Config], CheckExecutor],
) -> None:
    """A user with USAGE on the schema and INSERT on the existing table, but not CREATE, writes results.

    `CREATE TABLE IF NOT EXISTS` needed CREATE on the schema even for an existing table
    (https://github.com/ottogroup/koality/issues/187).
    """
    admin_setup = postgres_service.database_setup
    conn = _connect(admin_setup)
    try:
        for statement in (
            "DROP TABLE IF EXISTS locked.results",
            "DROP SCHEMA IF EXISTS locked",
            "DROP ROLE IF EXISTS writer",
            "CREATE SCHEMA locked",
            "CREATE ROLE writer LOGIN PASSWORD ''writer''",
            "GRANT USAGE ON SCHEMA locked TO writer",
            'GRANT SELECT ON "ShopOrders" TO writer',
        ):
            conn.execute(f"CALL postgres_execute('src', '{statement}')")
    finally:
        conn.close()

    def config(setup: str) -> Config:
        return Config.model_validate(
            {
                "name": "postgres-results",
                "database_setup": setup,
                "database_accessor": "src",
                "defaults": {"result_table": "locked.results", "filters": DATE_FILTER},
                "check_bundles": [
                    {
                        "name": "bundle",
                        "checks": [
                            {
                                "check_type": "CountCheck",
                                "table": "ShopOrders",
                                "check_column": "*",
                                "lower_threshold": 1,
                            },
                        ],
                    },
                ],
            },
        )

    # The admin's run creates the table; then the writer may only insert into it
    make_executor(config(admin_setup)).run()
    conn = _connect(admin_setup)
    try:
        conn.execute("CALL postgres_execute('src', 'GRANT INSERT ON locked.results TO writer')")
    finally:
        conn.close()
    writer_setup = admin_setup.replace("user=koality password=koality", "user=writer password=writer")
    assert writer_setup != admin_setup
    writer = make_executor(config(writer_setup))

    writer.run()

    assert not writer.check_errored, writer.result_dicts
    conn = _connect(admin_setup)
    try:
        [(count,)] = conn.execute("SELECT COUNT(*) FROM src.locked.results").fetchall()
    finally:
        conn.close()
    assert count == 2


@pytest.mark.services
@pytest.mark.parametrize("store", ["azure_service", "gcs_service"])
def test_a_date_filter_reads_only_its_day_s_hive_partition_in_an_object_store(
    store: str,
    request: pytest.FixtureRequest,
    tmp_path: Path,
    make_executor: Callable[[Config], CheckExecutor],
) -> None:
    """A view over hive-partitioned Parquet files on Azure or GCS reads only the date filter's day's files.

    Another day's file isn't Parquet, so reading it would fail (https://github.com/ottogroup/koality/issues/573).
    """
    file_store: FileStore = request.getfixturevalue(store)
    root = f"{file_store.url}/by_day"
    conn = _fixture_tables(structs=False)
    conn.execute(f"COPY \"ShopOrders\" TO '{tmp_path / 'by_day'}' (FORMAT parquet, PARTITION_BY (d))")
    conn.close()
    broken = tmp_path / "by_day" / "d=2024-01-09" / "data_0.parquet"
    broken.write_bytes(b"not parquet")
    conn = duckdb.connect()
    try:
        conn.execute(file_store.secret_sql)
        for path in sorted((tmp_path / "by_day").rglob("*.parquet")):
            name = path.relative_to(tmp_path).as_posix()
            if file_store.upload is None:
                # DuckDB copies a file's bytes as they are with a binary read
                conn.execute(
                    f"COPY (SELECT content FROM read_blob('{path}')) TO '{file_store.url}/{name}' (FORMAT blob)",  # noqa: S608
                )
            else:
                file_store.upload(path, name)
    finally:
        conn.close()

    def run(day: str) -> CheckExecutor:
        config = Config.model_validate(
            {
                "name": "hive-partitions",
                "database_setup": f"{file_store.secret_sql}CREATE VIEW orders AS SELECT * FROM "  # noqa: S608
                f"read_parquet('{root}/*/*.parquet', hive_partitioning = true)",
                "database_accessor": "memory",
                "defaults": {"filters": {"d": {"column": "d", "value": day, "type": "date"}}},
                "check_bundles": [
                    {
                        "name": "bundle",
                        "checks": [
                            {"check_type": "CountCheck", "table": "orders", "check_column": "*", "lower_threshold": 1},
                        ],
                    },
                ],
            },
        )
        executor = make_executor(config)
        executor.run()
        return executor

    executor = run(DATE)
    assert not executor.check_errored, executor.result_dicts
    assert [result["VALUE"] for result in executor.result_dicts] == [4]
    with pytest.raises(DatabaseError, match="Failed to load data for table orders"):
        run("2024-01-09")


@pytest.mark.services
def test_s3_views_are_read_once_through_the_memory_accessor(
    s3_parquet_service: Service,
    make_executor: Callable[[Config], CheckExecutor],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With database_accessor `memory` (DuckDB's in-memory database), views over S3 files are fetched like tables.

    The checks then read the staged rows, so each file is read from S3 once per run, not once per check.
    """
    config = Config.model_validate(
        {
            "name": "s3-memory",
            "database_setup": s3_parquet_service.database_setup,
            "database_accessor": "memory",
            "defaults": {"filters": DATE_FILTER},
            "check_bundles": [
                {
                    "name": "bundle",
                    "defaults": {"table": "ShopOrders"},
                    "checks": [
                        {"check_type": "CountCheck", "check_column": "*", "lower_threshold": 1},
                        {"check_type": "NullRatioCheck", "check_column": "amount", "upper_threshold": 0.5},
                    ],
                },
            ],
        },
    )
    executor = make_executor(config)
    # Every read of the source goes through the backend's `query`; the checks run on the staged rows
    queries: list[str] = []
    query = DuckDBBackend.query
    monkeypatch.setattr(DuckDBBackend, "query", lambda self, sql: queries.append(sql) or query(self, sql))

    results = executor.run()

    assert not executor.check_errored, executor.result_dicts
    assert [(result["METRIC_NAME"], result["VALUE"]) for result in results] == [
        ("row_count", 4),
        ("amount_null_ratio", 0.25),
    ]
    assert len(queries) == 1
    assert '"memory"."ShopOrders"' in queries[0]


@pytest.mark.services
def test_results_persist_to_iceberg(
    iceberg_service: Service,
    make_executor: Callable[[Config], CheckExecutor],
) -> None:
    """Results are written to an Iceberg table in the attached REST catalog, and a second run appends."""
    # The REST fixture's catalog writes no metadata-log, which DuckDB expects for a table written in the same session
    setup = f"{iceberg_service.database_setup}; SET iceberg_use_metadata_log = false"
    conn = _connect(setup)
    try:
        conn.execute("CREATE SCHEMA IF NOT EXISTS src.dqm")
        conn.execute("DROP TABLE IF EXISTS src.dqm.results")
    finally:
        conn.close()
    config = Config.model_validate(
        {
            "name": "iceberg-results",
            "database_setup": setup,
            "database_accessor": "src",
            "defaults": {"result_table": "dqm.results", "filters": DATE_FILTER},
            "check_bundles": [
                {
                    "name": "bundle",
                    "checks": [
                        {
                            "check_type": "CountCheck",
                            "table": "contract.ShopOrders",
                            "check_column": "*",
                            "lower_threshold": 1,
                        },
                    ],
                },
            ],
        },
    )

    for _ in range(2):
        executor = make_executor(config)
        executor.run()
        assert not executor.check_errored

    conn = _connect(setup)
    try:
        rows = conn.execute('SELECT "METRIC_NAME", "VALUE", "RESULT" FROM src.dqm.results').fetchall()
    finally:
        conn.close()
    assert rows == [("row_count", 4.0, "SUCCESS")] * 2


@pytest.mark.services
def test_results_and_keys_persist_to_unity_catalog(
    unity_catalog_service: Service,
    make_executor: Callable[[Config], CheckExecutor],
) -> None:
    """`result_table` and `keys_table` are created as managed Delta tables in the catalog, and a second run appends.

    https://github.com/ottogroup/koality/issues/449
    """
    setup = unity_catalog_service.database_setup
    config = Config.model_validate(
        {
            "name": "unity-catalog-results",
            "database_setup": setup,
            "database_accessor": "src",
            "defaults": {"result_table": "dqm.results", "keys_table": "dqm.keys", "filters": DATE_FILTER},
            "check_bundles": [
                {
                    "name": "bundle",
                    "defaults": {"table": "ShopOrders"},
                    "checks": [
                        {"check_type": "CountCheck", "check_column": "*", "lower_threshold": 1},
                        {
                            "check_type": "NullRatioCheck",
                            "check_column": "amount",
                            "upper_threshold": 0,
                            "diagnostics": {"key_columns": ["skuCode"]},
                        },
                    ],
                },
            ],
        },
    )

    for _ in range(2):
        executor = make_executor(config)
        executor.run()
        assert not executor.check_errored, executor.result_dicts

    conn = _connect(setup)
    try:
        results = conn.execute(
            'SELECT "METRIC_NAME", "VALUE", "RESULT" FROM src.dqm.results ORDER BY ALL',
        ).fetchall()
        keys = conn.execute('SELECT "METRIC_NAME", "KEYS" FROM src.dqm.keys').fetchall()
    finally:
        conn.close()
    assert results == [("amount_null_ratio", 0.25, "FAIL")] * 2 + [("row_count", 4.0, "SUCCESS")] * 2
    assert keys == [("amount_null_ratio", '{"skuCode": "X 1"}')] * 2


@pytest.mark.parametrize(
    "local",
    # An attached catalog's, not the session's views'
    [backend for backend in BACKENDS if backend.accessor not in ("", "memory")],
    ids=lambda b: b.name,
)
def test_results_and_keys_persist_to_a_local_catalog(
    local: Backend,
    tmp_path: Path,
    make_executor: Callable[[Config], CheckExecutor],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """result_table and keys_table in an attached catalog: created, appended, and read back as adaptive history.

    DuckLake (https://github.com/ottogroup/koality/issues/446), and SQLite, which stores DATE and TIMESTAMP as text
    (https://github.com/ottogroup/koality/issues/545). A run's two results are more than a batch, so they're appended
    from a TEMP table (https://github.com/ottogroup/koality/issues/694).
    """
    monkeypatch.setattr(DuckDBBackend, "INSERT_BATCH_SIZE", 1)
    if local.name in ("sqlite", "ducklake") and (reason := _extension_unavailable(local.name)):
        pytest.skip(f"DuckDB's {local.name} extension is not available: {reason}")
    assert local.database_setup is not None
    setup = local.database_setup(tmp_path)

    def config(day: str) -> Config:
        return Config.model_validate(
            {
                "name": "local-results",
                "database_setup": setup,
                "database_accessor": "src",
                "defaults": {
                    "result_table": "results",
                    "keys_table": "failing_keys",
                    "filters": {"d": {"column": "d", "value": day, "type": "date"}},
                },
                "check_bundles": [
                    {
                        "name": "bundle",
                        "checks": [
                            # 2 rows a day before 2024-01-10, 4 on it
                            {
                                "check_type": "CountCheck",
                                "table": "ShopOrders",
                                "check_column": "*",
                                "adaptive_thresholds": {"method": "pct_change", "factor": 0.5, "min_history": 2},
                            },
                            {
                                "check_type": "NullRatioCheck",
                                "table": "ShopOrders",
                                "check_column": "amount",
                                "upper_threshold": 0,
                                "diagnostics": {"key_columns": ["shop"]},
                            },
                        ],
                    },
                ],
            },
        )

    days = ["2024-01-07", "2024-01-08", "2024-01-09", "2024-01-10"]
    for day in days:
        executor = make_executor(config(day))
        executor.run()
        assert not executor.check_errored, executor.result_dicts
        if day != days[-1]:
            # A database file (a DuckLake catalog's metadata file) is attached by one connection at a time
            executor.duckdb_client.close()

    # The last day's count's thresholds come from the three days before, read from the catalog: 2 rows ± 50%
    count = executor.checks[0]
    assert (count.lower_threshold, count.upper_threshold) == (1.0, 3.0)
    conn = executor.duckdb_client
    results = conn.execute('SELECT "DATE", "METRIC_NAME", "RESULT" FROM src.results ORDER BY ALL').fetchall()
    keys = conn.execute('SELECT "KEYS" FROM src.failing_keys').fetchall()

    assert [(str(date), metric, result) for date, metric, result in results] == [
        *((day, metric, "SUCCESS") for day in days[:-1] for metric in ("amount_null_ratio", "row_count")),
        ("2024-01-10", "amount_null_ratio", "FAIL"),
        ("2024-01-10", "row_count", "FAIL"),
    ]
    # The null amount's row, written once
    assert len(keys) == 1
    # Only the given checks' rows, filtered in the catalog (https://github.com/ottogroup/koality/issues/671)
    dates = (dt.date(2024, 1, 1), dt.date(2024, 1, 11))
    metrics = ["row_count", "amount_null_ratio"]
    own = executor.backend.read_results(
        "results",
        "IDENTIFIER",
        metrics,
        dates,
        result_keys=[("row_count", "ShopOrders", "*", "ALL")],
    )
    others = executor.backend.read_results(
        "results",
        "IDENTIFIER",
        metrics,
        dates,
        result_keys=[("row_count", "ShopOrders", None, "shop=A")],
    )
    assert sorted((row["METRIC_NAME"], row["COLUMN"]) for row in own) == [("row_count", "*")] * 4
    assert others == []


def test_an_attached_delta_table_is_named_like_its_catalog_and_results_go_to_tables_of_their_own(
    tmp_path: Path,
    make_executor: Callable[[Config], CheckExecutor],
) -> None:
    """An attached Delta table is the one table `<name>.main.<name>` of its catalog `<name>`, so `table` is the name.

    result_table and keys_table each need an attachment of their own, named like them, and are created, appended and
    read back as adaptive history there (https://github.com/ottogroup/koality/issues/570).
    """
    if reason := _extension_unavailable("delta"):
        pytest.skip(f"DuckDB's delta extension is not available: {reason}")
    conn = _fixture_tables(structs=True)
    conn.execute("LOAD delta")
    conn.execute(f"COPY \"ShopOrders\" TO '{tmp_path / 'ShopOrders'}' (FORMAT delta, PARTITION_BY (d))")
    conn.close()
    setup = "; ".join(
        f"ATTACH '{tmp_path / path}' AS {name} (TYPE delta)"
        for path, name in (("ShopOrders", "orders"), ("results", "results"), ("keys", "failing_keys"))
    )

    def config(day: str, table: str = "orders", result_table: str = "results.main.results") -> Config:
        return Config.model_validate(
            {
                "name": "delta-results",
                "database_setup": f"LOAD delta; {setup}",
                "database_accessor": "orders",
                "defaults": {
                    "table": table,
                    "result_table": result_table,
                    "keys_table": "failing_keys.main.failing_keys",
                    "filters": {"d": {"column": "d", "value": day, "type": "date"}},
                },
                "check_bundles": [
                    {
                        "name": "bundle",
                        "checks": [
                            # 2 rows a day before 2024-01-10, 4 on it
                            {
                                "check_type": "CountCheck",
                                "check_column": "*",
                                "adaptive_thresholds": {"method": "pct_change", "factor": 0.5, "min_history": 2},
                            },
                            {
                                "check_type": "NullRatioCheck",
                                "check_column": "amount",
                                "upper_threshold": 0,
                                "diagnostics": {"key_columns": ["shop"]},
                            },
                        ],
                    },
                ],
            },
        )

    days = ["2024-01-07", "2024-01-08", "2024-01-09", "2024-01-10"]
    for day in days:
        executor = make_executor(config(day))
        executor.run()
        assert not executor.check_errored, executor.result_dicts

    # The last day's count's thresholds come from the three days before, read from the Delta table: 2 rows ± 50%
    count = executor.checks[0]
    assert (count.lower_threshold, count.upper_threshold) == (1.0, 3.0)
    conn = executor.duckdb_client
    results = conn.execute('SELECT "DATE", "METRIC_NAME", "RESULT" FROM results ORDER BY ALL').fetchall()
    keys = conn.execute('SELECT "KEYS" FROM failing_keys').fetchall()
    assert [(str(date), metric, result) for date, metric, result in results] == [
        *((day, metric, "SUCCESS") for day in days[:-1] for metric in ("amount_null_ratio", "row_count")),
        ("2024-01-10", "amount_null_ratio", "FAIL"),
        ("2024-01-10", "row_count", "FAIL"),
    ]
    assert keys == [('{"shop": "O\'Brien"}',)]

    # Not by its directory's name, which no table of the catalog has
    executor = make_executor(config(days[-1], table="ShopOrders"))
    with pytest.raises(DatabaseError, match="Failed to load data for table ShopOrders"):
        executor.run()
    # Nor results in the table's catalog under another name: a Delta catalog creates only the table it's named like
    executor = make_executor(config(days[-1], result_table="dqm_results"))
    with pytest.raises(DatabaseError, match=r'Could not persist results to "orders"\."dqm_results"'):
        executor.run()


@pytest.mark.services
@pytest.mark.parametrize("service", ["mysql_service", "mariadb_service"])
def test_results_persist_to_mysql(
    service: str,
    request: pytest.FixtureRequest,
    make_executor: Callable[[Config], CheckExecutor],
) -> None:
    """Results are written to a MySQL (MariaDB) table, and appended (https://github.com/ottogroup/koality/issues/447)."""
    setup = request.getfixturevalue(service).database_setup
    conn = _connect(setup)
    try:
        conn.execute("CALL mysql_execute('src', 'DROP TABLE IF EXISTS results')")
    finally:
        conn.close()
    config = Config.model_validate(
        {
            "name": "mysql-results",
            "database_setup": setup,
            "database_accessor": "src",
            "defaults": {"result_table": "results", "filters": DATE_FILTER},
            "check_bundles": [
                {
                    "name": "bundle",
                    "checks": [
                        {"check_type": "CountCheck", "table": "ShopOrders", "check_column": "*", "lower_threshold": 1},
                        # Its open lower threshold is -inf
                        {
                            "check_type": "NullRatioCheck",
                            "table": "ShopOrders",
                            "check_column": "status",
                            "upper_threshold": 1,
                        },
                    ],
                },
            ],
        },
    )

    for _ in range(2):
        executor = make_executor(config)
        executor.run()
        assert not executor.check_errored, executor.result_dicts

    conn = _connect(setup)
    try:
        rows = conn.execute(
            'SELECT "METRIC_NAME", "VALUE", "LOWER_THRESHOLD", "UPPER_THRESHOLD", "RESULT" FROM src.results',
        ).fetchall()
        types = dict(
            conn.execute(
                "SELECT * FROM mysql_query('src', 'SELECT column_name, data_type FROM information_schema.columns "
                "WHERE table_schema = ''koality'' AND table_name = ''results''')",
            ).fetchall(),
        )
    finally:
        conn.close()

    # MySQL has no infinity: an unbounded threshold is stored as NULL
    assert sorted(rows) == [
        ("row_count", 4.0, 1.0, None, "SUCCESS"),
        ("row_count", 4.0, 1.0, None, "SUCCESS"),
        ("status_null_ratio", 0.25, None, 1.0, "SUCCESS"),
        ("status_null_ratio", 0.25, None, 1.0, "SUCCESS"),
    ]
    assert types["DATE"] == "date"
    assert types["VALUE"] == "double"


RACE_RUNS = 8


@pytest.mark.services
@pytest.mark.parametrize(
    ("service", "drop"),
    [
        ("postgres_service", "CALL postgres_execute('src', 'DROP TABLE IF EXISTS {table}')"),
        ("mysql_service", "CALL mysql_execute('src', 'DROP TABLE IF EXISTS {table}')"),
        ("mariadb_service", "CALL mysql_execute('src', 'DROP TABLE IF EXISTS {table}')"),
        ("sqlserver_service", "SELECT mssql_exec('src', 'DROP TABLE IF EXISTS {table}')"),
    ],
)
def test_runs_creating_result_and_keys_tables_together_all_persist(
    service: str,
    drop: str,
    request: pytest.FixtureRequest,
) -> None:
    """Runs writing a result_table and keys_table that don't exist yet, at once, all persist their rows.

    Postgres fails a CREATE TABLE IF NOT EXISTS racing another's (https://github.com/ottogroup/koality/issues/678), and
    MySQL's extension sends it as a DROP TABLE IF EXISTS and a CREATE, which dropped another run's table with its rows.
    SQL Server's extension caches the catalog, where another run's table isn't found until it's refreshed
    (https://github.com/ottogroup/koality/issues/900).
    """
    setup = request.getfixturevalue(service).database_setup
    day = dt.date(2024, 1, 10)
    result = {
        "DATE": day,
        "METRIC_NAME": "row_count",
        "TABLE": "t",
        "IDENTIFIER": "ALL",
        "VALUE": 1.0,
        "RESULT": "FAIL",
    }
    key = {"DATE": day, "METRIC_NAME": "row_count", "TABLE": "t", "IDENTIFIER": "ALL", "KEYS": "{}"}
    # A few rounds, as a race needn't happen in each
    for _ in range(3):
        conn = _connect(setup)
        try:
            for table in ("race_results", "race_keys"):
                conn.execute(drop.format(table=table))
        finally:
            conn.close()
        connections = [_connect(setup) for _ in range(RACE_RUNS)]
        ready = threading.Barrier(RACE_RUNS)
        errors: list[BaseException] = []

        def write(
            run: int,
            conn: duckdb.DuckDBPyConnection,
            ready: threading.Barrier = ready,
            errors: list[BaseException] = errors,
        ) -> None:
            backend = DuckDBBackend(conn, "src", None)
            ready.wait()
            try:
                now = dt.datetime(2024, 1, 10, 0, 0, run, tzinfo=dt.UTC)
                backend.write_run(("race_results", [result]), ("race_keys", [key]), "IDENTIFIER", now)
            except DatabaseError as e:
                errors.append(e)

        threads = [threading.Thread(target=write, args=item) for item in enumerate(connections)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        for conn in connections:
            conn.close()

        assert not errors, [f"{error}: {error.__cause__}" for error in errors]
        conn = _connect(setup)
        try:
            for table in ("race_results", "race_keys"):
                written = conn.execute(f'SELECT DISTINCT "INSERT_TIMESTAMP" FROM src.{table}').fetchall()  # noqa: S608
                assert len(written) == RACE_RUNS, table
        finally:
            conn.close()


@pytest.mark.services
@pytest.mark.parametrize("service", ["mysql_service", "mariadb_service"])
def test_a_run_s_write_that_a_deadlock_rolled_back_is_written_again(
    service: str,
    request: pytest.FixtureRequest,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Once, its results and keys (https://github.com/ottogroup/koality/issues/823)."""
    setup = request.getfixturevalue(service).database_setup
    day = dt.date(2024, 1, 10)
    result = {"DATE": day, "METRIC_NAME": "row_count", "TABLE": "t", "IDENTIFIER": "ALL", "RESULT": "FAIL"}
    key = {"DATE": day, "METRIC_NAME": "row_count", "TABLE": "t", "IDENTIFIER": "ALL", "KEYS": "{}"}
    tables = ("deadlock_results", "deadlock_keys")
    other, watcher, conn = (_connect(setup) for _ in range(3))
    backend = DuckDBBackend(conn, "src", None)

    def write(second: int) -> None:
        now = dt.datetime(2024, 1, 10, 0, 0, second, tzinfo=dt.UTC)
        backend.write_run((tables[0], [result]), (tables[1], [key]), "IDENTIFIER", now)

    def locked(table: str) -> None:
        other.execute(f"CALL mysql_execute('src', 'SELECT * FROM {table} FOR UPDATE')")  # noqa: S608

    def waits() -> bool:
        running = (
            "SELECT COUNT(*) AS n FROM information_schema.processlist WHERE info LIKE ''INSERT%deadlock_results%''"
        )
        return watcher.execute(f"SELECT n FROM mysql_query('src', '{running}')").fetchall()[0][0] > 0  # noqa: S608

    try:
        write(0)
        # Another transaction that has written more, which the database rolls back last, locks the results
        other.execute("BEGIN TRANSACTION")
        for _ in range(8):
            other.execute(f"CALL mysql_execute('src', 'INSERT INTO {tables[0]} SELECT * FROM {tables[0]}')")  # noqa: S608
        locked(tables[0])
        with caplog.at_level(logging.WARNING), ThreadPoolExecutor(1) as pool:
            # It writes its keys, then waits for the results' lock, whose holder then waits for the keys': a deadlock
            written = pool.submit(write, 1)
            deadline = time.monotonic() + 20
            while not waits() and time.monotonic() < deadline:
                time.sleep(0.05)
            try:
                locked(tables[1])
            finally:
                other.execute("ROLLBACK")
            written.result()

        assert "deadlock" in caplog.text
        for table in tables:
            rows = watcher.execute(f'SELECT second("INSERT_TIMESTAMP") FROM src.{table}').fetchall()  # noqa: S608
            assert sorted(rows) == [(0,), (1,)], table
    finally:
        # Their open transactions would block the DROP
        other.close()
        conn.close()
        for table in tables:
            watcher.execute(f"CALL mysql_execute('src', 'DROP TABLE IF EXISTS {table}')")
        watcher.close()


def test_open_threshold_is_null_in_a_catalog_without_infinity_without_accessor(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Without an accessor, `catalog.table` is written by its catalog's type, e.g. MySQL's open threshold as NULL.

    SQLite stands in for MySQL, which has no infinity (https://github.com/ottogroup/koality/issues/447).
    """
    if reason := _extension_unavailable("sqlite"):
        pytest.skip(f"DuckDB's sqlite extension is not available: {reason}")
    monkeypatch.setattr(duckdb_catalog, "_WITHOUT_INFINITY", frozenset({"sqlite"}))
    config = Config.model_validate(
        {
            "name": "no-infinity",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {"result_table": "lite.results", "filters": DATE_FILTER},
            "check_bundles": [
                {
                    "name": "bundle",
                    "checks": [
                        # Its open lower threshold is -inf
                        {
                            "check_type": "NullRatioCheck",
                            "table": "ShopOrders",
                            "check_column": "status",
                            "upper_threshold": 1,
                        },
                    ],
                },
            ],
        },
    )

    with duckdb.connect() as conn:
        conn.execute(f"LOAD sqlite; ATTACH '{tmp_path / 'lite.db'}' AS lite (TYPE sqlite)")
        _execute_each(conn, _fixture_sql("", structs=False))
        CheckExecutor(config, duckdb_client=conn).run()
        rows = conn.execute('SELECT "LOWER_THRESHOLD", "UPPER_THRESHOLD" FROM lite.results').fetchall()

    assert rows == [(None, 1.0)]


@pytest.mark.services
def test_results_and_keys_persist_to_sqlserver(
    sqlserver_service: Service,
    make_executor: Callable[[Config], CheckExecutor],
) -> None:
    """Results and failing keys are written to SQL Server, appended, and read back as adaptive thresholds' history.

    https://github.com/ottogroup/koality/issues/450
    """
    setup = sqlserver_service.database_setup
    conn = _connect(setup)
    try:
        for table in ("results", "failing_keys"):
            conn.execute(f"DROP TABLE IF EXISTS src.{table}")
    finally:
        conn.close()
    config = Config.model_validate(
        {
            "name": "sqlserver-results",
            "database_setup": setup,
            "database_accessor": "src",
            "defaults": {"result_table": "results", "keys_table": "failing_keys", "filters": DATE_FILTER},
            "check_bundles": [
                {
                    "name": "bundle",
                    "checks": [
                        {"check_type": "CountCheck", "table": "ShopOrders", "check_column": "*", "lower_threshold": 1},
                        # Its open lower threshold is -inf; it fails, writing its failing row's key
                        {
                            "check_type": "NullRatioCheck",
                            "table": "ShopOrders",
                            "check_column": "amount",
                            "upper_threshold": 0,
                            "diagnostics": {"key_columns": ["skuCode"]},
                        },
                    ],
                },
            ],
        },
    )

    for _ in range(2):
        executor = make_executor(config)
        executor.run()
        assert not executor.check_errored, executor.result_dicts
    history = executor.backend.read_results(
        "results",
        "IDENTIFIER",
        ["row_count"],
        (dt.date(2024, 1, 1), dt.date(2024, 1, 11)),
    )

    conn = _connect(setup)
    try:
        rows = conn.execute(
            'SELECT "METRIC_NAME", "VALUE", "LOWER_THRESHOLD", "UPPER_THRESHOLD", "RESULT" FROM src.results',
        ).fetchall()
        keys = conn.execute('SELECT "METRIC_NAME", "KEYS" FROM src.failing_keys').fetchall()
        types = dict(
            conn.execute(
                "SELECT * FROM mssql_scan('src', 'SELECT name, TYPE_NAME(system_type_id) FROM sys.columns "
                "WHERE object_id = OBJECT_ID(''results'')')",
            ).fetchall(),
        )
    finally:
        conn.close()

    # SQL Server has no infinity: an unbounded threshold is stored as NULL
    assert sorted(rows) == [
        ("amount_null_ratio", 0.25, None, 0.0, "FAIL"),
        ("amount_null_ratio", 0.25, None, 0.0, "FAIL"),
        ("row_count", 4.0, 1.0, None, "SUCCESS"),
        ("row_count", 4.0, 1.0, None, "SUCCESS"),
    ]
    assert keys == [("amount_null_ratio", '{"skuCode": "X 1"}')] * 2
    assert [(row["DATE"], row["VALUE"]) for row in history] == [(dt.date(2024, 1, 10), 4.0)] * 2
    assert (types["DATE"], types["VALUE"], types["INSERT_TIMESTAMP"]) == ("date", "float", "datetime2")


ORACLE_SERVICES = ["oracle_service", "oracle_oci_service"]


def _oracle_admin(service: Service, *statements: str) -> None:
    """Run DDL `statements` in Oracle itself, through oracle_scanner."""
    conn = _connect(service.database_setup)
    try:
        for statement in statements:
            # As PL/SQL: a block of its own, also around a trigger's
            block = f"BEGIN EXECUTE IMMEDIATE {sql_literal(statement)}; END;"
            conn.execute("SELECT * FROM oracle_plsql('ora', ?)", [block]).fetchall()
    finally:
        conn.close()


@pytest.mark.services
@pytest.mark.parametrize("extension", ORACLE_SERVICES)
def test_results_and_keys_persist_to_oracle(
    extension: str,
    oracle_service: Service,
    request: pytest.FixtureRequest,
    make_executor: Callable[[Config], CheckExecutor],
) -> None:
    """Results and failing keys are written to Oracle, appended, and read back as adaptive thresholds' history.

    The tables are created by the oracle_scanner extension; the oracle extension only writes into existing ones
    (https://github.com/ottogroup/koality/issues/571).
    """
    service = request.getfixturevalue(extension)
    conn = _connect(oracle_service.database_setup)
    try:
        for table in ("results", "failing_keys"):
            conn.execute(f"DROP TABLE IF EXISTS src.{table}")
    finally:
        conn.close()

    def run(setup: str) -> CheckExecutor:
        config = Config.model_validate(
            {
                "name": "oracle-results",
                "database_setup": setup,
                "database_accessor": "src",
                "defaults": {"result_table": "results", "keys_table": "failing_keys", "filters": DATE_FILTER},
                "check_bundles": [
                    {
                        "name": "bundle",
                        "defaults": {"table": "ShopOrders"},
                        "checks": [
                            {"check_type": "CountCheck", "check_column": "*", "lower_threshold": 1},
                            # Its open lower threshold is -inf; it fails, writing its failing row's key
                            {
                                "check_type": "NullRatioCheck",
                                "check_column": "amount",
                                "upper_threshold": 0,
                                "diagnostics": {"key_columns": ["skuCode"]},
                            },
                        ],
                    },
                ],
            },
        )
        executor = make_executor(config)
        executor.run()
        assert not executor.check_errored, executor.result_dicts
        return executor

    # The first creates the tables
    run(oracle_service.database_setup)
    executor = run(service.database_setup)
    days = (dt.date(2024, 1, 1), dt.date(2024, 1, 11))
    history = executor.backend.read_results("results", "IDENTIFIER", ["row_count"], days)
    latest = executor.backend.read_latest("results", "IDENTIFIER", ["row_count"], ["ShopOrders"])
    conn = _connect(service.database_setup)
    try:
        rows = conn.execute(
            'SELECT "METRIC_NAME", "VALUE", "LOWER_THRESHOLD", "UPPER_THRESHOLD", "RESULT" FROM src.results',
        ).fetchall()
        inserted = conn.execute('SELECT MAX("INSERT_TIMESTAMP") FROM src.results').fetchall()
        keys = conn.execute('SELECT "METRIC_NAME", "KEYS" FROM src.failing_keys').fetchall()
    finally:
        conn.close()
    conn = _connect(oracle_service.database_setup)
    try:
        types = dict(
            conn.execute(
                "SELECT * FROM oracle_query('ora', "
                "'SELECT column_name, data_type FROM user_tab_columns WHERE table_name = :1', ['results'])",
            ).fetchall(),
        )
    finally:
        conn.close()

    # Neither extension writes infinity to every column: an open threshold is stored as NULL
    assert sorted(rows) == [
        ("amount_null_ratio", 0.25, None, 0.0, "FAIL"),
        ("amount_null_ratio", 0.25, None, 0.0, "FAIL"),
        ("row_count", 4.0, 1.0, None, "SUCCESS"),
        ("row_count", 4.0, 1.0, None, "SUCCESS"),
    ]
    assert inserted == [(executor.insert_timestamp.replace(tzinfo=None),)]
    assert keys == [("amount_null_ratio", '{"skuCode": "X 1"}')] * 2
    assert [(row["DATE"], row["VALUE"]) for row in history] == [(dt.date(2024, 1, 10), 4.0)] * 2
    assert [(row["DATE"], row["RESULT"]) for row in latest] == [(dt.date(2024, 1, 10), "SUCCESS")]
    assert (types["DATE"], types["VALUE"], types["INSERT_TIMESTAMP"]) == ("DATE", "BINARY_DOUBLE", "TIMESTAMP(6)")


@pytest.mark.services
def test_a_run_whose_keys_oracle_refuses_persists_no_results(oracle_service: Service) -> None:
    """Both are written in one transaction of Oracle's, e.g. also with keys longer than a VARCHAR2's 4000 bytes.

    https://github.com/ottogroup/koality/issues/571
    """
    day = dt.date(2024, 1, 10)
    result = {"DATE": day, "METRIC_NAME": "row_count", "TABLE": "t", "IDENTIFIER": "ALL", "RESULT": "FAIL"}
    key = {"DATE": day, "METRIC_NAME": "row_count", "TABLE": "t", "IDENTIFIER": "ALL", "KEYS": "{}"}
    now = dt.datetime(2024, 1, 10, tzinfo=dt.UTC)
    # Before connecting: the extension lists a schema's tables once
    _oracle_admin(
        oracle_service,
        'CREATE TABLE "tx_clob" ("DATE" DATE, "METRIC_NAME" VARCHAR2(4000), "TABLE" VARCHAR2(4000), '
        '"IDENTIFIER" VARCHAR2(4000), "COLUMN" VARCHAR2(4000), "KEYS" CLOB, "INSERT_TIMESTAMP" TIMESTAMP(6))',
    )
    conn = _connect(oracle_service.database_setup)
    try:
        backend = DuckDBBackend(conn, "src", None)
        backend.write_run(("tx_results", [result]), ("tx_keys", [key]), "IDENTIFIER", now)
        with pytest.raises(DatabaseError, match="Could not persist keys"):
            backend.write_run(
                ("tx_results", [result]),
                ("tx_keys", [{**key, "KEYS": "x" * 4001}]),
                "IDENTIFIER",
                now,
            )
        counts = [conn.execute(f"SELECT COUNT(*) FROM src.{t}").fetchall() for t in ("tx_results", "tx_keys")]  # noqa: S608
        # A table made with a CLOB takes them
        backend.write_keys("tx_clob", [{**key, "KEYS": "x" * 4001}], "IDENTIFIER", now)
        lengths = conn.execute('SELECT LENGTH("KEYS") FROM src.tx_clob').fetchall()
    finally:
        for table in ("tx_results", "tx_keys", "tx_clob"):
            conn.execute(f"DROP TABLE IF EXISTS src.{table}")
        conn.close()

    assert counts == [[(1,)], [(1,)]]
    assert lengths == [(4001,)]


@pytest.mark.services
@pytest.mark.parametrize("extension", ORACLE_SERVICES)
def test_oracle_s_text_and_numbers_give_duckdb_s_values(
    extension: str,
    oracle_service: Service,
    request: pytest.FixtureRequest,
    make_executor: Callable[[Config], CheckExecutor],
) -> None:
    """Of an empty text (NULL in Oracle), a padded CHAR, a plain NUMBER and a FLOAT.

    Fetched and computed at the source, also in sessions comparing linguistically: no extension sends Oracle a
    comparison it would answer otherwise (https://github.com/ottogroup/koality/issues/571).
    """
    setup = request.getfixturevalue(extension).database_setup
    rows = [
        "DATE '2024-01-10', 'ok', 'a', 'ok', 9, 9",
        "TO_DATE('2024-01-10 15:30', 'YYYY-MM-DD HH24:MI'), 'OK', 'A', 'OK', 100, 100",
        "DATE '2024-01-10', 'ok ', 'b', 'x', 1.5, 1.5",
        "DATE '2024-01-10', '', '', '', NULL, NULL",
    ]
    _oracle_admin(
        oracle_service,
        "CREATE TABLE coll (d DATE, s VARCHAR2(20), v VARCHAR2(20), c CHAR(5), n NUMBER, f FLOAT)",
        *(f"INSERT INTO coll VALUES ({row})" for row in rows),  # noqa: S608
        # As an application's logon trigger may: 'ok' = 'OK' then
        "CREATE TRIGGER linguistic AFTER LOGON ON SCHEMA BEGIN "
        "EXECUTE IMMEDIATE 'ALTER SESSION SET NLS_COMP = LINGUISTIC'; "
        "EXECUTE IMMEDIATE 'ALTER SESSION SET NLS_SORT = BINARY_CI'; END;",
    )

    def filtered(column: str, operator: str, value: object) -> dict[str, dict]:
        return {**DATE_FILTER, column: {"column": column, "operator": operator, "value": value}}

    cast = {"cast": {"n": "DECIMAL(38, 10)"}}
    count = {"check_type": "CountCheck", "check_column": "*"}
    checks: dict[str, tuple[dict, float]] = {
        "ok": ({**count, "filters": filtered("s", "=", "ok")}, 1),
        "not_ok": ({**count, "filters": filtered("s", "!=", "ok")}, 2),
        "not_empty": ({**count, "filters": filtered("s", "!=", "")}, 3),
        "from_a": ({**count, "filters": filtered("v", ">=", "a")}, 2),
        "like": ({**count, "filters": filtered("s", "LIKE", "o%")}, 2),
        # A CHAR(5) is padded with blanks
        "char": ({**count, "filters": filtered("c", "=", "ok")}, 0),
        "char_padded": ({**count, "filters": filtered("c", "=", "ok   ")}, 1),
        "distinct": ({"check_type": "CountCheck", "check_column": "s", "distinct": True}, 3),
        "duplicates": ({"check_type": "DuplicateCheck", "check_column": "v"}, 1),
        "nulls": ({"check_type": "NullRatioCheck", "check_column": "s"}, 0.25),
        "in_set": (
            {"check_type": "ValueSetCheck", "check_column": "v", "value_set": ["a"], "direction": "values_in_set"},
            0.25,
        ),
        "range": ({"check_type": "RangeRatioCheck", "check_column": "v", "min_value": "A", "max_value": "M"}, 0.25),
        "max": ({"check_type": "MaxCheck", "check_column": "n", **cast}, 100),
        "sum": ({"check_type": "SumCheck", "check_column": "n", **cast}, 110.5),
        "float_max": ({"check_type": "MaxCheck", "check_column": "f", "cast": {"f": "DOUBLE"}}, 100),
    }
    values = []
    try:
        for at_source in (False, True):
            config = Config.model_validate(
                {
                    "name": "oracle-values",
                    "database_setup": setup,
                    "database_accessor": "src",
                    "defaults": {"table": "coll", "filters": DATE_FILTER, "aggregate_at_source": at_source},
                    "check_bundles": [
                        {
                            "name": "bundle",
                            "checks": [
                                {**check, "metric_name": name, "lower_threshold": 0}
                                for name, (check, _) in checks.items()
                            ],
                        },
                    ],
                },
            )
            executor = make_executor(config)
            results = executor.run()
            assert not executor.check_errored, executor.result_dicts
            values.append({result["METRIC_NAME"]: result.get("VALUE") for result in results})
    finally:
        _oracle_admin(oracle_service, "DROP TRIGGER linguistic", "DROP TABLE coll")

    # A count of no rows is missing data
    expected = {name: value for name, (_, value) in checks.items() if name != "char"}
    for found in values:
        assert found.pop("data_exists") is None
        assert found == pytest.approx(expected)


def _clickhouse_query(conn: duckdb.DuckDBPyConnection, sql: str) -> list[tuple]:
    """Return the rows of `sql`, run in ClickHouse."""
    return conn.execute("SELECT * FROM clickhouse_query('src', ?)", [sql]).fetchall()


@pytest.mark.services
def test_results_and_keys_persist_to_clickhouse(
    clickhouse_service: Service,
    make_executor: Callable[[Config], CheckExecutor],
) -> None:
    """Results and failing keys are written to ClickHouse tables, appended, and read back as adaptive history.

    https://github.com/ottogroup/koality/issues/568
    """
    setup = clickhouse_service.database_setup
    conn = _connect(setup)
    try:
        for table in ("results", "failing_keys"):
            conn.execute(f"DROP TABLE IF EXISTS src.{table}")
    finally:
        conn.close()

    def config(day: str) -> Config:
        return Config.model_validate(
            {
                "name": "clickhouse-results",
                "database_setup": setup,
                "database_accessor": "src",
                "defaults": {
                    "result_table": "results",
                    "keys_table": "failing_keys",
                    "filters": {"d": {"column": "d", "value": day, "type": "date"}},
                },
                "check_bundles": [
                    {
                        "name": "bundle",
                        "defaults": {"table": "ShopOrders"},
                        "checks": [
                            # 2 rows a day before 2024-01-10, 4 on it
                            {
                                "check_type": "CountCheck",
                                "check_column": "*",
                                "adaptive_thresholds": {"method": "pct_change", "factor": 0.5, "min_history": 2},
                            },
                            # Its open lower threshold is -inf; it fails on 2024-01-10, writing its failing row's key
                            {
                                "check_type": "NullRatioCheck",
                                "check_column": "amount",
                                "upper_threshold": 0,
                                "diagnostics": {"key_columns": ["skuCode"]},
                            },
                        ],
                    },
                ],
            },
        )

    days = ["2024-01-07", "2024-01-08", "2024-01-09", "2024-01-10"]
    for day in days:
        executor = make_executor(config(day))
        executor.run()
        assert not executor.check_errored, executor.result_dicts

    # The last day's count's thresholds come from the three days before, read from ClickHouse: 2 rows ± 50%
    count = executor.checks[0]
    assert (count.lower_threshold, count.upper_threshold) == (1.0, 3.0)
    # As an alert's `changes` reads them
    latest = executor.backend.read_latest("results", "IDENTIFIER", ["row_count", "amount_null_ratio"], ["ShopOrders"])
    assert {(row["METRIC_NAME"], row["DATE"], row["RESULT"]) for row in latest} == {
        ("row_count", dt.date(2024, 1, 10), "FAIL"),
        ("amount_null_ratio", dt.date(2024, 1, 10), "FAIL"),
    }
    conn = _connect(setup)
    try:
        results = conn.execute(
            'SELECT "DATE", "METRIC_NAME", "LOWER_THRESHOLD", "UPPER_THRESHOLD", "RESULT" FROM src.results '
            'WHERE "DATE" = ? ORDER BY ALL',
            [days[-1]],
        ).fetchall()
        keys = conn.execute('SELECT "METRIC_NAME", "KEYS" FROM src.failing_keys').fetchall()
        [(inserted,)] = conn.execute(
            'SELECT DISTINCT "INSERT_TIMESTAMP" FROM src.results WHERE "DATE" = ?',
            [days[-1]],
        ).fetchall()
        engines = dict(
            _clickhouse_query(
                conn,
                "SELECT name, engine FROM system.tables "
                "WHERE database = 'koality' AND name IN ('results', 'failing_keys')",
            ),
        )
        types = dict(
            _clickhouse_query(
                conn,
                "SELECT name, type FROM system.columns WHERE database = 'koality' AND table = 'results'",
            ),
        )
    finally:
        conn.close()

    # ClickHouse's Float64 has infinity, so an open threshold is stored as it is
    assert results == [
        (dt.date(2024, 1, 10), "amount_null_ratio", -math.inf, 0.0, "FAIL"),
        (dt.date(2024, 1, 10), "row_count", 1.0, 3.0, "FAIL"),
    ]
    assert keys == [("amount_null_ratio", '{"skuCode": "X 1"}')]
    # Created by the extension as MergeTree tables of Nullable columns; the run's time, in UTC
    assert engines == {"results": "MergeTree", "failing_keys": "MergeTree"}
    assert (types["DATE"], types["VALUE"], types["INSERT_TIMESTAMP"]) == (
        "Nullable(Date32)",
        "Nullable(Float64)",
        "Nullable(DateTime64(6, 'UTC'))",
    )
    assert inserted == executor.insert_timestamp


@pytest.mark.services
def test_a_null_in_a_clickhouse_column_without_nullable_is_its_type_s_default(
    clickhouse_service: Service,
    make_executor: Callable[[Config], CheckExecutor],
) -> None:
    """A ClickHouse column that isn't `Nullable` stores a NULL as its type's default, e.g. '' or 0: not NULL in koality.

    https://github.com/ottogroup/koality/issues/568
    """
    setup = clickhouse_service.database_setup
    conn = _connect(setup)
    try:
        for statement in (
            "DROP TABLE IF EXISTS plain",
            "CREATE TABLE plain (d Date, s String, n Float64, ns Nullable(String)) ENGINE = MergeTree ORDER BY d",
            "INSERT INTO plain VALUES ('2024-01-10', 'a', 1, 'a'), ('2024-01-10', NULL, NULL, NULL)",
        ):
            conn.execute("CALL clickhouse_execute('src', ?)", [statement])
    finally:
        conn.close()
    checks = [
        {"check_type": "NullRatioCheck", "check_column": column, "upper_threshold": 1} for column in ("s", "n", "ns")
    ] + [
        {
            "check_type": "ConditionCheck",
            "name": "s_empty",
            "condition": "s = ''",
            "columns": ["s"],
            "upper_threshold": 1,
        },
    ]
    config = Config.model_validate(
        {
            "name": "clickhouse-defaults",
            "database_setup": setup,
            "database_accessor": "src",
            "defaults": {"table": "plain", "filters": DATE_FILTER},
            "check_bundles": [{"name": "bundle", "checks": checks}],
        },
    )
    executor = make_executor(config)

    results = executor.run()

    assert not executor.check_errored, executor.result_dicts
    assert {result["METRIC_NAME"]: result["VALUE"] for result in results} == {
        "s_null_ratio": 0.0,
        "n_null_ratio": 0.0,
        "ns_null_ratio": 0.5,
        "s_empty": 0.5,
    }


# k, s, x of the table `unsized`, in ClickHouse and in DuckDB
UNSIZED_ROWS = "(1, 'a', 1.5), (2, 'b', 2.5), (3, 'c', -2.5), (4, NULL, NULL)"


def _unsized_setup(service: Service) -> str:
    """Create the table `unsized` in ClickHouse; return a setup with it, a copy of it in DuckDB and a view of it."""
    setup = service.database_setup
    conn = _connect(setup)
    try:
        conn.execute("CREATE OR REPLACE TABLE src.unsized (d DATE, k INTEGER, s VARCHAR, x DOUBLE)")
        conn.execute(f"INSERT INTO src.unsized SELECT DATE '2024-01-10', * FROM (VALUES {UNSIZED_ROWS})")  # noqa: S608
        # On these rows the extension's COUNT_IF(s IS NULL) is wrong only sometimes, any number or the right one, so no
        # single query tells whether it's fixed (https://github.com/ottogroup/koality/issues/881,
        # https://github.com/ottogroup/koality/issues/904); koality's detours (`SqlDialect.evaluates_scans`) are right
        # either way
    finally:
        conn.close()
    return (
        f"{setup}; ATTACH ':memory:' AS loc; CREATE TABLE loc.unsized AS SELECT DATE '2024-01-10' AS d, * "  # noqa: S608
        f"FROM (VALUES {UNSIZED_ROWS}) v(k, s, x); CREATE VIEW loc.unsized_view AS SELECT * FROM src.koality.unsized"
    )


@pytest.mark.services
@pytest.mark.parametrize(
    ("accessor", "table"),
    [("src", "unsized"), ("", "src.unsized"), ("loc", "unsized_view"), ("", "loc.unsized_view")],
)
def test_checks_of_a_clickhouse_table_have_duckdb_s_values(
    accessor: str,
    table: str,
    clickhouse_service: Service,
    make_executor: Callable[[Config], CheckExecutor],
) -> None:
    """Also where DuckDB evaluates an expression wrongly on the extension's scan, computed at the source or without one.

    There `s IS NULL` can be false for a NULL, and `s IN (...)` can crash, which ends the connection
    (https://github.com/ottogroup/koality/issues/580).
    """
    null_s = {**DATE_FILTER, "s": {"column": "COALESCE(s IS NULL, FALSE)", "value": True}}
    value_set = {"check_type": "ValueSetCheck", "direction": "values_in_set"}
    checks = [
        {"check_type": "NullRatioCheck", "check_column": "s"},
        {**value_set, "check_column": "s", "value_set": ["a", "b"]},
        {**value_set, "check_column": "k", "value_set": [1, 2, 3]},
        {"check_type": "AverageCheck", "metric_name": "null_avg", "check_column": "CAST(s IS NULL AS INTEGER)"},
        {"check_type": "CountCheck", "metric_name": "null_count", "check_column": "*", "filters": null_s},
        {"check_type": "ConditionCheck", "name": "condition", "condition": "s IN ('a', 'b') OR s IS NULL"},
        {"check_type": "SumCheck", "check_column": "x"},
        # Fetched in one query with the others' rows: `(d = ... AND s IS NULL) OR (...)`
        {
            "check_type": "CountCheck",
            "metric_name": "s_null",
            "check_column": "x",
            "filters": {**DATE_FILTER, "s": {"column": "s", "value": None}, "k": {"column": "k", "value": 4}},
        },
        {
            "check_type": "CountCheck",
            "metric_name": "in_count",
            "check_column": "k",
            "filters": {**DATE_FILTER, "s": {"column": "s", "operator": "NOT IN", "value": ["b", "c"]}},
        },
        {"check_type": "CustomSqlCheck", "name": "every_row", "sql": "SELECT COUNT(*) FROM {table}", "columns": ["k"]},
    ]
    executor = make_executor(
        Config.model_validate(
            {
                "name": "unsized",
                "database_setup": _unsized_setup(clickhouse_service),
                "database_accessor": accessor,
                "defaults": {"table": table, "filters": DATE_FILTER, "aggregate_at_source": True},
                "check_bundles": [{"name": "bundle", "checks": [{**check, "upper_threshold": 9} for check in checks]}],
            },
        ),
    )
    assert executor.find_missing_columns() == []
    results = executor.run()

    assert not executor.check_errored, executor.result_dicts
    assert [result["VALUE"] for result in results] == pytest.approx([0.25, 0.5, 0.75, 0.25, 1, 0.75, 1.5, 0, 1, 4])
    # Koality's aggregates of columns are computed on the scan, expressions on fetched rows
    computed = [check.aggregate_table is not None for check in executor.checks]
    at_source = (True, True, True, False, False, False, True, True, True, False)
    assert computed == [bool(accessor) and is_computed for is_computed in at_source]


@pytest.mark.services
def test_a_two_table_check_s_side_at_clickhouse_has_duckdb_s_value(
    clickhouse_service: Service,
    make_executor: Callable[[Config], CheckExecutor],
) -> None:
    """A side's own aggregate too: on its rows fetched from ClickHouse unless DuckDB computes it right on the scan.

    https://github.com/ottogroup/koality/issues/580
    """
    tables = {"left_table": "unsized", "right_table": "unsized", "right_accessor": "src"}
    aggregates = {
        "missing": "COUNT_IF(s IS NULL)",
        "in_set": "SUM(CASE WHEN s IN ('a', 'b') THEN 1 ELSE 0 END)",
        "total": "SUM(x * k)",
    }
    checks = [
        {"check_type": "ReconciliationCheck", "name": name, "aggregate": aggregate, "difference": "absolute"}
        for name, aggregate in aggregates.items()
    ] + [{"check_type": "RowDiffCheck", "join_columns": ["k"], "compare_columns": ["s", "x"], "count_missing": True}]
    executor = make_executor(
        Config.model_validate(
            {
                "name": "unsized-sides",
                "database_setup": _unsized_setup(clickhouse_service),
                "database_accessor": "loc",
                "defaults": {"filters": DATE_FILTER},
                "check_bundles": [
                    {
                        "name": "bundle",
                        "checks": [{**check, **tables, "lower_threshold": 0, "upper_threshold": 0} for check in checks],
                    },
                ],
            },
        ),
    )
    executor.run()

    assert not executor.check_errored, executor.result_dicts
    assert [result["VALUE"] for result in executor.result_dicts] == [0, 0, 0, 0]
    assert [fetches_remote_rows(check, "right", executor.backend_of("src")) for check in executor.checks] == [
        True,
        True,
        False,
        False,
    ]


# Text a case-insensitive collation (SQL Server's, MySQL's and MariaDB's defaults) compares otherwise than DuckDB
COLLATION_ROWS = "('2024-01-10', 'ok', 'a'), ('2024-01-10', 'OK', 'A'), ('2024-01-10', 'ok ', 'b')"
# DuckDB's values: one row with s = 'ok', two with s LIKE 'o%', three distinct s, one v of three in the set
COLLATION_VALUES = {
    "row_count": 1.0,
    "s_count": 2.0,
    "s_duplicates": 0.0,
    "s_distinct_ratio": 1.0,
    "s_distinct_count": 3.0,
    "v_values_in_set_ratio": 1 / 3,
    # Only 'A' is from 'A' to 'M' in DuckDB's byte order
    "v_range_ratio": 1 / 3,
}


def _collation_values(setup: str, make_executor: Callable[[Config], CheckExecutor], *, at_source: bool) -> dict:
    """Return the values of checks on the table `coll` (`COLLATION_ROWS`), with aggregate_at_source or without."""
    text_filter = {**DATE_FILTER, "s": {"column": "s", "value": "ok"}}
    like_filter = {**DATE_FILTER, "s": {"column": "s", "operator": "LIKE", "value": "o%"}}
    checks = [
        {"check_type": "CountCheck", "check_column": "*", "filters": text_filter},
        {"check_type": "CountCheck", "check_column": "s", "filters": like_filter},
        {"check_type": "DuplicateCheck", "check_column": "s"},
        {"check_type": "DistinctRatioCheck", "check_column": "s"},
        {"check_type": "CountCheck", "check_column": "s", "distinct": True},
        {"check_type": "ValueSetCheck", "check_column": "v", "value_set": ["a"], "direction": "values_in_set"},
        {"check_type": "RangeRatioCheck", "check_column": "v", "min_value": "A", "max_value": "M"},
    ]
    config = Config.model_validate(
        {
            "name": "collation",
            "database_setup": setup,
            "database_accessor": "src",
            "defaults": {"table": "coll", "filters": DATE_FILTER, "aggregate_at_source": at_source},
            "check_bundles": [{"name": "bundle", "checks": [{**check, "lower_threshold": 0} for check in checks]}],
        },
    )
    executor = make_executor(config)
    executor.run()
    assert not executor.check_errored, executor.result_dicts
    return {result["METRIC_NAME"]: result["VALUE"] for result in executor.result_dicts}


@pytest.mark.services
@pytest.mark.parametrize("service", ["mysql_service", "mariadb_service", "sqlserver_service"])
def test_values_at_a_case_insensitive_source_are_duckdb_s(
    service: str,
    request: pytest.FixtureRequest,
    make_executor: Callable[[Config], CheckExecutor],
) -> None:
    """With aggregate_at_source, a source's collation doesn't change a value.

    https://github.com/ottogroup/koality/issues/476
    """
    setup = request.getfixturevalue(service).database_setup
    conn = _connect(setup)
    try:
        if service == "sqlserver_service":
            for statement in (
                "DROP TABLE IF EXISTS dbo.coll",
                "CREATE TABLE dbo.coll (d DATE, s NVARCHAR(10), v VARCHAR(10))",
                f"INSERT INTO dbo.coll VALUES {COLLATION_ROWS}",  # noqa: S608
            ):
                conn.execute("SELECT mssql_exec('src', ?)", [statement]).fetchall()
        else:
            for statement in (
                "DROP TABLE IF EXISTS coll",
                "CREATE TABLE coll (d DATE, s VARCHAR(10), v VARCHAR(10))",
                f"INSERT INTO coll VALUES {COLLATION_ROWS}",  # noqa: S608
            ):
                conn.execute(f"CALL mysql_execute('src', {sql_literal(statement)})")
    finally:
        conn.close()

    fetched = _collation_values(setup, make_executor, at_source=False)
    at_source = _collation_values(setup, make_executor, at_source=True)

    assert fetched == pytest.approx(COLLATION_VALUES)
    assert at_source == pytest.approx(COLLATION_VALUES)


@pytest.mark.services
@pytest.mark.parametrize("accessor", ["src", ""])
@pytest.mark.parametrize("service", ["mysql_service", "mariadb_service", "sqlserver_service"])
def test_more_than_a_thousand_identifier_values_are_fetched_and_staged(
    service: str,
    accessor: str,
    request: pytest.FixtureRequest,
    make_executor: Callable[[Config], CheckExecutor],
) -> None:
    """In `IN` lists of at most 1,000 values, also into a copy of the table without an accessor.

    https://github.com/ottogroup/koality/issues/894, https://github.com/ottogroup/koality/issues/891
    """
    setup = request.getfixturevalue(service).database_setup
    rows = ", ".join(f"('2024-01-10', 'S{i}')" for i in range(1200))
    conn = _connect(setup)
    try:
        if service == "sqlserver_service":
            conn.execute("SELECT mssql_exec('src', ?)", ["DROP TABLE IF EXISTS dbo.many"]).fetchall()
            conn.execute(
                "SELECT mssql_exec('src', ?)",
                ["CREATE TABLE dbo.many (d DATE, shop NVARCHAR(10))"],
            ).fetchall()
            # SQL Server inserts at most 1,000 rows of VALUES at once
            for start in range(0, 1200, 600):
                values = ", ".join(f"('2024-01-10', 'S{i}')" for i in range(start, start + 600))
                statement = f"INSERT INTO dbo.many VALUES {values}"  # noqa: S608
                conn.execute("SELECT mssql_exec('src', ?)", [statement]).fetchall()
        else:
            for statement in (
                "DROP TABLE IF EXISTS many",
                "CREATE TABLE many (d DATE, shop VARCHAR(10))",
                f"INSERT INTO many VALUES {rows}",  # noqa: S608
            ):
                conn.execute(f"CALL mysql_execute('src', {sql_literal(statement)})")
    finally:
        conn.close()
    shops = {"shop": {"column": "shop", "value": [f"S{i}" for i in range(1200)], "type": "identifier", "each": True}}
    config = Config.model_validate(
        {
            "name": "many",
            "database_setup": setup,
            "database_accessor": accessor,
            "defaults": {
                "table": "many" if accessor else "src.many",
                "filters": {**DATE_FILTER, **shops},
                "aggregate_at_source": True,
            },
            "check_bundles": [
                {"name": "b", "checks": [{"check_type": "CountCheck", "check_column": "shop", "lower_threshold": 1}]},
            ],
        },
    )
    executor = make_executor(config)

    results = executor.run()

    assert not executor.check_errored, executor.result_dicts
    assert [result["VALUE"] for result in results] == [1] * 1200


@pytest.mark.services
def test_a_source_query_s_text_filter_at_sql_server_is_duckdb_s(
    sqlserver_service: Service,
    make_executor: Callable[[Config], CheckExecutor],
) -> None:
    """A FreshnessCheck's and a DateGapCheck's text filter selects the rows DuckDB does, not SQL Server's collation.

    It matches 'ok', 'OK' and 'ok ' alike (https://github.com/ottogroup/koality/issues/506).
    """
    setup = sqlserver_service.database_setup
    conn = _connect(setup)
    try:
        for statement in (
            "DROP TABLE IF EXISTS dbo.fresh",
            "CREATE TABLE dbo.fresh (d DATE, shop NVARCHAR(10), ts DATETIME2)",
            (
                "INSERT INTO dbo.fresh VALUES ('2024-01-09', N'ok', '2024-01-09 10:00'), "
                "('2024-01-10', N'OK', '2024-01-10 10:00'), ('2024-01-10', N'ok ', '2024-01-10 11:00')"
            ),
        ):
            conn.execute("SELECT mssql_exec('src', ?)", [statement]).fetchall()
    finally:
        conn.close()
    shop = {"shop": {"column": "shop", "value": "ok", "type": "identifier"}}
    config = Config.model_validate(
        {
            "name": "collation",
            "database_setup": setup,
            "database_accessor": "src",
            "defaults": {"table": "fresh", "filters": {**DATE_FILTER, **shop}},
            "check_bundles": [
                {
                    "name": "bundle",
                    "checks": [
                        {"check_type": "FreshnessCheck", "check_column": "ts", "unit": "hours", "upper_threshold": 48},
                        {"check_type": "DateGapCheck", "window_days": 2, "upper_threshold": 2},
                    ],
                },
            ],
        },
    )
    executor = make_executor(config)

    executor.run()

    assert not executor.check_errored, executor.result_dicts
    # 'ok' on 2024-01-09 10:00 only: 38 hours before the end of 2024-01-10, which has no row of it
    assert [(result["METRIC_NAME"], result["VALUE"]) for result in executor.result_dicts] == [
        ("ts_freshness_hours", 38.0),
        ("d_gap_days", 1.0),
    ]


@pytest.mark.services
def test_values_at_a_postgres_column_of_a_nondeterministic_collation_are_duckdb_s(
    postgres_service: Service,
    make_executor: Callable[[Config], CheckExecutor],
) -> None:
    """A case-insensitive ICU collation on a column doesn't change koality's values, also with aggregate_at_source.

    The extension pushes a plain query (e.g. `SELECT COUNT(*) ... WHERE s = 'ok'`) to Postgres as a whole, which then
    follows the collation; koality's queries, which it stages into its own catalog, it doesn't (DuckDB 2.0's
    extension): this pins that (https://github.com/ottogroup/koality/issues/508).
    """
    setup = postgres_service.database_setup
    statements = (
        "CREATE COLLATION IF NOT EXISTS koality_ci (provider = icu, locale = 'und-u-ks-level2', deterministic = false)",
        "DROP TABLE IF EXISTS coll",
        "CREATE TABLE coll (d DATE, s TEXT COLLATE koality_ci, ts TIMESTAMP)",
        (
            "INSERT INTO coll VALUES ('2024-01-10', 'ok', '2024-01-10 10:00'), "
            "('2024-01-10', 'OK', '2024-01-10 11:00'), ('2024-01-09', 'ok', '2024-01-09 10:00')"
        ),
    )
    conn = _connect(setup)
    try:
        for statement in statements:
            conn.execute(f"CALL postgres_execute('src', {sql_literal(statement)})")
    finally:
        conn.close()
    text_filter = {**DATE_FILTER, "s": {"column": "s", "value": "ok"}}
    checks = [
        {"check_type": "CountCheck", "check_column": "*", "filters": text_filter},
        {"check_type": "CountCheck", "check_column": "s", "distinct": True},
        {"check_type": "FreshnessCheck", "check_column": "ts", "unit": "hours", "filters": text_filter},
    ]
    try:
        for at_source in (False, True):
            config = Config.model_validate(
                {
                    "name": "collation",
                    "database_setup": setup,
                    "database_accessor": "src",
                    "defaults": {"table": "coll", "filters": DATE_FILTER, "aggregate_at_source": at_source},
                    "check_bundles": [{"name": "b", "checks": [{**check, "lower_threshold": 0} for check in checks]}],
                },
            )
            executor = make_executor(config)
            executor.run()

            assert not executor.check_errored, executor.result_dicts
            # The day's 'ok' (not 'OK'), its 2 distinct values, and 'ok' at 2024-01-10 10:00, 14 hours before its end
            assert {result["METRIC_NAME"]: result["VALUE"] for result in executor.result_dicts} == {
                "row_count": 1.0,
                "s_distinct_count": 2.0,
                "ts_freshness_hours": 14.0,
            }
    finally:
        conn = _connect(setup)
        try:
            conn.execute("CALL postgres_execute('src', 'DROP TABLE IF EXISTS coll')")
        finally:
            conn.close()


@pytest.mark.services
@pytest.mark.parametrize("at_source", [False, True])
def test_a_text_filter_selecting_fewer_rows_at_a_postgres_collation_selects_duckdb_s(
    at_source: bool,  # noqa: FBT001
    postgres_service: Service,
    make_executor: Callable[[Config], CheckExecutor],
) -> None:
    """A `!=`, `NOT IN`, `NOT LIKE` or range text filter on a case-insensitive collation's column selects DuckDB's rows.

    A plain query that the extension sends to Postgres as a whole follows the collation (`SELECT s ... WHERE s != 'ok'`
    drops 'OK'), but a filter it pushes into its scan doesn't, nor do koality's queries, which it stages into its own
    catalog (DuckDB 2.0's extension): this pins that (https://github.com/ottogroup/koality/issues/529).
    """
    setup = postgres_service.database_setup
    statements = (
        "CREATE COLLATION IF NOT EXISTS koality_ci (provider = icu, locale = 'und-u-ks-level2', deterministic = false)",
        "DROP TABLE IF EXISTS coll_fewer",
        "CREATE TABLE coll_fewer (d DATE, s TEXT COLLATE koality_ci, ts TIMESTAMP)",
        (
            "INSERT INTO coll_fewer VALUES ('2024-01-10', 'ok', '2024-01-10 10:00'), "
            "('2024-01-10', 'OK', '2024-01-10 11:00'), ('2024-01-10', 'Ok', '2024-01-10 12:00'), "
            "('2024-01-10', 'Z', '2024-01-10 08:00'), ('2024-01-10', 'a', '2024-01-10 09:00'), "
            "('2024-01-09', 'OK', '2024-01-09 10:00')"
        ),
    )
    conn = _connect(setup)
    try:
        for statement in statements:
            conn.execute(f"CALL postgres_execute('src', {sql_literal(statement)})")
    finally:
        conn.close()
    filters = {
        "not_equal": {"column": "s", "operator": "!=", "value": "ok"},
        "not_in": {"column": "s", "operator": "NOT IN", "value": ["ok", "x"]},
        "not_like": {"column": "s", "operator": "NOT LIKE", "value": "o%"},
        "below": {"column": "s", "operator": "<", "value": "a"},
    }
    checks = [
        {"check_type": "CountCheck", "check_column": "*", "metric_name": name, "filters": {name: f}}
        for name, f in filters.items()
    ]
    not_ok = {"not_equal": filters["not_equal"]}
    checks += [
        {"check_type": "FreshnessCheck", "check_column": "ts", "unit": "hours", "filters": not_ok},
        {"check_type": "DateGapCheck", "window_days": 2, "filters": not_ok},
    ]
    config = Config.model_validate(
        {
            "name": "collation-fewer",
            "database_setup": setup,
            "database_accessor": "src",
            "defaults": {"table": "coll_fewer", "filters": DATE_FILTER, "aggregate_at_source": at_source},
            "check_bundles": [{"name": "b", "checks": [{**check, "lower_threshold": 0} for check in checks]}],
        },
    )
    try:
        executor = make_executor(config)
        executor.run()
    finally:
        conn = _connect(setup)
        try:
            conn.execute("CALL postgres_execute('src', 'DROP TABLE IF EXISTS coll_fewer')")
        finally:
            conn.close()

    assert not executor.check_errored, executor.result_dicts
    # DuckDB's: all but 'ok' aren't 'ok'; 'OK', 'Ok', 'Z' and 'a' don't start with 'o'; 'OK', 'Ok' and 'Z' are below
    # 'a' in its byte order; the latest of the rows other than 'ok' is 'Ok' at 12:00, 12 hours before the day's end;
    # 'OK' on 2024-01-09 leaves no gap
    assert {result["METRIC_NAME"]: result["VALUE"] for result in executor.result_dicts} == {
        "not_equal": 4.0,
        "not_in": 4.0,
        "not_like": 4.0,
        "below": 3.0,
        "ts_freshness_hours": 12.0,
        "d_gap_days": 0.0,
    }


@pytest.mark.services
@pytest.mark.parametrize("at_source", [False, True])
def test_a_text_filter_selecting_fewer_rows_at_sql_server_selects_duckdb_s(
    at_source: bool,  # noqa: FBT001
    sqlserver_service: Service,
    make_executor: Callable[[Config], CheckExecutor],
) -> None:
    """A text filter that SQL Server's collation applies to fewer rows than DuckDB still selects DuckDB's rows.

    A negation or a range: `!=`, `NOT IN` and `NOT LIKE` drop 'OK' and 'ok ' there, and `<` 'a' drops 'Z' and 'OK'
    (https://github.com/ottogroup/koality/issues/526). A LIKE's `[b]`, a character class in T-SQL, matches '[b]' as in
    DuckDB: the extension sends a prefix (as DuckDB rewrites `'a[b]%'`), suffix or infix match without the class, and
    another LIKE (e.g. with `_`) not at all. A range with a date (not text) is sent.
    """
    setup = sqlserver_service.database_setup
    conn = _connect(setup)
    try:
        for statement in (
            "DROP TABLE IF EXISTS dbo.coll_fewer",
            "CREATE TABLE dbo.coll_fewer (d DATE, s NVARCHAR(10), ts DATETIME2)",
            (
                "INSERT INTO dbo.coll_fewer VALUES ('2024-01-10', N'ok', '2024-01-10 10:00'), "
                "('2024-01-10', N'OK', '2024-01-10 11:00'), ('2024-01-10', N'ok ', '2024-01-10 12:00'), "
                "('2024-01-10', N'Z', '2024-01-10 08:00'), ('2024-01-10', N'a', '2024-01-10 09:00'), "
                "('2024-01-10', N'a[b]', '2024-01-10 07:00'), ('2024-01-09', N'OK', '2024-01-09 10:00')"
            ),
        ):
            conn.execute("SELECT mssql_exec('src', ?)", [statement]).fetchall()
    finally:
        conn.close()
    filters = {
        "not_equal": {"column": "s", "operator": "!=", "value": "ok"},
        "not_in": {"column": "s", "operator": "NOT IN", "value": ["ok", "x"]},
        "not_like": {"column": "s", "operator": "NOT LIKE", "value": "o%"},
        "below": {"column": "s", "operator": "<", "value": "a"},
        "like_bracket": {"column": "s", "operator": "LIKE", "value": "a[b]%"},
        "like_bracket_suffix": {"column": "s", "operator": "LIKE", "value": "%[b]"},
        "like_bracket_infix": {"column": "s", "operator": "LIKE", "value": "%[b]%"},
        # A date, not text, which SQL Server compares the DATETIME2 column with (sent: see the unit tests)
        "from_day": {"column": "ts", "operator": ">=", "value": dt.date(2024, 1, 10)},
    }
    checks = [
        {"check_type": "CountCheck", "check_column": "*", "metric_name": name, "filters": {name: f}}
        for name, f in filters.items()
    ]
    not_ok = {"not_equal": filters["not_equal"]}
    checks += [
        {"check_type": "FreshnessCheck", "check_column": "ts", "unit": "hours", "filters": not_ok},
        {"check_type": "DateGapCheck", "window_days": 2, "filters": not_ok},
    ]
    executor = make_executor(
        Config.model_validate(
            {
                "name": "collation-fewer",
                "database_setup": setup,
                "database_accessor": "src",
                "defaults": {"table": "coll_fewer", "filters": DATE_FILTER, "aggregate_at_source": at_source},
                "check_bundles": [
                    {"name": "bundle", "checks": [{**check, "lower_threshold": 0} for check in checks]},
                ],
            },
        ),
    )
    executor.run()

    assert not executor.check_errored, executor.result_dicts
    # DuckDB's: all but 'ok' aren't 'ok'; 'OK', 'Z', 'a' and 'a[b]' don't start with 'o'; 'OK' and 'Z' are below 'a'
    # in its byte order; only 'a[b]' starts with, ends with or has '[b]'; the day's 6 rows are from 2024-01-10 on; the
    # latest of the rows other than 'ok' is 'ok ' at 12:00, 12 hours before the day's end; 'OK' on 2024-01-09 leaves
    # no gap
    assert {result["METRIC_NAME"]: result["VALUE"] for result in executor.result_dicts} == {
        "not_equal": 5.0,
        "not_in": 5.0,
        "not_like": 4.0,
        "below": 2.0,
        "like_bracket": 1.0,
        "like_bracket_suffix": 1.0,
        "like_bracket_infix": 1.0,
        "from_day": 6.0,
        "ts_freshness_hours": 12.0,
        "d_gap_days": 0.0,
    }


# Rows of SQL Server and DuckDB with text its collation and its LIKE's character classes read otherwise
COLLATED_ROWS = ("ok", "OK", "ok ", "x", "a[x]b", "axb", "a[x]", "ab", "a_b", "[a-z]1", "x[^a]")
# LIKE patterns with brackets, a character class in T-SQL (https://github.com/ottogroup/koality/issues/730)
BRACKET_PATTERNS = ("%[x]%", "a[x]%", "%[x]", "a[x]_", "a[x]%b", "[a-z]%", "%[^a]%", "_[x]%")


@pytest.mark.services
@pytest.mark.parametrize("at_source", [False, True])
def test_a_table_qualified_into_sql_server_and_a_bracket_pattern_select_duckdb_s_rows(
    at_source: bool,  # noqa: FBT001
    sqlserver_service: Service,
    make_executor: Callable[[Config], CheckExecutor],
) -> None:
    """Not by SQL Server's collation, also of a table qualified into it from a DuckDB accessor, nor its LIKE's classes.

    https://github.com/ottogroup/koality/issues/715, https://github.com/ottogroup/koality/issues/730
    """
    setup = sqlserver_service.database_setup
    rows = ", ".join(f"('2024-01-10', N{sql_literal(text)})" for text in COLLATED_ROWS)
    conn = _connect(setup)
    try:
        for statement in (
            "DROP TABLE IF EXISTS dbo.collated",
            "CREATE TABLE dbo.collated (d DATE, s NVARCHAR(10))",
            f"INSERT INTO dbo.collated VALUES {rows}",  # noqa: S608
        ):
            conn.execute("SELECT mssql_exec('src', ?)", [statement]).fetchall()
    finally:
        conn.close()
    filters = {
        "not_equal": {"column": "s", "operator": "!=", "value": "ok"},
        "equal": {"column": "s", "value": "ok"},
        **{
            f"like_{index}": {"column": "s", "operator": "LIKE", "value": p} for index, p in enumerate(BRACKET_PATTERNS)
        },
    }
    checks = [
        {"check_type": "CountCheck", "check_column": "*", "metric_name": name, "filters": {name: f}}
        for name, f in filters.items()
    ]
    checks.append({"check_type": "DistinctRatioCheck", "check_column": "s", "metric_name": "distinct"})
    local = "ATTACH ':memory:' AS loc"
    results = {}
    for accessor, table in (("src", "collated"), ("loc", "src.dbo.collated")):
        config = Config.model_validate(
            {
                "name": "collated",
                "database_setup": f"{setup}; {local}",
                "database_accessor": accessor,
                "defaults": {"table": table, "filters": DATE_FILTER, "aggregate_at_source": at_source},
                "check_bundles": [{"name": "b", "checks": [{**check, "lower_threshold": 0} for check in checks]}],
            },
        )
        executor = make_executor(config)
        executor.run()
        assert not executor.check_errored, executor.result_dicts
        results[accessor] = {result["METRIC_NAME"]: result["VALUE"] for result in executor.result_dicts}

    duckdb_rows = duckdb.connect().execute("CREATE TABLE t (s VARCHAR)")
    duckdb_rows.executemany("INSERT INTO t VALUES (?)", [[text] for text in COLLATED_ROWS])
    expected = {
        name: float(
            duckdb_rows.execute(
                f"SELECT COUNT(*) FROM t WHERE s {f.get('operator', '=')} {sql_literal(f['value'])}",  # noqa: S608
            ).fetchall()[0][0],
        )
        for name, f in filters.items()
    }
    expected["distinct"] = float(len(set(COLLATED_ROWS))) / len(COLLATED_ROWS)
    assert results == {"src": expected, "loc": expected}


# The same rows in SQL Server and in DuckDB: k, s, amount
DIFF_ROWS = "(1, 'ok', 10.0), (2, 'OK', 20.0), (3, 'ok ', 30.0), (4, 'x', 40.0)"


@pytest.mark.services
def test_a_two_table_check_s_side_at_sql_server_selects_duckdb_s_rows(
    sqlserver_service: Service,
    make_executor: Callable[[Config], CheckExecutor],
) -> None:
    """A side in SQL Server (`right_accessor`) selects the rows DuckDB does, not those of SQL Server's collation.

    https://github.com/ottogroup/koality/issues/528
    """
    setup = sqlserver_service.database_setup
    conn = _connect(setup)
    try:
        for statement in (
            "DROP TABLE IF EXISTS dbo.diff",
            "CREATE TABLE dbo.diff (d DATE, k INT, s NVARCHAR(10), amount FLOAT)",
            f"INSERT INTO dbo.diff SELECT '2024-01-10', * FROM (VALUES {DIFF_ROWS}) v(k, s, amount)",  # noqa: S608
        ):
            conn.execute("SELECT mssql_exec('src', ?)", [statement]).fetchall()
    finally:
        conn.close()
    rows = f"SELECT DATE '2024-01-10' AS d, * FROM (VALUES {DIFF_ROWS}) v(k, s, amount)"  # noqa: S608
    local = f"ATTACH ':memory:' AS loc; CREATE TABLE loc.diff AS {rows}"
    ok = {**DATE_FILTER, "s": {"column": "s", "value": "ok"}}
    not_ok = {**DATE_FILTER, "s": {"column": "s", "operator": "!=", "value": "ok"}}
    tables = {"left_table": "diff", "right_table": "diff", "right_accessor": "src"}
    row_diff = {"check_type": "RowDiffCheck", "join_columns": ["k"], "compare_columns": ["amount"]}
    reconciliation = {"check_type": "ReconciliationCheck", "difference": "absolute"}
    checks = [
        {**row_diff, "metric_name": "diff_ok", "count_missing": True, "filters": ok},
        {**row_diff, "metric_name": "diff_not_ok", "count_missing": True, "filters": not_ok},
        {**reconciliation, "name": "count_ok", "aggregate": "COUNT(*)", "filters": ok},
        {**reconciliation, "name": "count_not_ok", "aggregate": "COUNT(*)", "filters": not_ok},
        {
            **reconciliation,
            "name": "sum_ok",
            "aggregate": "SUM({column:amount})",
            # Qualified with its table's name, as at SQL Server
            "aggregate_right": "SUM(diff.amount)",
            "columns_right": ["amount"],
            "filters": ok,
        },
    ]
    executor = make_executor(
        Config.model_validate(
            {
                "name": "remote-collation",
                "database_setup": f"{setup}; {local}",
                "database_accessor": "loc",
                "defaults": {},
                "check_bundles": [
                    {"name": "bundle", "checks": [{**check, **tables, "upper_threshold": 0} for check in checks]},
                ],
            },
        ),
    )
    executor.run()

    assert not executor.check_errored, executor.result_dicts
    assert all(check.remote_staged.keys() == {"right"} for check in executor.checks)
    # Both sides select 'ok' (1), or 'OK', 'ok ' and 'x' (2, 3, 4), in DuckDB as in SQL Server
    assert {result["METRIC_NAME"]: result["VALUE"] for result in executor.result_dicts} == {
        "diff_ok": 0.0,
        "diff_not_ok": 0.0,
        "count_ok": 0.0,
        "count_not_ok": 0.0,
        "sum_ok": 0.0,
    }


@pytest.mark.services
@pytest.mark.parametrize("filters", [DATE_FILTER, {}], ids=["date filter", "no filter"])
def test_a_text_aggregate_of_a_side_at_sql_server_is_duckdb_s(
    filters: dict[str, dict[str, str]],
    sqlserver_service: Service,
    make_executor: Callable[[Config], CheckExecutor],
) -> None:
    """A side's aggregate that compares or counts distinct text gives DuckDB's value, also without a text filter.

    Its query is staged into DuckDB's own catalog, which the extension doesn't send to SQL Server as a whole: only the
    filters reach SQL Server (https://github.com/ottogroup/koality/issues/531).
    """
    setup = sqlserver_service.database_setup
    conn = _connect(setup)
    try:
        for statement in (
            "DROP TABLE IF EXISTS dbo.diff",
            "CREATE TABLE dbo.diff (d DATE, k INT, s NVARCHAR(10), amount FLOAT)",
            f"INSERT INTO dbo.diff SELECT '2024-01-10', * FROM (VALUES {DIFF_ROWS}) v(k, s, amount)",  # noqa: S608
        ):
            conn.execute("SELECT mssql_exec('src', ?)", [statement]).fetchall()
    finally:
        conn.close()
    rows = f"SELECT DATE '2024-01-10' AS d, * FROM (VALUES {DIFF_ROWS}) v(k, s, amount)"  # noqa: S608
    aggregates = {
        "distinct_s": "COUNT(DISTINCT s)",
        "ok_s": "COUNT_IF(s = 'ok')",
        "below_a": "SUM(CASE WHEN s < 'a' THEN 1 ELSE 0 END)",
    }
    checks = [
        {
            "check_type": "ReconciliationCheck",
            "left_table": "diff",
            "right_table": "diff",
            "right_accessor": "src",
            "name": name,
            "aggregate": aggregate,
            "difference": "absolute",
            "filters": filters,
            "lower_threshold": 0,
            "upper_threshold": 0,
        }
        for name, aggregate in aggregates.items()
    ]
    executor = make_executor(
        Config.model_validate(
            {
                "name": "remote-text-aggregates",
                "database_setup": f"{setup}; ATTACH ':memory:' AS loc; CREATE TABLE loc.diff AS {rows}",
                "database_accessor": "loc",
                "defaults": {},
                "check_bundles": [{"name": "bundle", "checks": checks}],
            },
        ),
    )
    executor.run()

    assert not executor.check_errored, executor.result_dicts
    assert all(check.remote_staged.keys() == {"right"} for check in executor.checks)
    # DuckDB's, on both sides: 4 distinct values ('ok', 'OK', 'ok ', 'x'), 1 'ok' and 'OK' below 'a'; by SQL Server's
    # collation they'd be 2, 3 and 0
    assert {result["METRIC_NAME"]: result["VALUE"] for result in executor.result_dicts} == dict.fromkeys(
        aggregates,
        0.0,
    )


@pytest.mark.services
@pytest.mark.parametrize("pushdown", [True, False], ids=["remote pushdown", "no remote pushdown"])
def test_a_text_aggregate_of_a_side_at_mysql_is_duckdb_s(
    mysql_service: Service,
    make_executor: Callable[[Config], CheckExecutor],
    *,
    pushdown: bool,
) -> None:
    """A side's aggregate that compares or counts distinct text gives DuckDB's value, not that of MySQL's collation.

    MySQL's default `utf8mb4_0900_ai_ci` takes 'ok', 'OK' and 'Ok' as one value; the side's query is staged into
    DuckDB's own catalog, which computes it on the extension's scan, with or without its remote pushdown
    (https://github.com/ottogroup/koality/issues/966).
    """
    setup = mysql_service.database_setup
    rows = "('2024-01-10', 'ok', 1), ('2024-01-10', 'OK', 2), ('2024-01-10', 'Ok', 3), ('2024-01-10', 'no', 4)"
    conn = _connect(setup)
    try:
        conn.execute("CALL mysql_execute('src', 'DROP TABLE IF EXISTS tickets')")
        conn.execute("CALL mysql_execute('src', 'CREATE TABLE tickets (d DATE, status VARCHAR(10), amount INT)')")
        conn.execute("CALL mysql_execute('src', ?)", [f"INSERT INTO tickets VALUES {rows}"])  # noqa: S608
        # MySQL's own collation counts them as 2 distinct values
        assert conn.execute(
            "SELECT * FROM mysql_query('src', 'SELECT COUNT(DISTINCT status) FROM tickets')",
        ).fetchall() == [(2,)]
    finally:
        conn.close()
    local = (
        "ATTACH ':memory:' AS loc; CREATE TABLE loc.tickets AS "  # noqa: S608
        f"SELECT d::DATE AS d, status, amount FROM (VALUES {rows}) v(d, status, amount)"
    )
    aggregates = {
        "distinct_status": "COUNT(DISTINCT status)",
        "ok_status": "COUNT_IF(status = 'ok')",
        "below_a": "SUM(CASE WHEN status < 'a' THEN 1 ELSE 0 END)",
    }
    checks = [
        {
            "check_type": "ReconciliationCheck",
            "left_table": "tickets",
            "right_table": "tickets",
            "right_accessor": "src",
            "name": name,
            "aggregate": aggregate,
            "difference": "absolute",
            "lower_threshold": 0,
            "upper_threshold": 0,
        }
        for name, aggregate in aggregates.items()
    ]
    option = f"SET mysql_enable_remote_pushdown = {str(pushdown).lower()}"
    executor = make_executor(
        Config.model_validate(
            {
                "name": "remote-text-aggregates",
                "database_setup": f"{setup}; {option}; {local}",
                "database_accessor": "loc",
                "defaults": {},
                "check_bundles": [{"name": "bundle", "checks": checks}],
            },
        ),
    )
    executor.run()

    assert not executor.check_errored, executor.result_dicts
    assert all(check.remote_staged.keys() == {"right"} for check in executor.checks)
    # DuckDB's on both sides: 4 distinct values, 1 'ok', 2 below 'a'; by MySQL's collation 2, 3 and 0
    assert {result["METRIC_NAME"]: result["VALUE"] for result in executor.result_dicts} == dict.fromkeys(
        aggregates,
        0.0,
    )


@pytest.mark.services
def test_sql_server_s_own_text_types_are_text(
    sqlserver_service: Service,
    make_executor: Callable[[Config], CheckExecutor],
) -> None:
    """VARCHAR(n) as the extension types it by default, MSSQL_VARCHAR(n), is text to a FreshnessCheck and to init.

    https://github.com/ottogroup/koality/issues/477
    """
    from koality.init import propose_config  # noqa: PLC0415

    native = sqlserver_service.database_setup
    conn = _connect(native)
    try:
        for statement in (
            "DROP TABLE IF EXISTS dbo.texts",
            "CREATE TABLE dbo.texts (d DATE, status NVARCHAR(10), ts VARCHAR(30), done NVARCHAR(30))",
            (
                "INSERT INTO dbo.texts VALUES "
                "('2024-01-10', N'ok', '2024-01-10 10:00:00', N'2024-01-10 12:00:00+01:00'), "
                "('2024-01-10', N'cancelled', '2024-01-10 11:00:00+01:00', N'2024-01-10 11:30:00+01:00')"
            ),
        ):
            conn.execute("SELECT mssql_exec('src', ?)", [statement]).fetchall()
    finally:
        conn.close()
    conn = _connect(native)
    try:
        types = conn.execute("SELECT typeof(status), typeof(ts), typeof(done) FROM src.texts LIMIT 1").fetchall()
        config, _ = propose_config(conn, table="texts", database_setup=native, database_accessor="src")
    finally:
        conn.close()
    checks = [
        {"check_type": "FreshnessCheck", "check_column": "ts", "unit": "hours", "upper_threshold": 24},
        {
            "check_type": "LagCheck",
            "start_column": "ts",
            "end_column": "done",
            "quantile": 0.5,
            "unit": "minutes",
            "upper_threshold": 60,
        },
    ]
    executor = make_executor(
        Config.model_validate(
            {
                "name": "native-text",
                "database_setup": native,
                "database_accessor": "src",
                "defaults": {"table": "texts", "filters": DATE_FILTER},
                "check_bundles": [{"name": "bundle", "checks": checks}],
            },
        ),
    )
    executor.run()

    assert types == [("MSSQL_NVARCHAR(10)", "MSSQL_VARCHAR(30)", "MSSQL_NVARCHAR(30)")]
    assert not executor.check_errored, executor.result_dicts
    # The latest is 10:00 UTC (11:00+01:00), 14 hours before the day's end; the lags 60 and 30 minutes, by offsets
    assert [result["VALUE"] for result in executor.result_dicts] == [14.0, 45.0]
    proposed = config["check_bundles"][0]["checks"]
    value_sets = {
        check["check_column"]: check["value_set"] for check in proposed if check["check_type"] == "ValueSetCheck"
    }
    assert value_sets["status"] == ["cancelled", "ok"]


@pytest.mark.services
@pytest.mark.parametrize("service", ["mysql_service", "mariadb_service"])
# The connection's time zone, the server's by default: +01:00 stands in for a server in e.g. Europe/Berlin
@pytest.mark.parametrize(("time_zone", "hours"), [("+01:00", 12.0), ("UTC", 13.0), ("+00:00", 13.0)])
def test_a_mysql_timestamp_is_read_in_the_connection_s_time_zone(
    service: str,
    time_zone: str,
    hours: float,
    request: pytest.FixtureRequest,
    make_executor: Callable[[Config], CheckExecutor],
) -> None:
    """A TIMESTAMP is read as the connection's local time: in UTC with mysql_session_time_zone = 'UTC'.

    https://github.com/ottogroup/koality/issues/485
    """
    setup = request.getfixturevalue(service).database_setup
    conn = _connect(setup)
    try:
        for statement in (
            "DROP TABLE IF EXISTS stamps",
            "CREATE TABLE stamps (d DATE, ts TIMESTAMP)",
            # 11:00 UTC, whatever the connection's time zone
            "INSERT INTO stamps VALUES ('2024-01-10', FROM_UNIXTIME(1704884400))",
        ):
            conn.execute(f"CALL mysql_execute('src', {sql_literal(statement)})")
    finally:
        conn.close()
    zoned = setup.replace("ATTACH", f"SET mysql_session_time_zone = '{time_zone}'; ATTACH")
    check = {"check_type": "FreshnessCheck", "check_column": "ts", "unit": "hours", "upper_threshold": 24}
    executor = make_executor(
        Config.model_validate(
            {
                "name": "mysql-time-zone",
                "database_setup": zoned,
                "database_accessor": "src",
                "defaults": {"table": "stamps", "filters": DATE_FILTER},
                "check_bundles": [{"name": "bundle", "checks": [check]}],
            },
        ),
    )
    executor.run()

    assert not executor.check_errored, executor.result_dicts
    # From the latest value to the day's end: 13 hours from 11:00 UTC, 12 from 12:00 (11:00 UTC read in +01:00)
    assert [result["VALUE"] for result in executor.result_dicts] == [hours]


# Text with backslashes, an escape in MySQL's and MariaDB's string literals but not in DuckDB's: the rows 'a\b' (twice),
# 'x', 'y' and 'a\' (ending with a backslash), at 08:00 to 12:00
BACKSLASH_TEXTS = ("a\\b", "a\\b", "x", "y", "a\\")
BACKSLASH_FILTERS = {
    "equal": {"column": "s", "value": "a\\b"},
    "not_equal": {"column": "s", "operator": "!=", "value": "a\\b"},
    "trailing": {"column": "s", "value": "a\\"},
    "like": {"column": "s", "operator": "LIKE", "value": "a\\%"},
    # Would end MySQL's literal early and select every row (OR 1=1), were the backslash sent as it is
    "injected": {"column": "s", "operator": "IN", "value": ["a\\", "q\\' OR 1=1 -- "]},
}


@pytest.mark.services
@pytest.mark.parametrize("service", ["mysql_service", "mariadb_service"])
@pytest.mark.parametrize("at_source", [False, True])
def test_a_filter_value_with_a_backslash_at_mysql_selects_duckdb_s_rows(
    service: str,
    at_source: bool,  # noqa: FBT001
    request: pytest.FixtureRequest,
    make_executor: Callable[[Config], CheckExecutor],
) -> None:
    """A backslash in a filter's value is the value's, not an escape, and can't change the statement.

    The extension writes the value as it is into the filter it pushes into its scan, which koality's staged queries
    take (https://github.com/ottogroup/koality/issues/701).
    """
    setup = request.getfixturevalue(service).database_setup
    rows = ", ".join(
        # Escaped for MySQL's literal
        f"('2024-01-10', '{text.replace(chr(92), chr(92) * 2)}', '2024-01-10 {8 + hour:02}:00')"
        for hour, text in enumerate(BACKSLASH_TEXTS)
    )
    conn = _connect(setup)
    try:
        for statement in (
            "DROP TABLE IF EXISTS paths",
            "CREATE TABLE paths (d DATE, s VARCHAR(20), ts DATETIME)",
            f"INSERT INTO paths VALUES {rows}",  # noqa: S608
        ):
            conn.execute(f"CALL mysql_execute('src', {sql_literal(statement)})")
        assert sorted(text for (text,) in conn.execute("SELECT s FROM src.paths").fetchall()) == sorted(BACKSLASH_TEXTS)
    finally:
        conn.close()
    checks = [
        *(
            {"check_type": "CountCheck", "check_column": "*", "metric_name": name, "filters": {name: f}}
            for name, f in BACKSLASH_FILTERS.items()
        ),
        {
            "check_type": "FreshnessCheck",
            "check_column": "ts",
            "unit": "hours",
            "filters": {"s": BACKSLASH_FILTERS["equal"]},
        },
    ]
    checks = [{**check, "table": "paths"} for check in checks]
    local = "ATTACH ':memory:' AS loc; CREATE TABLE loc.paths AS SELECT * FROM src.paths"
    reconciliation = {
        "check_type": "ReconciliationCheck",
        "left_table": "paths",
        "right_table": "paths",
        "right_accessor": "src",
        "aggregate": "COUNT(*)",
        "difference": "absolute",
    }
    results = {}
    for accessor, bundle in (
        ("src", checks),
        ("loc", [{**reconciliation, "name": name, "filters": {name: f}} for name, f in BACKSLASH_FILTERS.items()]),
    ):
        config = Config.model_validate(
            {
                "name": "backslash",
                "database_setup": f"{setup}; {local}",
                "database_accessor": accessor,
                "defaults": {"filters": DATE_FILTER, "aggregate_at_source": at_source},
                "check_bundles": [{"name": "b", "checks": [{**check, "lower_threshold": 0} for check in bundle]}],
            },
        )
        executor = make_executor(config)
        executor.run()
        assert not executor.check_errored, executor.result_dicts
        results[accessor] = {result["METRIC_NAME"]: result["VALUE"] for result in executor.result_dicts}

    # DuckDB's: 'a\b' twice; 'x', 'y' and 'a\'; 'a\'; 'a\b' twice and 'a\'; 'a\'. The latest 'a\b' is at 09:00,
    # 15 hours before the day's end
    assert results["src"] == {
        "equal": 2.0,
        "not_equal": 3.0,
        "trailing": 1.0,
        "like": 3.0,
        "injected": 1.0,
        "ts_freshness_hours": 15.0,
    }
    # Each side selects DuckDB's rows
    assert set(results["loc"].values()) == {0.0}


@pytest.mark.services
@pytest.mark.parametrize("at_source", [False, True])
def test_a_backslash_value_at_mysql_without_an_accessor_or_through_a_view_selects_duckdb_s_rows(
    at_source: bool,  # noqa: FBT001
    mysql_service: Service,
    make_executor: Callable[[Config], CheckExecutor],
) -> None:
    """DuckDB pushes the filter into the extension's scan of a qualified table or under a view, too.

    https://github.com/ottogroup/koality/issues/713
    """
    setup = mysql_service.database_setup
    rows = ", ".join(
        f"('2024-01-10', '{text.replace(chr(92), chr(92) * 2)}', '2024-01-10 {8 + hour:02}:00')"
        for hour, text in enumerate(BACKSLASH_TEXTS)
    )
    conn = _connect(setup)
    try:
        for statement in (
            "DROP TABLE IF EXISTS paths",
            "CREATE TABLE paths (d DATE, s VARCHAR(20), ts DATETIME)",
            f"INSERT INTO paths VALUES {rows}",  # noqa: S608
        ):
            conn.execute(f"CALL mysql_execute('src', {sql_literal(statement)})")
    finally:
        conn.close()
    views = (
        "ATTACH ':memory:' AS loc; CREATE VIEW loc.v AS SELECT * FROM src.paths; "
        'CREATE VIEW loc."v of v" AS SELECT d, s, ts FROM v'
    )
    checks = [
        {"check_type": "CountCheck", "check_column": "*", "metric_name": name, "filters": {name: f}}
        for name, f in BACKSLASH_FILTERS.items()
    ]
    checks.append(
        {
            "check_type": "FreshnessCheck",
            "check_column": "ts",
            "unit": "hours",
            "filters": {"s": BACKSLASH_FILTERS["equal"]},
        },
    )
    results = {}
    for accessor, table in (("", "src.paths"), ("loc", "v"), ("loc", '"v of v"')):
        config = Config.model_validate(
            {
                "name": "pushed-elsewhere",
                "database_setup": f"{setup}; {views}",
                "database_accessor": accessor,
                "defaults": {"table": table, "filters": DATE_FILTER, "aggregate_at_source": at_source},
                "check_bundles": [{"name": "b", "checks": [{**check, "lower_threshold": 0} for check in checks]}],
            },
        )
        executor = make_executor(config)
        executor.run()
        assert not executor.check_errored, executor.result_dicts
        results[table] = {result["METRIC_NAME"]: result["VALUE"] for result in executor.result_dicts}

    # DuckDB's, as at the accessor's own table (`test_a_filter_value_with_a_backslash_at_mysql_selects_duckdb_s_rows`)
    expected = {
        "equal": 2.0,
        "not_equal": 3.0,
        "trailing": 1.0,
        "like": 3.0,
        "injected": 1.0,
        "ts_freshness_hours": 15.0,
    }
    assert results == dict.fromkeys(("src.paths", "v", '"v of v"'), expected)


@pytest.mark.services
@pytest.mark.parametrize("service", ["mysql_service", "mariadb_service"])
def test_a_mysql_table_without_an_accessor_gives_duckdb_s_values(
    service: str,
    request: pytest.FixtureRequest,
    make_executor: Callable[[Config], CheckExecutor],
) -> None:
    """Its checks read staged rows, as with an accessor, not MySQL's result of their whole query.

    Which follows its collation, where 'ab1' and 'AB1' are one value, and reads text as a number
    (https://github.com/ottogroup/koality/issues/891).
    """
    setup = request.getfixturevalue(service).database_setup
    conn = _connect(setup)
    try:
        for statement in (
            "DROP TABLE IF EXISTS codes",
            "CREATE TABLE codes (d DATE, code VARCHAR(10), shop VARCHAR(5), amount INT, reading VARCHAR(20))",
            (
                "INSERT INTO codes VALUES ('2024-01-10', 'ab1', 'DE', 1, '10.5'), "
                "('2024-01-10', 'AB1', 'DE', 2, 'n/a'), ('2024-01-10', 'Ab1', 'de', NULL, '2024-01-10'), "
                "('2024-01-10', 'xy2', 'de', NULL, '1'), "
                "('2024-01-10', 'XY2', 'FR', 5, '2'), ('2024-01-10', 'zz3', 'fr ', NULL, '3')"
            ),
        ):
            conn.execute(f"CALL mysql_execute('src', {sql_literal(statement)})")
    finally:
        conn.close()
    checks = [
        {"check_type": "DuplicateCheck", "check_column": "code"},
        {"check_type": "CountCheck", "check_column": "code", "distinct": True},
        {"check_type": "OccurrenceCheck", "check_column": "code", "max_or_min": "max"},
        {
            "check_type": "CustomSqlCheck",
            "name": "distinct_codes",
            "sql": "SELECT COUNT(DISTINCT {column:code}) FROM {table} {where}",
        },
        {"check_type": "AverageCheck", "check_column": "reading"},
        {
            "check_type": "NullRatioCheck",
            "check_column": "amount",
            "filters": {"shop": {"column": "shop", "type": "identifier", "each": True, "value": "*"}},
        },
    ]
    results = {}
    for accessor, table in (("", "src.codes"), ("src", "codes")):
        config = Config.model_validate(
            {
                "name": "collated",
                "database_setup": setup,
                "database_accessor": accessor,
                "defaults": {"table": table, "filters": DATE_FILTER},
                "check_bundles": [{"name": "b", "checks": [{**check, "lower_threshold": 0} for check in checks]}],
            },
        )
        executor = make_executor(config)
        executor.run()
        results[accessor] = {
            (result["METRIC_NAME"], result["IDENTIFIER"]): (result.get("VALUE"), result["RESULT"])
            for result in executor.result_dicts
        }

    # DuckDB's, as with the accessor; an average of text is an error that asks for a cast
    expected = {
        ("code_duplicates", "ALL"): (0, "SUCCESS"),
        ("code_distinct_count", "ALL"): (6, "SUCCESS"),
        ("code_occurrence_max", "ALL"): (1, "SUCCESS"),
        ("distinct_codes", "ALL"): (6, "SUCCESS"),
        ("reading_avg", "ALL"): (None, "ERROR"),
        **{("amount_null_ratio", f"shop={shop}"): (0, "SUCCESS") for shop in ("DE", "FR")},
        **{("amount_null_ratio", f"shop={shop}"): (1, "SUCCESS") for shop in ("de", "fr ")},
    }
    assert results == {"": expected, "src": expected}


@pytest.mark.services
@pytest.mark.parametrize("aggregate_at_source", [False, True])
def test_a_date_filter_on_a_sql_server_datetime2_selects_the_rows_of_its_days(
    sqlserver_service: Service,
    make_executor: Callable[[Config], CheckExecutor],
    *,
    aggregate_at_source: bool,
) -> None:
    """A DATETIME2's (read as TIMESTAMP_NS) day is a range of it, its last 100 ns of a day included, at any day.

    Also beyond the TIMESTAMP_NS's 1677 to 2262, compared as its first instant or infinity
    (https://github.com/ottogroup/koality/issues/951).
    """
    setup = sqlserver_service.database_setup
    conn = _connect(setup)
    try:
        for statement in (
            "DROP TABLE IF EXISTS dbo.stamps",
            "CREATE TABLE dbo.stamps (ts DATETIME2, n INT)",
            (
                "INSERT INTO dbo.stamps VALUES ('2024-01-09 23:59:59.9999999', 1), ('2024-01-10 12:00', 2), "
                "('2024-01-10 23:59:59.9999996', 3), ('2024-01-11 00:00', 4), ('2024-01-12 10:00', 5)"
            ),
        ):
            conn.execute("SELECT mssql_exec('src', ?)", [statement]).fetchall()
    finally:
        conn.close()
    days = [("=", "2024-01-10"), ("<=", "2024-01-10"), (">", "2024-01-10"), ("<=", "9999-12-31"), (">=", "1600-01-01")]
    checks = [
        {
            "check_type": "CountCheck",
            "check_column": "*",
            "filters": {"day": {"column": "ts", "value": value, "operator": operator, "type": "date"}},
            "metric_name": f"rows_{index}",
        }
        for index, (operator, value) in enumerate(days)
    ]
    checks.append({"check_type": "DateGapCheck", "window_days": 3})
    results = {}
    for accessor, table in (("", "src.stamps"), ("src", "stamps")):
        config = Config.model_validate(
            {
                "name": "datetime2",
                "database_setup": setup,
                "database_accessor": accessor,
                "defaults": {
                    "table": table,
                    "filters": {"day": {"column": "ts", "value": "2024-01-11", "type": "date"}},
                    "aggregate_at_source": aggregate_at_source,
                    "monitor_only": True,
                },
                "check_bundles": [{"name": "b", "checks": checks}],
            },
        )
        executor = make_executor(config)
        executor.run()
        assert not executor.check_errored, executor.result_dicts
        results[accessor] = [result["VALUE"] for result in executor.result_dicts]

    # A day from 2024-01-09 to 2024-01-11 has rows, 23:59:59.9999996 of 2024-01-10's, not the next
    expected = [2, 3, 2, 5, 5, 0]
    assert results == {"": expected, "src": expected}


@pytest.mark.services
def test_a_sql_server_table_without_an_accessor_gives_duckdb_s_values(
    sqlserver_service: Service,
    make_executor: Callable[[Config], CheckExecutor],
) -> None:
    """Its checks read staged rows, as with an accessor.

    The extension loses a filter of a CTE read twice, as RelChangeCheck's days are
    (https://github.com/ottogroup/koality/issues/901), and sends a whole query to SQL Server, which counts distinct
    values by its collation, where 'ab1' and 'AB1' are one value (https://github.com/ottogroup/koality/issues/891).
    """
    setup = sqlserver_service.database_setup
    conn = _connect(setup)
    try:
        for table in ("sales", "codes"):
            conn.execute(f"SELECT mssql_exec('src', 'DROP TABLE IF EXISTS {table}')").fetchall()
        conn.execute(
            "CREATE TABLE src.sales AS "
            "SELECT DATE '2024-01-09' AS d, 1 AS shop_id, 100 AS amount FROM range(10) "
            "UNION ALL SELECT DATE '2024-01-10', 1, 100 FROM range(10) "
            "UNION ALL SELECT DATE '2024-01-09', 2, 100 FROM range(10) "
            "UNION ALL SELECT DATE '2024-01-10', 2, 100 FROM range(2)",
        )
        conn.execute(
            "CREATE TABLE src.codes AS SELECT DATE '2024-01-10' AS d, code "
            "FROM (VALUES ('ab1'), ('AB1'), ('Ab1'), ('xy2'), ('XY2')) t(code)",
        )
    finally:
        conn.close()
    checks = [
        {
            "check_type": "RelChangeCheck",
            "table": "sales",
            "check_column": "amount",
            "aggregate": "sum",
            "rolling_days": 1,
            "lower_threshold": -0.5,
            "upper_threshold": 0.5,
            "filters": {"shop": {"column": "shop_id", "type": "identifier", "each": True, "value": [1, 2]}},
        },
        {"check_type": "DuplicateCheck", "table": "codes", "check_column": "code", "upper_threshold": 0},
        {"check_type": "CountCheck", "table": "codes", "check_column": "code", "distinct": True, "lower_threshold": 5},
    ]
    results = {}
    for accessor, prefix in (("", "src."), ("src", "")):
        config = Config.model_validate(
            {
                "name": "staged",
                "database_setup": setup,
                "database_accessor": accessor,
                "defaults": {"filters": DATE_FILTER},
                "check_bundles": [
                    {"name": "b", "checks": [{**check, "table": prefix + check["table"]} for check in checks]},
                ],
            },
        )
        executor = make_executor(config)
        executor.run()
        results[accessor] = [
            (r["METRIC_NAME"], r["IDENTIFIER"], r["VALUE"], r["RESULT"]) for r in executor.result_dicts
        ]

    # Shop 2 sold 200 after 1000; both together 1200 after 2000 (-0.4)
    expected = [
        ("amount_sum_rel_change", "shop_id=1", 0, "SUCCESS"),
        ("amount_sum_rel_change", "shop_id=2", pytest.approx(-0.8), "FAIL"),
        ("code_duplicates", "ALL", 0, "SUCCESS"),
        ("code_distinct_count", "ALL", 5, "SUCCESS"),
    ]
    assert results == {"": expected, "src": expected}


@pytest.mark.services
@pytest.mark.parametrize("service", ["mysql_service", "postgres_service"])
@pytest.mark.parametrize("identifier", ["A\\B", "A\\"])
def test_the_history_of_an_identifier_with_a_backslash_in_mysql_or_postgres_sets_adaptive_thresholds(
    service: str,
    identifier: str,
    request: pytest.FixtureRequest,
    make_executor: Callable[[Config], CheckExecutor],
) -> None:
    """Its key isn't sent to a source reading a backslash as an escape (https://github.com/ottogroup/koality/issues/737).

    Postgres with standard_conforming_strings off, as MySQL always.
    """
    setup = request.getfixturevalue(service).database_setup
    postgres = service == "postgres_service"
    if postgres:
        conn = _connect(setup)
        try:
            conn.execute("CALL postgres_execute('src', 'ALTER DATABASE koality SET standard_conforming_strings = off')")
        finally:
            conn.close()
    # 10 rows on the first day, a row more each day after
    orders = (
        f"CREATE TABLE orders AS SELECT {sql_literal(identifier)} AS shop_id, DATE '2024-01-01' + d::INT AS day, "  # noqa: S608
        "i AS id FROM range(0, 6) r(d), range(0, 10 + d) q(i)"
    )
    config = Config.model_validate(
        {
            "name": "history",
            "database_setup": f"{setup}; DROP TABLE IF EXISTS src.dqm_history; {orders}",
            "database_accessor": "",
            "defaults": {
                "result_table": "dqm_history",
                "result_accessor": "src",
                "filters": {
                    "shop": {"column": "shop_id", "value": identifier, "type": "identifier"},
                    "day": {"column": "day", "value": "2024-01-01", "type": "date"},
                },
            },
            "check_bundles": [
                {
                    "name": "b",
                    "checks": [
                        {
                            "check_type": "CountCheck",
                            "table": "orders",
                            "check_column": "*",
                            "adaptive_thresholds": {
                                "method": "pct_change",
                                "factor": 0.5,
                                "window_days": 5,
                                "min_history": 2,
                            },
                        },
                    ],
                },
            ],
        },
    )
    try:
        results = make_executor(config).run([dt.date(2024, 1, day) for day in range(1, 6)])
    finally:
        if postgres:
            conn = _connect(setup)
            try:
                conn.execute("CALL postgres_execute('src', 'ALTER DATABASE koality RESET standard_conforming_strings')")
            finally:
                conn.close()

    # From the third day on, half and one and a half times the mean of the days before (10, 11; 10, 11, 12; ...)
    assert [(result["LOWER_THRESHOLD"], result["UPPER_THRESHOLD"]) for result in results[2:]] == [
        (5.25, 15.75),
        (5.5, 16.5),
        (5.75, 17.25),
    ]


@pytest.mark.services
@pytest.mark.parametrize("at_source", [False, True])
def test_a_filter_value_with_a_backslash_at_postgres_without_standard_strings_selects_duckdb_s_rows(
    at_source: bool,  # noqa: FBT001
    postgres_service: Service,
    make_executor: Callable[[Config], CheckExecutor],
) -> None:
    """With standard_conforming_strings off, Postgres reads a backslash in a literal as an escape, as MySQL does.

    https://github.com/ottogroup/koality/issues/716
    """
    setup = postgres_service.database_setup
    rows = ", ".join(f"('2024-01-10', {sql_literal(text)})" for text in BACKSLASH_TEXTS)
    conn = _connect(setup)
    try:
        for statement in (
            "DROP TABLE IF EXISTS paths",
            "CREATE TABLE paths (d DATE, s TEXT)",
            f"INSERT INTO paths VALUES {rows}",  # noqa: S608
            "ALTER DATABASE koality SET standard_conforming_strings = off",
        ):
            conn.execute(f"CALL postgres_execute('src', {sql_literal(statement)})")
    finally:
        conn.close()
    try:
        values = _values_per_filter(setup, "paths", BACKSLASH_FILTERS, make_executor, at_source=at_source)
    finally:
        conn = _connect(setup)
        try:
            conn.execute("CALL postgres_execute('src', 'ALTER DATABASE koality RESET standard_conforming_strings')")
        finally:
            conn.close()

    assert values == {"equal": 2.0, "not_equal": 3.0, "trailing": 1.0, "like": 3.0, "injected": 1.0}


@pytest.mark.services
@pytest.mark.parametrize("at_source", [False, True])
def test_a_filter_value_with_a_backslash_at_clickhouse_selects_duckdb_s_rows(
    at_source: bool,  # noqa: FBT001
    clickhouse_service: Service,
    make_executor: Callable[[Config], CheckExecutor],
) -> None:
    """ClickHouse reads a backslash in a string literal as an escape, as MySQL does.

    https://github.com/ottogroup/koality/issues/716
    """
    setup = clickhouse_service.database_setup
    rows = ", ".join(f"('2024-01-10', {sql_literal(text.replace(chr(92), chr(92) * 2))})" for text in BACKSLASH_TEXTS)
    conn = _connect(setup)
    try:
        for statement in (
            "DROP TABLE IF EXISTS paths",
            "CREATE TABLE paths (d Date, s String) ENGINE = MergeTree ORDER BY d",
            f"INSERT INTO paths VALUES {rows}",  # noqa: S608
        ):
            conn.execute("CALL clickhouse_execute('src', ?)", [statement])
        assert sorted(text for (text,) in conn.execute("SELECT s FROM src.paths").fetchall()) == sorted(BACKSLASH_TEXTS)
    finally:
        conn.close()

    values = _values_per_filter(setup, "paths", BACKSLASH_FILTERS, make_executor, at_source=at_source)

    assert values == {"equal": 2.0, "not_equal": 3.0, "trailing": 1.0, "like": 3.0, "injected": 1.0}


def _values_per_filter(
    setup: str,
    table: str,
    filters: dict,
    make_executor: Callable,
    *,
    at_source: bool,
    accessor: str = "src",
) -> dict:
    """Return a CountCheck's value of `table` per filter, a run each (several checks' filters are fetched ORed).

    "no rows" for a filter selecting none (its result is `data_exists`). Without an `accessor`, of `src.<table>`.
    """
    values = {}
    for name, single_filter in filters.items():
        check = {"check_type": "CountCheck", "check_column": "*", "metric_name": name, "filters": {name: single_filter}}
        config = Config.model_validate(
            {
                "name": "pushed-filters",
                "database_setup": setup,
                "database_accessor": accessor,
                "defaults": {
                    "table": table if accessor else f"src.{table}",
                    "filters": DATE_FILTER,
                    "aggregate_at_source": at_source,
                },
                "check_bundles": [{"name": "b", "checks": [{**check, "lower_threshold": 0}]}],
            },
        )
        executor = make_executor(config)
        executor.run()
        assert not executor.check_errored, executor.result_dicts
        (result,) = executor.result_dicts
        values[name] = "no rows" if result["METRIC_NAME"] == "data_exists" else result["VALUE"]
    return values


# Filters on columns of Postgres's own types that DuckDB reads as VARCHAR, compared as text there
# (https://github.com/ottogroup/koality/issues/885); the rows are ('{"type": "order"}', '9.0.0.1', -1),
# ('{"type": "refund"}', '10.0.0.1', 2) and ('{"type": "order"}', '192.168.0.1', 10), read as text with `/32` and `$`;
# a numeric without precision, read as DOUBLE, holds 1.123456789012345678 twice and 2
# (https://github.com/ottogroup/koality/issues/920)
POSTGRES_OWN_TYPE_FILTERS = {
    "json_like": ({"column": "payload", "operator": "LIKE", "value": '{"type": "order"%'}, 2.0),
    "json_equal": ({"column": "payload", "value": '{"type": "refund"}'}, 1.0),
    "inet_at_least": ({"column": "client", "operator": ">=", "value": "10.0.0.1/32"}, 3.0),
    "inet_like": ({"column": "client", "operator": "LIKE", "value": "1%"}, 2.0),
    "money_below": ({"column": "price", "operator": "<", "value": "$2.00"}, 1.0),
    "money_like": ({"column": "price", "operator": "LIKE", "value": "$%"}, 2.0),
    "numeric_equal": ({"column": "exact", "value": 1.123456789012345678}, 2.0),
    "numeric_in": ({"column": "exact", "operator": "IN", "value": [1.123456789012345678, 3]}, 2.0),
}


@pytest.mark.services
@pytest.mark.parametrize("accessor", ["src", ""])
@pytest.mark.parametrize("at_source", [False, True])
def test_a_filter_on_a_postgres_column_of_its_own_type_selects_duckdb_s_rows(
    at_source: bool,  # noqa: FBT001
    accessor: str,
    postgres_service: Service,
    make_executor: Callable[[Config], CheckExecutor],
) -> None:
    """A json, inet or money column, read as VARCHAR, is filtered as text, and a join on one doesn't fail.

    Postgres would compare the value as the column's type, or fail (https://github.com/ottogroup/koality/issues/885).
    """
    setup = postgres_service.database_setup
    statements = (
        "DROP TABLE IF EXISTS typed",
        "DROP TABLE IF EXISTS clients",
        "CREATE TABLE typed (d DATE, payload jsonb, client inet, price money, exact numeric)",
        (
            "INSERT INTO typed VALUES ('2024-01-10', '{\"type\": \"order\"}', '9.0.0.1', -1, 1.123456789012345678), "
            "('2024-01-10', '{\"type\": \"refund\"}', '10.0.0.1', 2, 1.123456789012345678), "
            "('2024-01-10', '{\"type\": \"order\"}', '192.168.0.1', 10, 2)"
        ),
        "CREATE TABLE clients (client inet)",
        "INSERT INTO clients VALUES ('10.0.0.1')",
    )
    conn = _connect(setup)
    try:
        for statement in statements:
            conn.execute(f"CALL postgres_execute('src', {sql_literal(statement)})")
    finally:
        conn.close()
    filters = {name: single for name, (single, _) in POSTGRES_OWN_TYPE_FILTERS.items()}

    values = _values_per_filter(setup, "typed", filters, make_executor, at_source=at_source, accessor=accessor)

    assert values == {name: value for name, (_, value) in POSTGRES_OWN_TYPE_FILTERS.items()}
    prefix = "" if accessor else "src."
    config = Config.model_validate(
        {
            "name": "joined",
            "database_setup": setup,
            "database_accessor": accessor,
            "defaults": {"aggregate_at_source": at_source},
            "check_bundles": [
                {
                    "name": "b",
                    "checks": [
                        {
                            "check_type": "MatchRateCheck",
                            "left_table": f"{prefix}typed",
                            "right_table": f"{prefix}clients",
                            "join_columns": ["client"],
                            "check_column": "client",
                            "filters_left": DATE_FILTER,
                            "lower_threshold": 0,
                        },
                    ],
                },
            ],
        },
    )
    executor = make_executor(config)
    executor.run()
    assert [(r["METRIC_NAME"], r.get("VALUE")) for r in executor.result_dicts] == [("client_matchrate", 1 / 3)]


# Filters on MySQL's JSON and TIME columns, read as VARCHAR, a TINYINT(1), read as BOOLEAN, and a BIT, read as BLOB
# (https://github.com/ottogroup/koality/issues/898, https://github.com/ottogroup/koality/issues/911); the rows are of
# the orders and the refund at 00:30, 09:00 and 100:00 hours, with the states 0, 1 and 2 and the flags 1, 65 ('A') and
# 200; a DECIMAL(40,10), read as DOUBLE, holds 12345678901234567890.123456789 twice and 2
# (https://github.com/ottogroup/koality/issues/905), a DOUBLE 0, 1.5 and -2, compared there with a text by MySQL's rules
MYSQL_OWN_TYPE_FILTERS = {
    "json_like": ({"column": "payload", "operator": "LIKE", "value": '{"type": "order"%'}, 2.0),
    "json_equal": ({"column": "payload", "value": '{"type": "refund"}'}, 1.0),
    # As text, '100:00:00' is before '10:00:00'
    "time_below": ({"column": "duration", "operator": "<", "value": "10:00:00"}, 3.0),
    "time_like": ({"column": "duration", "operator": "LIKE", "value": "1%"}, 1.0),
    "active": ({"column": "state", "value": True}, 2.0),
    "states": ({"column": "state", "operator": "IN", "value": [True, False]}, 3.0),
    "bit_equal": ({"column": "flags", "value": "A"}, 1.0),
    "bit_below": ({"column": "flags", "operator": "<", "value": "A"}, 1.0),
    "decimal_equal": ({"column": "exact", "value": 12345678901234567890.123456789}, 2.0),
    # 'inf' is 0 there
    "double_infinite": ({"column": "ratio", "operator": "<=", "value": "inf"}, 3.0),
    # Pushed as `'-0.0'::DOUBLE`, a syntax error there
    "double_negative_zero": ({"column": "ratio", "operator": "<=", "value": "-0.0"}, 2.0),
    # Sent, converted alike
    "double_text": ({"column": "ratio", "operator": ">=", "value": "1.5"}, 1.0),
    # Sent, compared exactly there too: not 0.100000000000000001
    "decimal_text": ({"column": "fine", "value": "0.1"}, 2.0),
    # Compared as doubles there: 10000000000000001 too
    "bigint_text": ({"column": "big", "value": "1e16"}, 1.0),
    # -0.0 as a double
    "double_underflow": ({"column": "ratio", "operator": "<=", "value": "-1e-400"}, 2.0),
}


@pytest.mark.services
@pytest.mark.parametrize("service", ["mysql_service", "mariadb_service"])
@pytest.mark.parametrize("accessor", ["src", ""])
@pytest.mark.parametrize("at_source", [False, True])
def test_a_filter_on_a_mysql_column_of_its_own_type_selects_duckdb_s_rows(
    service: str,
    at_source: bool,  # noqa: FBT001
    accessor: str,
    request: pytest.FixtureRequest,
    make_executor: Callable[[Config], CheckExecutor],
) -> None:
    """A JSON, TIME, TINYINT(1) or BIT column is filtered as DuckDB reads it, not as MySQL's type.

    Also by a count of rows without an accessor, which otherwise runs at the source
    (https://github.com/ottogroup/koality/issues/898, https://github.com/ottogroup/koality/issues/911).
    """
    setup = request.getfixturevalue(service).database_setup
    statements = (
        "DROP TABLE IF EXISTS typed",
        (
            "CREATE TABLE typed (d DATE, payload JSON, duration TIME, state TINYINT(1), flags BIT(8), "
            "exact DECIMAL(40,10), ratio DOUBLE, fine DECIMAL(20,18), big BIGINT)"
        ),
        (
            "INSERT INTO typed VALUES "
            "('2024-01-10', '{\"type\": \"order\"}', '00:30:00', 0, 1, 12345678901234567890.123456789, 0, "
            "0.100000000000000001, 10000000000000001), "
            "('2024-01-10', '{\"type\": \"refund\"}', '09:00:00', 1, 65, 12345678901234567890.123456789, 1.5, 0.1, "
            "10000000000000000), "
            "('2024-01-10', '{\"type\": \"order\"}', '100:00:00', 2, 200, 2, -2, 0.1, 0)"
        ),
    )
    conn = _connect(setup)
    try:
        for statement in statements:
            conn.execute(f"CALL mysql_execute('src', {sql_literal(statement)})")
    finally:
        conn.close()
    filters = {name: single for name, (single, _) in MYSQL_OWN_TYPE_FILTERS.items()}

    values = _values_per_filter(setup, "typed", filters, make_executor, at_source=at_source, accessor=accessor)

    assert values == {name: value for name, (_, value) in MYSQL_OWN_TYPE_FILTERS.items()}


@pytest.mark.services
@pytest.mark.parametrize("service", ["mysql_service", "mariadb_service"])
@pytest.mark.parametrize("accessor", ["src", ""])
def test_a_mysql_text_column_of_a_binary_collation_gives_duckdb_s_values(
    service: str,
    accessor: str,
    request: pytest.FixtureRequest,
    make_executor: Callable[[Config], CheckExecutor],
) -> None:
    """Its rows staged without an accessor are text, not BLOBs, also its keys; a boolean filter is DuckDB's.

    MySQL's result of the staging query, sent whole, gives the column as a BLOB
    (https://github.com/ottogroup/koality/issues/917); MySQL compares a text with TRUE as a number
    (https://github.com/ottogroup/koality/issues/918). A FreshnessCheck's rows, of every day, are staged apart
    (https://github.com/ottogroup/koality/issues/919).
    """
    setup = request.getfixturevalue(service).database_setup
    statements = (
        "DROP TABLE IF EXISTS binary_text",
        "DROP TABLE IF EXISTS binary_keys",
        "DROP TABLE IF EXISTS binary_results",
        (
            "CREATE TABLE binary_text (id INT, d DATE, code VARCHAR(10) COLLATE utf8mb4_bin, "
            "latin VARCHAR(10) CHARACTER SET latin1 COLLATE latin1_bin, flag VARCHAR(10), payload JSON)"
        ),
        (
            "INSERT INTO binary_text VALUES (1, '2024-01-10', 'é', 'é', 'true', '{\"a\": \"é\"}'), "
            "(2, '2024-01-10', 'abc', 'abc', 'false', '[1]'), (3, '2024-01-10', 'ABC', 'ABC', 'true', '[1]'), "
            "(4, '2024-01-10', 'x', 'x', '1', '[1]'), (5, '2024-01-10', 'é', 'é', 't', '[1]'), "
            "(6, '2024-01-09', 'zz', 'zz', 'true', '[1]')"
        ),
    )
    conn = _connect(setup)
    try:
        for statement in statements:
            conn.execute(f"CALL mysql_execute('src', {sql_literal(statement)})")
    finally:
        conn.close()
    flag = {"flag": {"column": "flag", "value": True}}
    checks = [
        {"check_type": "StringLengthCheck", "check_column": "code", "aggregate": "max"},
        {"check_type": "RegexMatchCheck", "check_column": "latin", "regex_to_match": "^[a-zé]+$"},
        # MariaDB's JSON is a LONGTEXT of a binary collation
        {"check_type": "StringLengthCheck", "check_column": "payload", "aggregate": "min"},
        {
            "check_type": "ValueSetCheck",
            "check_column": "code",
            "direction": "values_in_set",
            "value_set": ["é", "abc", "ABC", "x"],
        },
        {
            "check_type": "CountCheck",
            "check_column": "*",
            "metric_name": "accented",
            "filters": {"accented": {"column": "code", "operator": "LIKE", "value": "é%"}},
        },
        # Failing, with its keys
        {
            "check_type": "DuplicateCheck",
            "check_column": "code",
            "upper_threshold": 0,
            "diagnostics": {"key_columns": ["code"]},
        },
        {
            "check_type": "CountCheck",
            "check_column": "*",
            "filters": {"code": {"column": "code", "type": "identifier", "each": True, "value": "*"}},
        },
        {"check_type": "CountCheck", "check_column": "*", "metric_name": "flagged", "filters": flag},
        {"check_type": "FreshnessCheck", "check_column": "d", "unit": "days", "filters": flag},
    ]
    prefix = "" if accessor else "src."
    config = Config.model_validate(
        {
            "name": "binary",
            "database_setup": setup,
            "database_accessor": accessor,
            "defaults": {
                "table": f"{prefix}binary_text",
                "filters": DATE_FILTER,
                "result_table": f"{prefix}binary_results",
                "keys_table": f"{prefix}binary_keys",
            },
            "check_bundles": [{"name": "b", "checks": [{**c, "lower_threshold": -1} for c in checks]}],
        },
    )
    executor = make_executor(config)
    executor.run()

    assert not executor.check_errored, executor.result_dicts
    values = {(r["METRIC_NAME"], r["IDENTIFIER"]): r["VALUE"] for r in executor.result_dicts}
    assert {key: value for key, value in values.items() if key[0] != "d_freshness_days"} == {
        ("code_max_length", "ALL"): 3.0,
        ("latin_regex_match_ratio", "ALL"): 0.8,
        ("payload_min_length", "ALL"): 3.0,
        ("code_values_in_set_ratio", "ALL"): 1.0,
        ("accented", "ALL"): 2.0,
        ("code_duplicates", "ALL"): 1.0,
        ("row_count", "code=ABC"): 1.0,
        ("row_count", "code=abc"): 1.0,
        ("row_count", "code=x"): 1.0,
        ("row_count", "code=é"): 2.0,
        ("flagged", "ALL"): 4.0,
    }
    conn = _connect(setup)
    try:
        keys = conn.execute("SELECT KEYS FROM src.binary_keys").fetchall()
    finally:
        conn.close()
    assert keys == [('{"code": "é"}',), ('{"code": "é"}',)]


@pytest.mark.services
@pytest.mark.parametrize("service", ["mysql_service", "mariadb_service"])
@pytest.mark.parametrize("accessor", ["src", ""])
def test_a_mysql_table_s_types_are_describe_s_and_a_date_is_compared_as_it_is(
    service: str,
    accessor: str,
    request: pytest.FixtureRequest,
) -> None:
    """A text column of a binary collation is VARCHAR, and the date filter of a DATE column can use its index.

    The query that looks the table up, which the extension sends whole, gives a BLOB; a date filter's
    `CAST(d AS DATE)` sent whole can't use an index on `d` there (https://github.com/ottogroup/koality/issues/920).
    """
    setup = request.getfixturevalue(service).database_setup
    conn = _connect(setup)
    try:
        conn.execute("CALL mysql_execute('src', 'DROP TABLE IF EXISTS typed_dates')")
        conn.execute(
            "CALL mysql_execute('src', 'CREATE TABLE typed_dates (d DATE, ts DATETIME, "
            "code VARCHAR(10) COLLATE utf8mb4_bin)')",
        )
        conn.execute("CALL mysql_clear_cache()")
        table = "typed_dates" if accessor else "src.typed_dates"
        dialect = DuckDBBackend(conn, accessor, None).for_table(table)

        assert [dialect.type_of(column) for column in ("d", "ts", "code")] == ["DATE", "TIMESTAMP", "VARCHAR"]
        assert dialect.date_column("d") == "d"
        assert dialect.date_column("ts") == "CAST(ts AS DATE)"
    finally:
        conn.close()


# The edges of 2024-01-10 in a DATETIME(6) and a TIMESTAMP(6) (of the server's time zone, UTC) column: ids 1 to 5 at
# 2024-01-09 23:59:59.999999, 2024-01-10 00:00:00, 12:00:00.5 and 23:59:59.999999, 2024-01-11 00:00:00, and a NULL;
# the hours of 2025, many rows an index on the column passes over
_STAMPED_DAYS = [
    "2024-01-09 23:59:59.999999",
    "2024-01-10 00:00:00",
    "2024-01-10 12:00:00.5",
    "2024-01-10 23:59:59.999999",
    "2024-01-11 00:00:00",
]
_STAMPED_ROWS = [
    *(f"('{stamp}', '{stamp}')" for stamp in _STAMPED_DAYS),
    "(NULL, NULL)",
    *(f"(TIMESTAMP '2025-01-01 00:00:00' + INTERVAL {hour} HOUR, NULL)" for hour in range(500)),
]


@pytest.mark.services
@pytest.mark.parametrize("service", ["mysql_service", "mariadb_service"])
def test_a_mysql_date_filter_on_a_timestamp_is_sent_as_a_range_of_it(
    service: str,
    request: pytest.FixtureRequest,
) -> None:
    """Without a database_accessor, a DATETIME's or TIMESTAMP's day is sent to MySQL as a range, which an index serves.

    MySQL was sent a row count's query whole with `CAST(ts AS DATE) = DATE '2024-01-10'`, a scan of the table, and
    so was the query staging the rows of a window; the range selects the same rows as with an accessor, whose scan
    DuckDB sends a range (https://github.com/ottogroup/koality/issues/937).
    """
    conn = _connect(request.getfixturevalue(service).database_setup)

    def mysql(statement: str) -> None:
        conn.execute(f"CALL mysql_execute('src', {sql_literal(statement)})")

    def rows(query: str) -> list[tuple]:
        return conn.execute(f"SELECT * FROM mysql_query('src', {sql_literal(query)})").fetchall()  # noqa: S608

    day = {"column": "dt", "value": "2024-01-10", "type": "date"}
    checks = [
        {"check_type": "CountCheck", "check_column": "*", "upper_threshold": 9},
        {
            "check_type": "CountCheck",
            "check_column": "*",
            "upper_threshold": 9,
            "metric_name": "rows_through_day",
            "filters": {"day": {**day, "column": "ts", "operator": "<="}},
        },
        {"check_type": "AverageCheck", "check_column": "id", "window_days": 2, "upper_threshold": 9},
    ]
    try:
        mysql("DROP TABLE IF EXISTS stamped")
        mysql(
            "CREATE TABLE stamped (id INT AUTO_INCREMENT PRIMARY KEY, dt DATETIME(6), ts TIMESTAMP(6) NULL, "
            "INDEX (dt), INDEX (ts))",
        )
        mysql(f"INSERT INTO stamped (dt, ts) VALUES {', '.join(_STAMPED_ROWS)}")  # noqa: S608
        conn.execute("CALL mysql_clear_cache()")
        if service == "mysql_service":
            mysql("UPDATE performance_schema.setup_consumers SET enabled = 'YES' WHERE name LIKE '%history_long'")
        values = {}
        for accessor in ("src", ""):
            mysql("SET GLOBAL log_output = 'TABLE'")
            mysql("TRUNCATE TABLE mysql.general_log")
            if service == "mysql_service":
                mysql("TRUNCATE TABLE performance_schema.events_statements_history_long")
            mysql("SET GLOBAL general_log = 1")
            config = {
                "name": "stamped",
                "database_setup": "",
                "database_accessor": accessor,
                "defaults": {"table": "stamped" if accessor else "src.stamped", "filters": {"day": day}},
                "check_bundles": [{"name": "b", "checks": checks}],
            }
            results = CheckExecutor(Config.model_validate(config), duckdb_client=conn).run()
            mysql("SET GLOBAL general_log = 0")
            values[accessor] = [(result["METRIC_NAME"], result["VALUE"]) for result in results]
        # The most rows a statement of the run without an accessor read
        statements = "performance_schema.events_statements_history_long WHERE event_name = 'statement/com/Execute'"
        examined = rows(f"SELECT max(rows_examined) FROM {statements}") if service == "mysql_service" else []  # noqa: S608
        sent = [
            row[0]
            for row in rows(
                "SELECT CONVERT(argument USING utf8mb4) FROM mysql.general_log "
                "WHERE command_type IN ('Query', 'Execute') AND argument LIKE '%stamped%'",
            )
        ]

        # The day's 3 rows, the 4 up to its end, and ids 1 to 4 of 2024-01-09 and 2024-01-10, as with an accessor
        assert values[""] == values["src"] == [("row_count", 3.0), ("rows_through_day", 4.0), ("id_avg_2d", 2.5)]
        assert not [query for query in sent if "CAST(" in query], sent
        counts = [query for query in sent if "count(" in query.lower()]
        assert any("`dt` >= TIMESTAMP '2024-01-10 00:00:00'" in query for query in counts), sent
        assert any("`dt` < TIMESTAMP '2024-01-11 00:00:00'" in query for query in counts), sent
        assert any("`ts` < TIMESTAMP '2024-01-11 00:00:00'" in query for query in counts), sent
        # The window's rows, staged
        assert any("`dt` >= TIMESTAMP '2024-01-09 00:00:00'" in query for query in sent), sent
        if service == "mariadb_service":
            for query in counts:
                plan = conn.execute(
                    f"SELECT type, key FROM mysql_query('src', {sql_literal(f'EXPLAIN {query}')})",  # noqa: S608
                ).fetchall()

                # The index read as a range
                assert plan in ([("range", "dt")], [("range", "ts")]), (query, plan)
        else:
            # Whose EXPLAIN, which the extension prepares, gives it no rows: no statement read the table's 506 rows (a
            # count's `CAST(dt AS DATE)` was a scan of its index, all of them)
            assert examined[0][0] < 500, examined
    finally:
        mysql("SET GLOBAL general_log = 0")
        conn.close()


# Filters on SQL Server's text, ntext and xml columns, which it can't compare with a value
# (https://github.com/ottogroup/koality/issues/902); the rows are of the kinds order, refund and order, the labels
# order, Refund and x, and the docs <a/>, <b/> and <a/>
SQLSERVER_OWN_TYPE_FILTERS = {
    "text_equal": ({"column": "kind", "value": "order"}, 2.0),
    "ntext_in": ({"column": "label", "operator": "IN", "value": ["order", "x"]}, 2.0),
    "xml_equal": ({"column": "doc", "value": "<b/>"}, 1.0),
    "xml_like": ({"column": "doc", "operator": "LIKE", "value": "<a%"}, 2.0),
}


@pytest.mark.services
@pytest.mark.parametrize("accessor", ["src", ""])
@pytest.mark.parametrize("at_source", [False, True])
def test_a_filter_on_a_sql_server_text_ntext_or_xml_column_selects_duckdb_s_rows(
    at_source: bool,  # noqa: FBT001
    accessor: str,
    sqlserver_service: Service,
    make_executor: Callable[[Config], CheckExecutor],
) -> None:
    """It doesn't stop the run (https://github.com/ottogroup/koality/issues/902)."""
    setup = sqlserver_service.database_setup
    statements = (
        "DROP TABLE IF EXISTS notes",
        "CREATE TABLE notes (d date, kind text, label ntext, doc xml)",
        (
            "INSERT INTO notes VALUES ('2024-01-10', 'order', 'order', '<a/>'), "
            "('2024-01-10', 'refund', 'Refund', '<b/>'), ('2024-01-10', 'order', 'x', '<a/>')"
        ),
    )
    conn = _connect(setup)
    try:
        for statement in statements:
            conn.execute("SELECT mssql_exec('src', ?)", [statement]).fetchall()
    finally:
        conn.close()
    filters = {name: single for name, (single, _) in SQLSERVER_OWN_TYPE_FILTERS.items()}

    values = _values_per_filter(setup, "notes", filters, make_executor, at_source=at_source, accessor=accessor)

    assert values == {name: value for name, (_, value) in SQLSERVER_OWN_TYPE_FILTERS.items()}


# Filters with negative infinity, which the postgres extension sends as 'inf'; the rows are -inf, inf twice, 1.5, 2.5
# and 3.5
NEGATIVE_INFINITY_FILTERS = {
    "equal": {"column": "x", "value": "-inf"},
    "not_equal": {"column": "x", "operator": "!=", "value": "-inf"},
    "above": {"column": "x", "operator": ">", "value": -math.inf},
    "at_most": {"column": "x", "operator": "<=", "value": "-Infinity"},
    "in": {"column": "x", "operator": "IN", "value": ["-inf", 1.5]},
    "below_infinity": {"column": "x", "operator": "<", "value": "inf"},
}


@pytest.mark.services
@pytest.mark.parametrize("at_source", [False, True])
def test_a_filter_with_negative_infinity_at_postgres_selects_duckdb_s_rows(
    at_source: bool,  # noqa: FBT001
    postgres_service: Service,
    make_executor: Callable[[Config], CheckExecutor],
) -> None:
    """`x > -inf` keeps all but -inf, not only NaN (https://github.com/ottogroup/koality/issues/704)."""
    setup = postgres_service.database_setup
    statements = (
        "DROP TABLE IF EXISTS ratios",
        "CREATE TABLE ratios (d DATE, x DOUBLE PRECISION)",
        "INSERT INTO ratios SELECT '2024-01-10', x::float8 FROM unnest('{-inf,inf,inf,1.5,2.5,3.5}'::text[]) x",
    )
    conn = _connect(setup)
    try:
        for statement in statements:
            conn.execute(f"CALL postgres_execute('src', {sql_literal(statement)})")
    finally:
        conn.close()
    values = _values_per_filter(setup, "ratios", NEGATIVE_INFINITY_FILTERS, make_executor, at_source=at_source)

    assert values == {
        "equal": 1.0,
        "not_equal": 5.0,
        "above": 5.0,
        "at_most": 1.0,
        "in": 2.0,
        "below_infinity": 4.0,
    }


# Filters on a single-precision column, which the mysql and postgres extensions compare there in double precision; the
# rows are 0.1, 0.1, 0.5, 2.5 and 0.05
FLOAT_FILTERS = {
    "equal": {"column": "x", "value": 0.1},
    "not_equal": {"column": "x", "operator": "!=", "value": 0.1},
    "at_most": {"column": "x", "operator": "<=", "value": 0.1},
    "above": {"column": "x", "operator": ">", "value": 0.1},
    "in": {"column": "x", "operator": "IN", "value": [0.1, 2.5]},
    "text": {"column": "x", "value": "0.1"},
}


@pytest.mark.services
@pytest.mark.parametrize("service", ["postgres_service", "mysql_service", "mariadb_service"])
@pytest.mark.parametrize("at_source", [False, True])
def test_a_filter_on_a_float_column_selects_duckdb_s_rows(
    service: str,
    at_source: bool,  # noqa: FBT001
    request: pytest.FixtureRequest,
    make_executor: Callable[[Config], CheckExecutor],
) -> None:
    """`x = 0.1` on a Postgres `real` or a MySQL `FLOAT` selects the rows of 0.1, as in DuckDB.

    https://github.com/ottogroup/koality/issues/702
    """
    setup = request.getfixturevalue(service).database_setup
    execute = "postgres_execute" if service == "postgres_service" else "mysql_execute"
    statements = (
        "DROP TABLE IF EXISTS prices",
        f"CREATE TABLE prices (d DATE, x {'REAL' if service == 'postgres_service' else 'FLOAT'})",
        (
            "INSERT INTO prices VALUES "
            "('2024-01-10', 0.1), ('2024-01-10', 0.1), ('2024-01-10', 0.5), ('2024-01-10', 2.5), ('2024-01-10', 0.05)"
        ),
    )
    conn = _connect(setup)
    try:
        for statement in statements:
            conn.execute(f"CALL {execute}('src', {sql_literal(statement)})")
        assert conn.execute("SELECT typeof(x) FROM src.prices LIMIT 1").fetchall() == [("FLOAT",)]
    finally:
        conn.close()

    values = _values_per_filter(setup, "prices", FLOAT_FILTERS, make_executor, at_source=at_source)

    assert values == {"equal": 2.0, "not_equal": 3.0, "at_most": 3.0, "above": 2.0, "in": 3.0, "text": 2.0}


@pytest.mark.services
@pytest.mark.parametrize("at_source", [False, True])
def test_a_filter_on_a_postgres_enum_column_selects_duckdb_s_rows(
    at_source: bool,  # noqa: FBT001
    postgres_service: Service,
    make_executor: Callable[[Config], CheckExecutor],
) -> None:
    """`=`, `!=` and a one-value `IN` on an ENUM don't stop the run (https://github.com/ottogroup/koality/issues/705)."""
    setup = postgres_service.database_setup
    statements = (
        "DROP TABLE IF EXISTS orders_enum",
        "DROP TYPE IF EXISTS order_status",
        "CREATE TYPE order_status AS ENUM ('open', 'shipped')",
        "CREATE TABLE orders_enum (d DATE, status order_status)",
        (
            "INSERT INTO orders_enum VALUES "
            "('2024-01-10', 'open'), ('2024-01-10', 'open'), ('2024-01-10', 'shipped'), ('2024-01-10', NULL)"
        ),
    )
    conn = _connect(setup)
    try:
        for statement in statements:
            conn.execute(f"CALL postgres_execute('src', {sql_literal(statement)})")
    finally:
        conn.close()
    filters = {
        "equal": {"column": "status", "value": "open"},
        "identifier": {"column": "status", "value": "open", "type": "identifier"},
        "not_equal": {"column": "status", "operator": "!=", "value": "open"},
        "in": {"column": "status", "operator": "IN", "value": ["open"]},
        "in_two": {"column": "status", "operator": "IN", "value": ["open", "shipped"]},
        "above": {"column": "status", "operator": ">", "value": "open"},
        "like": {"column": "status", "operator": "LIKE", "value": "op%"},
        "null": {"column": "status", "value": None},
    }

    values = _values_per_filter(setup, "orders_enum", filters, make_executor, at_source=at_source)

    assert values == {
        "equal": 2.0,
        "identifier": 2.0,
        "not_equal": 1.0,
        "in": 2.0,
        "in_two": 3.0,
        "above": 1.0,
        "like": 2.0,
        "null": 1.0,
    }


@pytest.mark.services
@pytest.mark.parametrize("at_source", [False, True])
def test_a_text_filter_on_a_postgres_citext_or_char_column_selects_duckdb_s_rows(
    at_source: bool,  # noqa: FBT001
    postgres_service: Service,
    make_executor: Callable[[Config], CheckExecutor],
) -> None:
    """A Postgres citext compares case-insensitively and character(n) without trailing blanks there, not in DuckDB.

    https://github.com/ottogroup/koality/issues/706
    """
    setup = postgres_service.database_setup
    statements = (
        "CREATE EXTENSION IF NOT EXISTS citext",
        "DROP TABLE IF EXISTS states",
        "DROP DOMAIN IF EXISTS short_code",
        "DROP DOMAIN IF EXISTS code",
        "CREATE DOMAIN code AS character(5)",
        # A domain over a domain
        "CREATE DOMAIN short_code AS code",
        'CREATE TABLE states (d DATE, ci citext, c char(5), "Code" short_code)',
        (
            "INSERT INTO states VALUES ('2024-01-10', 'ok', 'ok', 'ok'), ('2024-01-10', 'OK', 'ok', 'ok'), "
            "('2024-01-10', 'Ok', 'ok', 'ok'), ('2024-01-10', 'cancelled', 'no', 'no'), ('2024-01-10', 'a', 'no', 'no')"
        ),
    )
    conn = _connect(setup)
    try:
        for statement in statements:
            conn.execute(f"CALL postgres_execute('src', {sql_literal(statement)})")
    finally:
        conn.close()
    filters = {
        "ci_equal": {"column": "ci", "value": "ok"},
        "ci_not_equal": {"column": "ci", "operator": "!=", "value": "ok"},
        "ci_at_least": {"column": "ci", "operator": ">=", "value": "b"},
        "ci_like": {"column": "ci", "operator": "LIKE", "value": "ok%"},
        "ci_not_in": {"column": "ci", "operator": "NOT IN", "value": ["ok"]},
        "c_equal": {"column": "c", "value": "ok "},
        "c_not_equal": {"column": "c", "operator": "!=", "value": "ok "},
        "c_in": {"column": "c", "operator": "IN", "value": ["ok ", "x"]},
        "c_like": {"column": "c", "operator": "LIKE", "value": "ok"},
        "domain_not_equal": {"column": '"Code"', "operator": "!=", "value": "ok "},
    }

    values = _values_per_filter(setup, "states", filters, make_executor, at_source=at_source)

    # DuckDB's: 'ok' alone; the four others; 'cancelled' and 'ok' at or after 'b' by bytes; 'ok' alone; the four others;
    # no 'ok ' (Postgres sends 'ok' for 'ok   ') and so every row for !=
    assert values == {
        "ci_equal": 1.0,
        "ci_not_equal": 4.0,
        "ci_at_least": 2.0,
        "ci_like": 1.0,
        "ci_not_in": 4.0,
        "c_equal": "no rows",
        "c_not_equal": 5.0,
        "c_in": "no rows",
        "c_like": 3.0,
        "domain_not_equal": 5.0,
    }
