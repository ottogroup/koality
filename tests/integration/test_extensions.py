# Copyright (c) 2026 koality maintainers
"""Integration tests for installing and loading declared DuckDB extensions, and `koality setup`.

Installing the sqlite extension downloads it from DuckDB's repository (the sanctioned exception to "no external
services", as in the contract suite), and AWS's athena from aws.amazon.com; those tests are skipped when that's
impossible. The error tests use an unreachable repository and run offline.
"""

import functools
import http.server
import threading
from collections.abc import Iterator
from pathlib import Path

import duckdb
import pytest
import yaml
from click.testing import CliRunner

from koality.cli import EXIT_ERROR, EXIT_OK, cli
from koality.executor import CheckExecutor
from koality.extensions import ExtensionError, connect, interrupt_connections, load_extensions
from koality.models import Config, ExtensionConfig

pytestmark = pytest.mark.integration

# Nothing listens on port 9 (discard), so downloading from it fails at once
UNREACHABLE_REPOSITORY = "http://127.0.0.1:9"


def _install_sqlite(extension_directory: Path) -> None:
    """Install the sqlite extension into `extension_directory`, or skip the test if it can't be downloaded."""
    duckdb_client = connect(str(extension_directory))
    try:
        load_extensions(duckdb_client, [ExtensionConfig(name="sqlite")])
    except ExtensionError as e:
        pytest.skip(f"DuckDB's sqlite extension can't be downloaded: {e}")
    finally:
        duckdb_client.close()


def _loaded(duckdb_client: duckdb.DuckDBPyConnection, name: str) -> bool:
    rows = duckdb_client.execute(
        "SELECT loaded FROM duckdb_extensions() WHERE extension_name = ?",
        [name],
    ).fetchall()
    return rows == [(True,)]


def _config(extensions: list, extension_directory: Path, database_setup: str = "SELECT 1") -> Config:
    return Config.model_validate(
        {
            "name": "extensions",
            "extensions": extensions,
            "extension_directory": str(extension_directory),
            "database_setup": database_setup,
            "database_accessor": "",
            "defaults": {},
            "check_bundles": [],
        },
    )


def test_executor_loads_extensions_before_database_setup(tmp_path: Path) -> None:
    """Declared extensions are installed into extension_directory and loaded before database_setup runs."""
    extension_directory = tmp_path / "extensions"
    _install_sqlite(extension_directory)
    source = tmp_path / "source.db"

    # database_setup attaches a SQLite file, which needs the extension loaded
    executor = CheckExecutor(_config(["sqlite"], extension_directory, f"ATTACH '{source}' AS src (TYPE sqlite)"))

    assert _loaded(executor.duckdb_client, "sqlite_scanner")
    assert executor.database_provider is None
    assert executor.duckdb_client.execute(
        "SELECT type FROM duckdb_databases() WHERE database_name = 'src'",
    ).fetchall() == [("sqlite",)]
    executor.duckdb_client.close()


def test_installed_extensions_are_loaded_without_network(tmp_path: Path) -> None:
    """An extension already in extension_directory is only loaded: its repository is never contacted."""
    extension_directory = tmp_path / "extensions"
    _install_sqlite(extension_directory)

    # Installing from this repository would fail, so the run must not try to
    executor = CheckExecutor(
        _config([{"name": "sqlite", "repository": UNREACHABLE_REPOSITORY}], extension_directory),
    )

    assert _loaded(executor.duckdb_client, "sqlite_scanner")
    executor.duckdb_client.close()


def test_extension_from_a_user_provided_repository(tmp_path: Path) -> None:
    """An extension from a repository DuckDB installs into its own directory loads, then and in a later run.

    DuckDB installs AWS's athena into the extension directory's repositories/aws.amazon.com/, where a plain LOAD
    doesn't look (https://github.com/ottogroup/koality/issues/582). Downloads it from AWS; skipped when impossible.
    """
    extension_directory = str(tmp_path / "extensions")
    athena = ExtensionConfig(name="athena", repository="aws.amazon.com")
    for run in ("installs", "loads"):
        duckdb_client = connect(extension_directory)
        try:
            (status,) = load_extensions(duckdb_client, [athena])
            assert status.installed == (run == "installs")
            assert _loaded(duckdb_client, "athena")
        except ExtensionError as e:
            if str(e).startswith("Could not install"):
                pytest.skip(f"AWS's athena extension can't be downloaded: {e}")
            raise
        finally:
            duckdb_client.close()


def test_extension_that_cannot_be_installed(tmp_path: Path) -> None:
    """A missing extension that can't be downloaded fails with its name, repository and how to install it offline."""
    config = _config([{"name": "missing_ext", "repository": UNREACHABLE_REPOSITORY}], tmp_path / "extensions")

    with pytest.raises(ExtensionError) as excinfo:
        CheckExecutor(config)

    message = str(excinfo.value)
    assert f"Could not install DuckDB extension 'missing_ext' from {UNREACHABLE_REPOSITORY}" in message
    assert "koality setup" in message


def test_force_install_skips_extensions_built_into_duckdb(tmp_path: Path) -> None:
    """Reinstalling never downloads an extension built into DuckDB, such as parquet."""
    duckdb_client = connect(str(tmp_path / "extensions"))

    (status,) = load_extensions(
        duckdb_client,
        [ExtensionConfig(name="parquet", repository=UNREACHABLE_REPOSITORY)],
        force_install=True,
    )

    assert not status.installed
    assert _loaded(duckdb_client, "parquet")
    duckdb_client.close()


def test_extension_that_cannot_be_loaded(tmp_path: Path) -> None:
    """An installed extension that doesn't load (damaged, or for another DuckDB version) names the DuckDB version."""
    duckdb_client = connect(str(tmp_path / "extensions"))
    ((extension_directory, version, platform),) = duckdb_client.execute(
        "SELECT current_setting('extension_directory'), library_version, (SELECT platform FROM pragma_platform()) "
        "FROM pragma_version()",
    ).fetchall()
    platform_directory = Path(extension_directory) / version / platform
    platform_directory.mkdir(parents=True)
    (platform_directory / "damaged.duckdb_extension").write_bytes(b"not an extension" * 256)

    with pytest.raises(ExtensionError) as excinfo:
        load_extensions(duckdb_client, [ExtensionConfig(name="damaged")])

    message = str(excinfo.value)
    assert f"Could not load DuckDB extension 'damaged' with DuckDB {duckdb.__version__}" in message
    assert "koality setup --force" in message
    duckdb_client.close()


@pytest.fixture
def http_directory(tmp_path: Path) -> Iterator[tuple[Path, str]]:
    """Serve a directory over HTTP on localhost; yield it and its base URL."""
    directory = tmp_path / "served"
    directory.mkdir()
    handler = functools.partial(http.server.SimpleHTTPRequestHandler, directory=str(directory))
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield directory, f"http://127.0.0.1:{server.server_address[1]}"
    server.shutdown()
    server.server_close()


def test_config_reads_over_httpfs_without_install_in_database_setup(
    tmp_path: Path,
    http_directory: tuple[Path, str],
) -> None:
    """With httpfs declared in `extensions`, database_setup can read files over HTTP without INSTALL/LOAD."""
    directory, base_url = http_directory
    duckdb.execute(f"COPY (SELECT DATE '2024-01-01' AS d FROM range(3)) TO '{directory / 'orders.parquet'}'")  # noqa: S608
    extension_directory = tmp_path / "extensions"
    duckdb_client = connect(str(extension_directory))
    try:
        load_extensions(duckdb_client, [ExtensionConfig(name="httpfs")])
    except ExtensionError as e:
        pytest.skip(f"DuckDB's httpfs extension can't be downloaded: {e}")
    finally:
        duckdb_client.close()
    config = Config.model_validate(
        {
            "name": "httpfs",
            "extensions": ["httpfs"],
            "extension_directory": str(extension_directory),
            "database_setup": f"CREATE VIEW orders AS SELECT * FROM read_parquet('{base_url}/orders.parquet')",  # noqa: S608
            "database_accessor": "",
            "defaults": {"filters": {"d": {"column": "d", "value": "2024-01-01", "type": "date"}}},
            "check_bundles": [
                {
                    "name": "orders",
                    "checks": [
                        {"check_type": "CountCheck", "table": "orders", "check_column": "*", "lower_threshold": 1},
                    ],
                },
            ],
        },
    )
    executor = CheckExecutor(config)

    results = executor.run()

    assert _loaded(executor.duckdb_client, "httpfs")
    assert [result["VALUE"] for result in results] == [3]
    executor.duckdb_client.close()


def _setup_config(tmp_path: Path, extensions: list, database_setup: str = "") -> Path:
    config_path = tmp_path / "checks.yaml"
    # Dumped rather than written by hand, so paths (with backslashes on Windows) are quoted correctly
    config = {
        "name": "setup",
        "extensions": extensions,
        "extension_directory": str(tmp_path / "extensions"),
        "database_setup": database_setup,
        "database_accessor": "",
        "defaults": {"filters": {"d": {"column": "d", "value": "2024-01-01", "type": "date"}}},
        "check_bundles": [
            {
                "name": "orders",
                "checks": [
                    {"check_type": "CountCheck", "table": "src.orders", "check_column": "*", "lower_threshold": 1},
                ],
            },
        ],
    }
    config_path.write_text(yaml.safe_dump(config))
    return config_path


def test_setup_then_offline_run(tmp_path: Path) -> None:
    """`koality setup` installs the extensions; `koality run` then loads them without network access."""
    runner = CliRunner()
    setup_config = _setup_config(tmp_path, ["sqlite"])

    first = runner.invoke(cli, ["setup", "--config_path", str(setup_config)])
    if first.exit_code != EXIT_OK:
        pytest.skip(f"DuckDB's sqlite extension can't be downloaded: {first.output}")
    second = runner.invoke(cli, ["setup", "--config_path", str(setup_config)])

    assert first.output.startswith("sqlite: Installed, loads with DuckDB")
    assert (second.exit_code, second.output.split(",")[0]) == (EXIT_OK, "sqlite: Already installed")

    source = tmp_path / "source.db"
    database_setup = f"ATTACH '{source}' AS src (TYPE sqlite); CREATE TABLE src.orders AS SELECT DATE '2024-01-01' AS d"
    # The run can't reach this repository, so it works only because the extension is already installed
    run_config = _setup_config(tmp_path, [{"name": "sqlite", "repository": UNREACHABLE_REPOSITORY}], database_setup)
    result = runner.invoke(cli, ["run", "--config_path", str(run_config)])

    assert result.exit_code == EXIT_OK, result.output


def test_setup_fails_when_an_extension_cannot_be_installed(tmp_path: Path) -> None:
    """`koality setup` exits with 2 and names the extension it could not install."""
    config_path = _setup_config(tmp_path, [{"name": "missing_ext", "repository": UNREACHABLE_REPOSITORY}])

    result = CliRunner().invoke(cli, ["setup", "--config_path", str(config_path)])

    assert result.exit_code == EXIT_ERROR
    assert "Could not install DuckDB extension 'missing_ext'" in result.output
    assert "Check the extension's name and repository, and that the repository can be reached." in result.output


def test_setup_without_extensions(tmp_path: Path) -> None:
    """A config without extensions has nothing to set up."""
    config_path = _setup_config(tmp_path, [])

    result = CliRunner().invoke(cli, ["setup", "--config_path", str(config_path)])

    assert (result.exit_code, result.output) == (EXIT_OK, f"Configuration '{config_path}' declares no extensions.\n")


def test_setup_with_invalid_config(tmp_path: Path) -> None:
    """An invalid config exits with 2 without installing anything."""
    config_path = _setup_config(tmp_path, ["http fs"])

    result = CliRunner().invoke(cli, ["setup", "--config_path", str(config_path)])

    assert result.exit_code == EXIT_ERROR
    assert "is invalid" in result.output
    assert not (tmp_path / "extensions").exists()


def test_extensions_install_then_offline_run(tmp_path: Path) -> None:
    """`koality extensions install` needs no configuration; a run then loads the extension without network access.

    https://github.com/ottogroup/koality/issues/384
    """
    runner = CliRunner()
    directory = tmp_path / "extensions"
    install = ["extensions", "install", "sqlite@core", "json", "--extension_directory", str(directory)]

    first = runner.invoke(cli, install)
    if first.exit_code == EXIT_ERROR and "Could not install DuckDB extension 'sqlite'" in first.output:
        pytest.skip(f"DuckDB's sqlite extension can't be downloaded: {first.output}")
    assert first.exit_code == EXIT_OK, first.output
    listed = runner.invoke(cli, ["extensions", "list", "--extension_directory", str(directory)])

    assert first.output.splitlines()[0].startswith("sqlite: Installed from core, loads with DuckDB")
    assert first.output.splitlines()[1].startswith("json: Already installed")
    assert listed.exit_code == EXIT_OK
    assert "json: " in listed.output
    assert "built in" in listed.output
    assert any(line.startswith("sqlite_scanner: ") and line.endswith(", core") for line in listed.output.splitlines())

    source = tmp_path / "source.db"
    database_setup = f"ATTACH '{source}' AS src (TYPE sqlite); CREATE TABLE src.orders AS SELECT DATE '2024-01-01' AS d"
    run_config = tmp_path / "checks.yaml"
    run_config.write_text(
        yaml.safe_dump(
            {
                "name": "extensions",
                # Unreachable: the run works only because the extension is already installed
                "extensions": [{"name": "sqlite", "repository": UNREACHABLE_REPOSITORY}],
                "extension_directory": str(directory),
                "database_setup": database_setup,
                "database_accessor": "",
                "defaults": {},
                "check_bundles": [],
            },
        ),
    )
    result = runner.invoke(cli, ["run", "--config_path", str(run_config)])

    assert result.exit_code == EXIT_OK, result.output


@pytest.mark.parametrize("spec", ["bad name", "@community", "sqlite@"])
def test_extensions_install_rejects_a_malformed_name(spec: str) -> None:
    """NAME or NAME@REPOSITORY, with a name of letters, digits and underscores and a non-empty repository."""
    result = CliRunner().invoke(cli, ["extensions", "install", spec])

    assert result.exit_code == EXIT_ERROR
    assert "isn't an extension" in result.output


def test_extensions_install_fails_when_an_extension_cannot_be_installed(tmp_path: Path) -> None:
    """It exits with 2 and names the extension, as `koality setup` does."""
    result = CliRunner().invoke(
        cli,
        ["extensions", "install", f"missing_ext@{UNREACHABLE_REPOSITORY}", "--extension_directory", str(tmp_path)],
    )

    assert result.exit_code == EXIT_ERROR
    assert "Could not install DuckDB extension 'missing_ext' from http://127.0.0.1:9" in result.output


def test_extensions_list_rejects_a_missing_extension_directory(tmp_path: Path) -> None:
    """A mistyped --extension_directory is an error, rather than a list of only the extensions built into DuckDB."""
    result = CliRunner().invoke(cli, ["extensions", "list", "--extension_directory", str(tmp_path / "missing")])

    assert result.exit_code == EXIT_ERROR
    assert "does not exist" in result.output


def test_interrupt_connections() -> None:
    """Test that interrupt_connections interrupts a running query, and that a closed connection is skipped."""
    closed = connect()
    closed.close()
    duckdb_client = connect()
    errors: list[BaseException] = []

    def run_query() -> None:
        try:
            duckdb_client.execute("SELECT COUNT(*) FROM range(1000000000000) r WHERE hash(r.range) = 1").fetchall()
        except duckdb.Error as e:
            errors.append(e)

    thread = threading.Thread(target=run_query)
    thread.start()
    try:
        # Until the query runs: interrupting before it starts doesn't stop it
        while thread.is_alive() and not errors:
            interrupt_connections()
            thread.join(timeout=0.2)
    finally:
        thread.join(timeout=60)
        duckdb_client.close()
    assert not thread.is_alive()
    assert len(errors) == 1
    assert isinstance(errors[0], duckdb.InterruptException)
