# Copyright (c) 2026 koality maintainers
"""Unit tests for declaring DuckDB extensions in a config."""

import duckdb
import pytest
from pydantic import ValidationError

from koality.extensions import ExtensionError, load_extensions
from koality.models import Config, ExtensionConfig

pytestmark = pytest.mark.unit


def _config(**fields: object) -> Config:
    return Config.model_validate(
        {"name": "x", "database_setup": "", "database_accessor": "", "defaults": {}, "check_bundles": [], **fields},
    )


def test_extensions_default_to_empty() -> None:
    """Without `extensions`, nothing is installed or loaded, and DuckDB's extension directory is used."""
    config = _config()

    assert config.extensions == []
    assert config.extension_directory is None


def test_extension_as_name_or_mapping() -> None:
    """An extension is written as its name, or as a mapping with the repository to install it from."""
    config = _config(
        extensions=["httpfs", {"name": "bigquery", "repository": "community"}],
        extension_directory="/opt/duckdb/extensions",
    )

    assert config.extensions == [
        ExtensionConfig(name="httpfs"),
        ExtensionConfig(name="bigquery", repository="community"),
    ]
    assert config.extension_directory == "/opt/duckdb/extensions"


@pytest.mark.parametrize(
    "extensions",
    [
        "httpfs",
        ["http fs"],
        ["httpfs; DROP TABLE x"],
        [{"name": "bigquery", "repo": "community"}],
        [{"name": "bigquery", "repository": ""}],
        [{"repository": "community"}],
    ],
)
def test_invalid_extensions_are_rejected(extensions: object) -> None:
    """An extension list must be a list of names (letters, digits, underscores) or mappings with known keys."""
    with pytest.raises(ValidationError):
        _config(extensions=extensions)


class _Installing:
    """A connection that records how extensions are installed, and has none installed."""

    def __init__(self) -> None:
        self.installs: list[tuple[str, dict]] = []

    def execute(self, sql: str, *args: object) -> "_Installing":  # noqa: ARG002
        return self

    def fetchall(self) -> list:
        return []

    def install_extension(self, name: str, **options: object) -> None:
        self.installs.append((name, options))

    def load_extension(self, name: str) -> None:
        pass


@pytest.mark.parametrize(
    ("repository", "options"),
    [
        ("community", {"repository": "community"}),
        # AWS's repository host, which DuckDB knows (https://github.com/ottogroup/koality/issues/189)
        ("aws.amazon.com", {"repository": "aws.amazon.com"}),
        ("https://mirror.example.com/duckdb", {"repository_url": "https://mirror.example.com/duckdb"}),
        ("./repository", {"repository_url": "./repository"}),
        (".", {"repository_url": "."}),
        ("..", {"repository_url": ".."}),
    ],
)
def test_a_repository_name_or_host_is_installed_from_by_name_a_url_or_path_by_url(
    repository: str,
    options: dict,
) -> None:
    """A name or host has no `:` or `/`; a URL or path has, or is `.` or `..`."""
    client = _Installing()

    load_extensions(client, [ExtensionConfig(name="athena", repository=repository)])  # ty: ignore[invalid-argument-type]

    assert client.installs == [("athena", {"force_install": False, **options})]


class _Installed(_Installing):
    """A connection with installed copies of athena: (installed_from, whether it's a user-provided repository)."""

    def __init__(self, *installs: tuple[str, bool], install_mode: str = "REPOSITORY") -> None:
        super().__init__()
        self.installed = [("athena", [], repository, user_provided) for repository, user_provided in installs]
        self.install_mode = install_mode
        self.rows: list = []
        self.loads: list[str] = []

    def execute(self, sql: str, *args: object) -> "_Installed":  # noqa: ARG002
        if sql.startswith("LOAD"):
            self.loads.append(sql)
        if "prefix" in sql:
            self.rows = [
                ("core", "http://extensions.duckdb.org"),
                ("core_nightly", "http://nightly-extensions.duckdb.org"),
            ]
        elif "WHERE" not in sql:
            # The extensions' names and aliases
            self.rows = [row[:2] for row in self.installed]
        elif "duckdb_extension_repositories" in sql:
            # The load's query, with whether each is from a user-provided repository
            self.rows = self.installed
        else:
            self.rows = [(*row[:2], self.install_mode, row[2]) for row in self.installed]
        return self

    def fetchall(self) -> list:
        return self.rows

    def load_extension(self, name: str) -> None:
        self.loads.append(f"LOAD {name}")


@pytest.mark.parametrize(
    ("repository", "installs", "load"),
    [
        ("aws.amazon.com", [("aws.amazon.com", True)], "LOAD ATHENA FROM 'aws.amazon.com'"),
        (None, [("aws.amazon.com", True)], "LOAD ATHENA FROM 'aws.amazon.com'"),
        # Reinstalled from a mirror with --force: the copy outside the repository's directory
        (
            "https://mirror.example.com",
            [("aws.amazon.com", True), ("https://mirror.example.com", False)],
            "LOAD ATHENA",
        ),
        ("AWS.amazon.com", [("core", False), ("aws.amazon.com", True)], "LOAD ATHENA FROM 'aws.amazon.com'"),
        ("core", [("core", False)], "LOAD ATHENA"),
        # Not another repository's copy, unless the config names none
        ("https://mirror.example.com", [("aws.amazon.com", True)], "LOAD ATHENA"),
    ],
    ids=["the configured one", "the only one", "another copy", "the configured one of two", "core", "not another's"],
)
def test_an_extension_from_a_user_provided_repository_is_loaded_from_it(
    repository: str | None,
    installs: list[tuple[str, bool]],
    load: str,
) -> None:
    """DuckDB installs it into the repository's own directory, which a plain LOAD doesn't search.

    https://github.com/ottogroup/koality/issues/582
    """
    client = _Installed(*installs)

    load_extensions(client, [ExtensionConfig(name="ATHENA", repository=repository)])  # ty: ignore[invalid-argument-type]

    assert client.loads == [load]


@pytest.mark.parametrize(
    ("repository", "installed_from", "installs"),
    [
        # e.g. DuckDB's autoinstall from core, while the config names core_nightly for a fix not released yet
        ("core_nightly", "core", [("athena", {"force_install": True, "repository": "core_nightly"})]),
        ("core", "core_nightly", [("athena", {"force_install": True, "repository": "core"})]),
        ("./repository", "core", [("athena", {"force_install": True, "repository_url": "./repository"})]),
        ("core", "core", []),
        ("Core", "core", []),
        # DuckDB records an install from a repository's URL by its name
        ("http://extensions.duckdb.org/", "core", []),
        ("HTTPS://Extensions.duckdb.org", "core", []),
        ("./repository", "./repository", []),
        # Without a repository in the config, or not known where from, it's kept
        (None, "core_nightly", []),
        ("core_nightly", "", []),
    ],
)
def test_an_extension_installed_from_another_repository_is_reinstalled_from_the_configured_one(
    repository: str | None,
    installed_from: str,
    installs: list,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A config's repository isn't left unused because DuckDB installed the extension from another one."""
    client = _Installed((installed_from, False))

    with caplog.at_level("INFO", logger="koality.extensions"):
        (status,) = load_extensions(client, [ExtensionConfig(name="athena", repository=repository)])  # ty: ignore[invalid-argument-type]

    assert client.installs == installs
    assert status.installed == bool(installs)
    message = f"Reinstalling DuckDB extension 'athena' from {repository}, as configured: it was installed from "
    message += installed_from
    assert (message in caplog.text) == bool(installs)


def test_an_extension_built_into_duckdb_is_not_reinstalled_from_the_configured_repository() -> None:
    """A built-in extension (e.g. parquet) can't be installed from a repository."""
    client = _Installed(("", False), install_mode="STATICALLY_LINKED")

    load_extensions(client, [ExtensionConfig(name="athena", repository="core_nightly")])  # ty: ignore[invalid-argument-type]

    assert client.installs == []


def test_an_extension_declared_with_and_without_a_repository_is_installed_from_it_once() -> None:
    """Loaded once, the repository's build: not first the installed one, which a reinstall wouldn't replace."""
    client = _Installing()
    extensions = [ExtensionConfig(name="mysql"), ExtensionConfig(name="MYSQL", repository="core_nightly")]

    (status,) = load_extensions(client, [*extensions, ExtensionConfig(name="mysql", repository="Core_Nightly")])  # ty: ignore[invalid-argument-type]

    assert client.installs == [("MYSQL", {"force_install": False, "repository": "core_nightly"})]
    assert status.extension == extensions[1]


@pytest.mark.parametrize("alias", ["sqlite", "sqlite_scanner"])
def test_an_extension_declared_with_two_repositories_is_rejected(alias: str) -> None:
    """Each would reinstall it over the other's on every run, also under another of its names (by DuckDB's)."""
    extensions = [ExtensionConfig(name="sqlite", repository="core"), ExtensionConfig(name=alias, repository="nightly")]

    with pytest.raises(ExtensionError, match=f"'{alias}' is declared with two repositories, core and nightly"):
        load_extensions(duckdb.connect(), extensions)
    if alias == "sqlite":
        with pytest.raises(ValidationError, match="'sqlite' is declared with two repositories, core and nightly"):
            _config(extensions=[extension.model_dump() for extension in extensions])


class _Failing(_Installed):
    """A connection with athena installed from core, whose installs fail with `error`."""

    def __init__(self, error: Exception) -> None:
        super().__init__(("core", False))
        self.error = error

    def install_extension(self, name: str, **options: object) -> None:  # noqa: ARG002
        raise self.error


def test_a_run_that_cannot_reinstall_an_extension_loads_the_installed_copy(caplog: pytest.LogCaptureFixture) -> None:
    """Offline, as before koality reinstalled from the config's repository; `koality setup` fails, as does a stop."""
    nightly = [ExtensionConfig(name="athena", repository="core_nightly")]
    client = _Failing(duckdb.IOException("offline"))

    with caplog.at_level("WARNING", logger="koality.extensions"):
        (status,) = load_extensions(client, nightly)  # ty: ignore[invalid-argument-type]

    assert not status.installed
    assert client.loads == ["LOAD athena"]
    assert "Loading DuckDB extension 'athena' installed from core instead: Could not install" in caplog.text
    with pytest.raises(ExtensionError, match="offline"):
        load_extensions(client, nightly, reinstall_required=True)  # ty: ignore[invalid-argument-type]
    with pytest.raises(ExtensionError, match="Interrupted"):
        load_extensions(_Failing(duckdb.InterruptException("Interrupted")), nightly)  # ty: ignore[invalid-argument-type]
