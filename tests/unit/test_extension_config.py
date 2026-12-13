# Copyright (c) 2026 koality maintainers
"""Unit tests for declaring DuckDB extensions in a config."""

import pytest
from pydantic import ValidationError

from koality.extensions import load_extensions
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

    def __init__(self, *installs: tuple[str, bool]) -> None:
        super().__init__()
        self.installed = [("athena", [], repository, user_provided) for repository, user_provided in installs]
        self.rows: list = []
        self.loads: list[str] = []

    def execute(self, sql: str, *args: object) -> "_Installed":  # noqa: ARG002
        if sql.startswith("LOAD"):
            self.loads.append(sql)
        # The install mode's query, or the load's with the repositories
        repositories = "duckdb_extension_repositories" in sql
        self.rows = [row if repositories else (*row[:2], "REPOSITORY") for row in self.installed]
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
