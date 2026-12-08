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
