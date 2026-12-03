# Copyright (c) 2026 koality maintainers
"""Unit tests for declaring DuckDB extensions in a config."""

import pytest
from pydantic import ValidationError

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
