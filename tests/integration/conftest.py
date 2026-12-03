# Copyright (c) 2026 koality maintainers
"""Pytest fixtures for integration tests."""

from collections.abc import Iterator

import duckdb
import pytest

import koality.backends


@pytest.fixture
def duckdb_client() -> Iterator[duckdb.DuckDBPyConnection]:
    """Create an in-memory DuckDB connection for testing."""
    conn = duckdb.connect(database=":memory:")
    yield conn
    conn.close()


@pytest.fixture
def registry() -> Iterator[None]:
    """Restore the backend registry after a test registers its own backends."""
    saved = dict(koality.backends._BACKENDS)  # noqa: SLF001
    yield
    koality.backends._BACKENDS.clear()  # noqa: SLF001
    koality.backends._BACKENDS.update(saved)  # noqa: SLF001


@pytest.fixture
def no_installed_plugins(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep backend plugins installed in the environment out of a test."""
    monkeypatch.setattr(koality.backends, "_entry_points_loaded", True)
