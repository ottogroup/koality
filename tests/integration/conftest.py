# Copyright (c) 2026 koality maintainers
"""Pytest fixtures for integration tests."""

import gc
import itertools
from collections.abc import Iterator

import duckdb
import pytest

import koality.backends

_TESTS_RUN = itertools.count(1)


def pytest_runtest_teardown() -> None:
    """Collect the executors kept in reference cycles every 20 tests, with their DuckDB connections' threads.

    An executor in a cycle lives until a full collection, which a large heap rarely gets, and its connection's dozens of
    threads with it: a process (an xdist worker) reached macOS's 4,096 threads, where starting another fails. koality's
    own cycles are gone (https://github.com/ottogroup/koality/issues/943); those the tests make (e.g. `pytest.raises`'
    `ExceptionInfo`, a method replaced on an instance) still keep executors they don't close, up to about 2,000 threads
    on Python 3.14t without this (https://github.com/ottogroup/koality/issues/954).
    """
    if next(_TESTS_RUN) % 20 == 0:
        gc.collect()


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
