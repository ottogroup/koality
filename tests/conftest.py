# Copyright (c) 2026 koality maintainers
"""Pytest fixtures for all tests."""

import contextlib
import os
import sys
import weakref
from collections.abc import Iterator
from pathlib import Path

import duckdb
import pytest

import koality
import koality.extensions

_connect = duckdb.connect
_KOALITY = f"{Path(koality.__file__).parent}{os.sep}"
_KOALITY_CONNECT = koality.extensions.__file__
#: The DuckDB connections the running test made, which `_close_connections` closes after it; None outside a test's own
#: code and fixtures
_made: list[weakref.ref[duckdb.DuckDBPyConnection]] | None = None


def _connect_kept(*args: object, **kwargs: object) -> duckdb.DuckDBPyConnection:
    """Return `duckdb.connect(...)`'s connection, kept for `_close_connections` if the test's own or an executor's.

    Not a connection a koality module keeps for the process (e.g. `koality.comparison`'s), which later tests use.
    """
    connection = _connect(*args, **kwargs)  # ty: ignore[invalid-argument-type]
    made = _made
    caller = sys._getframe(1).f_code.co_filename  # noqa: SLF001
    if made is not None and (not caller.startswith(_KOALITY) or caller == _KOALITY_CONNECT):
        made.append(weakref.ref(connection))
    return connection


@pytest.fixture(autouse=True)
def _close_connections() -> Iterator[None]:
    """Close the DuckDB connections a test made (its own, its executors') after it, with their threads.

    One the test leaves open, e.g. that of an executor it doesn't close, may be kept in a reference cycle the test made
    (`pytest.raises`' `ExceptionInfo`, a method replaced on an instance) until a full garbage collection, and its
    in-memory database's dozens of threads with it: a process (an xdist worker) reached macOS's 4,096 threads, where
    starting another fails (https://github.com/ottogroup/koality/issues/954). Closing a connection again does nothing.
    """
    global _made  # noqa: PLW0603
    made: list[weakref.ref[duckdb.DuckDBPyConnection]] = []
    _made = made
    duckdb.connect = _connect_kept  # ty: ignore[invalid-assignment]
    try:
        yield
    finally:
        duckdb.connect = _connect
        _made = None
        for kept in made:
            connection = kept()
            if connection is not None:
                with contextlib.suppress(duckdb.Error):
                    connection.close()


class _BroaderFixtures:
    """Keeps the connections a fixture of a broader scope than a test's makes open: other tests use them.

    A plugin, as pytest calls a conftest's `pytest_fixture_setup` only for fixtures of the nodes below its directory,
    not for a session-scoped one (the session's), e.g. one a test sets up with `request.getfixturevalue`.
    """

    @pytest.hookimpl(hookwrapper=True)
    def pytest_fixture_setup(self, fixturedef: "pytest.FixtureDef") -> Iterator[None]:
        """Set up the fixture without keeping its connections if its scope is broader than a test's."""
        global _made  # noqa: PLW0603
        if fixturedef.scope == "function":
            yield
            return
        made, _made = _made, None
        try:
            yield
        finally:
            _made = made


def pytest_configure(config: pytest.Config) -> None:
    """Register `_BroaderFixtures`."""
    config.pluginmanager.register(_BroaderFixtures())
