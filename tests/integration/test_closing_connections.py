# Copyright (c) 2026 koality maintainers
"""tests/conftest.py closes the DuckDB connections a test made after it, and only those.

A connection a test leaves open may be kept in a reference cycle, with its dozens of threads, until a garbage
collection (https://github.com/ottogroup/koality/issues/954). One of a fixture of a broader scope, or one a koality
module keeps for the process, other tests use.
"""

import shutil
import subprocess
import sys
from pathlib import Path

import pytest

pytestmark = pytest.mark.integration

TESTS = """
import duckdb
import pytest

from koality import utils
from koality.extensions import connect

MADE = []


@pytest.fixture(scope="session")
def session_connection():
    return duckdb.connect()


@pytest.fixture(scope="module")
def module_connection():
    return duckdb.connect()


def test_making_connections(request):
    MADE.append(duckdb.connect())
    MADE.append(connect())
    MADE.append(request.getfixturevalue("session_connection"))
    MADE.append(request.getfixturevalue("module_connection"))
    utils._in_duckdb("SELECT 1", [])


def test_after_it():
    own, koalitys, session, module = MADE
    for closed in (own, koalitys):
        with pytest.raises(duckdb.ConnectionException):
            closed.execute("SELECT 1")
    for kept in (session, module, utils._zone_connection[1]):
        assert kept.execute("SELECT 1").fetchone() == (1,)
"""


def test_a_test_s_connections_are_closed_after_it_but_not_others(tmp_path: Path) -> None:
    """A test's own and its executors' are closed; a session or module fixture's and koality's process-wide aren't.

    The conftest isn't the rootdir's, as in the repository: pytest calls its hooks only for the nodes below it, not
    for a session-scoped fixture's setup.
    """
    (tmp_path / "pytest.ini").write_text("[pytest]\n")
    (tmp_path / "tests").mkdir()
    shutil.copy(Path(__file__).parents[1] / "conftest.py", tmp_path / "tests" / "conftest.py")
    (tmp_path / "tests" / "test_connections.py").write_text(TESTS)

    result = subprocess.run(
        [sys.executable, "-m", "pytest", "-p", "no:cacheprovider", "-p", "no:xdist", "-q", "tests"],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 0, result.stdout + result.stderr
    assert "2 passed" in result.stdout
