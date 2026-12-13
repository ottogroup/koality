# Copyright (c) 2026 koality maintainers
"""The built distributions ship what the package promises, e.g. its `py.typed` marker."""

import os
import shutil
import subprocess
import tarfile
import tomllib
import zipfile
from pathlib import Path

import pytest
from packaging.requirements import Requirement
from packaging.version import Version

pytestmark = pytest.mark.unit

ROOT = Path(__file__).parents[2]
PYPROJECT = tomllib.loads((ROOT / "pyproject.toml").read_text())


def _uv_build() -> Requirement:
    """Return the build backend pyproject.toml requires, uv_build: a uv in its range builds with its own copy of it."""
    [requirement] = map(Requirement, PYPROJECT["build-system"]["requires"])
    assert requirement.name == "uv_build"
    return requirement


def test_the_dists_contain_the_py_typed_marker(tmp_path: Path) -> None:
    """Type checkers read koality's annotations, as its `Typing :: Typed` classifier says (PEP 561).

    Without the marker, mypy reports koality as untyped and everything from it is `Any`
    (https://github.com/ottogroup/koality/issues/536). uv builds with its own build backend, offline; another uv would
    download uv_build.
    """
    uv = os.environ.get("UV") or shutil.which("uv")
    if uv is None:
        pytest.skip("uv isn't installed")
    version = subprocess.run([uv, "--version"], capture_output=True, text=True, check=True).stdout.split()[1]  # noqa: S603
    if Version(version) not in _uv_build().specifier:
        pytest.skip(f"uv {version} isn't in {_uv_build()}'s range, so it can't build offline with its own backend")

    subprocess.run(  # noqa: S603
        [uv, "build", "--offline", "--no-cache", "--quiet", "--out-dir", str(tmp_path)],
        check=True,
        cwd=ROOT,
    )

    [wheel] = tmp_path.glob("*.whl")
    [sdist] = tmp_path.glob("*.tar.gz")
    with zipfile.ZipFile(wheel) as dist:
        assert "koality/py.typed" in dist.namelist()
    with tarfile.open(sdist) as dist:
        assert f"{sdist.name.removesuffix('.tar.gz')}/src/koality/py.typed" in dist.getnames()


def test_the_ci_uv_builds_with_its_own_backend() -> None:
    """The uv CI runs (the `ci` group's pin) is in uv_build's range, so the test above isn't skipped there.

    When the pin leaves the range, raise uv_build's upper bound in `[build-system]` with it.
    """
    group = (Requirement(r) for r in PYPROJECT["dependency-groups"]["ci"] if isinstance(r, str))
    [pin] = (requirement for requirement in group if requirement.name == "uv")
    [version] = (Version(spec.version) for spec in pin.specifier)

    assert version in _uv_build().specifier, f"uv {version} isn't in {_uv_build()}'s range"
