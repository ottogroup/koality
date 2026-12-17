# Copyright (c) 2026 koality maintainers
"""The release workflow refuses a tag that isn't v<pyproject.toml's version> before building anything."""

import os
import shutil
import subprocess
import sys
import tomllib
from pathlib import Path

import pytest
import yaml

pytestmark = pytest.mark.unit

ROOT = Path(__file__).parents[2]
VERSION = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]["version"]


@pytest.mark.skipif(sys.platform == "win32", reason="the step runs in bash on Ubuntu")
@pytest.mark.skipif(not (shutil.which("bash") and shutil.which("uv")), reason="the step needs bash and uv")
@pytest.mark.parametrize(
    ("tag", "passes"),
    [(f"v{VERSION}", True), (VERSION, False), (f"v{VERSION}.1", False), ("v999.0.0", False), ("main", False)],
)
def test_a_tag_that_isnt_the_version_fails_before_the_build(tag: str, passes: bool) -> None:  # noqa: FBT001
    """Not after the approval, signing and attestation of dists of another version.

    https://github.com/ottogroup/koality/issues/879
    """
    steps = yaml.safe_load((ROOT / ".github" / "workflows" / "release.yml").read_text())["jobs"]["build"]["steps"]
    names = [step.get("name") for step in steps]
    (index,) = [i for i, step in enumerate(steps) if "uv version" in step.get("run", "")]
    assert index < names.index("Check that uv.lock is up to date") < names.index("Build")

    result = subprocess.run(  # noqa: S603
        ["bash", "-e", "-c", steps[index]["run"]],  # noqa: S607
        cwd=ROOT,
        env={**os.environ, "TAG": tag},
        capture_output=True,
        text=True,
        check=False,
    )

    assert (result.returncode == 0) == passes, result.stdout + result.stderr
