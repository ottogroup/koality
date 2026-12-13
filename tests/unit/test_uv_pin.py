# Copyright (c) 2026 koality maintainers
"""Every workflow runs the uv pinned in pyproject.toml (https://github.com/ottogroup/koality/issues/519)."""

import re
import tomllib
from pathlib import Path

import pytest
import yaml

pytestmark = pytest.mark.unit

ROOT = Path(__file__).parents[2]

# A requirement setup-uv reads a uv version from: `uv` and a version operator
_UV_REQUIREMENT = re.compile(r"uv\s*[=<>~!]")


def test_uv_pinned_exactly() -> None:
    """setup-uv reads the `ci` group's uv requirement, and installs the newest uv a range allows."""
    assert not (ROOT / "uv.toml").exists(), "setup-uv would read its required-version instead"
    pyproject = tomllib.loads((ROOT / "pyproject.toml").read_text())
    assert "required-version" not in pyproject.get("tool", {}).get("uv", {}), "setup-uv would read it instead"
    project = pyproject["project"]
    groups = pyproject["dependency-groups"]
    requirements = [
        *project["dependencies"],
        *(r for extra in project.get("optional-dependencies", {}).values() for r in extra),
        *(r for group in groups.values() for r in group if isinstance(r, str)),
    ]
    pins = [r for r in groups["ci"] if isinstance(r, str) and _UV_REQUIREMENT.match(r)]
    assert [r for r in requirements if _UV_REQUIREMENT.match(r)] == pins
    assert len(pins) == 1
    assert re.fullmatch(r"uv==\d+\.\d+\.\d+", pins[0])


def test_workflows_install_the_pinned_uv() -> None:
    """Each setup-uv step reads the pin: it follows a checkout of the repository's root and sets no version of its own.

    Without a pyproject.toml in its directory, setup-uv installs the newest uv.
    """
    setups = 0
    for workflow in (ROOT / ".github" / "workflows").glob("*.y*ml"):
        for job in yaml.safe_load(workflow.read_text())["jobs"].values():
            checked_out = False
            for step in job.get("steps", []):
                uses, inputs = step.get("uses", ""), step.get("with") or {}
                if uses.startswith("actions/checkout@") and "path" not in inputs:
                    checked_out = True
                if uses.startswith("astral-sh/setup-uv@"):
                    setups += 1
                    assert checked_out, workflow.name
                    assert not {"version", "version-file", "working-directory"} & set(inputs), workflow.name
    assert setups
