# Copyright (c) 2026 koality maintainers
"""CHANGELOG.md's lines are at most 120 characters, as the contributors' rules say."""

from pathlib import Path

import pytest

pytestmark = pytest.mark.unit

CHANGELOG = Path(__file__).parents[2] / "CHANGELOG.md"
WIDTH = 120


def test_changelog_lines_are_wrapped() -> None:
    """Each line longer than 120 characters is named; one without a space to wrap at (e.g. a long URL) is allowed."""
    lines = CHANGELOG.read_text(encoding="utf-8").splitlines()
    too_long = [
        f"line {number}: {len(line)} characters"
        for number, line in enumerate(lines, 1)
        if len(line) > WIDTH and " " in line.strip().removeprefix("- ")
    ]

    assert not too_long, f"Wrap these lines of CHANGELOG.md at {WIDTH} characters: " + "; ".join(too_long)
