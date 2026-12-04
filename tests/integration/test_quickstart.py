# Copyright (c) 2026 koality maintainers
"""The quickstart works as written: its commands exit as it says, and it shows what they write and print."""

import logging
import re
import shlex
from pathlib import Path

import pytest
from click.testing import CliRunner

from koality.cli import cli

pytestmark = pytest.mark.integration

PAGE = Path(__file__).parents[2] / "docs" / "quickstart.md"
_BLOCK = re.compile(r"^```(\w+)\n(.*?)^```", re.MULTILINE | re.DOTALL)
_EXIT_CODE = re.compile(r"^echo \$\?\s+#\s*(\d+)")


def _commands(text: str) -> list[tuple[list[str], int]]:
    """Return the page's koality commands, in order, each with the exit code its `echo $?` line states (else 0)."""
    commands: list[tuple[list[str], int]] = []
    for language, block in _BLOCK.findall(text):
        if language != "bash":
            continue
        pending = ""
        for line in block.splitlines():
            if match := _EXIT_CODE.match(line):
                commands[-1] = (commands[-1][0], int(match.group(1)))
                continue
            pending = f"{pending}\n{line}" if pending else line
            try:
                args = shlex.split(pending.replace("\\\n", " "), comments=True)
            except ValueError:  # a quoted argument, or a line ending in "\", continues on the next line
                continue
            pending = ""
            if args and args[0] == "koality":
                commands.append((args[1:], 0))
    return commands


def test_the_quickstart_works_as_written(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Each command exits as stated, `checks.yaml` is as shown, and `explain` and the failure print what's shown."""
    caplog.set_level(logging.INFO, logger="koality")
    monkeypatch.chdir(tmp_path)
    text = PAGE.read_text()
    commands = _commands(text)
    assert [args[0] for args, _ in commands] == ["init", "validate", "explain", "run", "run"]

    outputs = {}
    for args, expected in commands:
        result = CliRunner().invoke(cli, args)
        assert result.exit_code == expected, f"koality {' '.join(args)}: {result.output}"
        outputs[args[0]] = result.output

    yaml_blocks = [block for language, block in _BLOCK.findall(text) if language == "yaml"]
    assert (tmp_path / "checks.yaml").read_text() == yaml_blocks[0]
    explain_excerpt, failure = [block for language, block in _BLOCK.findall(text) if language == "text"]
    explained = {line.strip() for line in outputs["explain"].splitlines()}
    assert {line.strip() for line in explain_excerpt.splitlines() if line.strip() != "..."} <= explained
    assert failure.strip() in caplog.text
