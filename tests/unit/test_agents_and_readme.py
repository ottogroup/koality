# Copyright (c) 2026 koality maintainers
"""AGENTS.md names every check type and the commands as they are; README's databases agree with the docs' table."""

import re
from pathlib import Path

import pytest

from koality.executor import CHECK_MAP

pytestmark = pytest.mark.unit

ROOT = Path(__file__).parents[2]


def _table_rows(text: str, header: str) -> list[list[str]]:
    """Return the cells of each row of the Markdown table whose header row starts with `header`."""
    lines = text[text.index(header) :].splitlines()[2:]
    rows = []
    for line in lines:
        if not line.startswith("|"):
            break
        rows.append([cell.strip() for cell in line.strip("|").split(" | ")])
    return rows


def _tested(cell: str) -> str:
    """Return where a table's "Tested" cell says of a database: every run, emulated, live, opt-in or not tested."""
    cell = cell.lower()
    if cell.startswith("not tested"):
        return "opt-in" if "opt-in" in cell else "not tested"
    if "every" in cell:
        return "every run"
    return "live" if "live" in cell else "emulated"


def _names(cell: str) -> set[str]:
    """Return the databases a table's "Database" cell names, without their parentheticals, in lower case."""
    return {name.strip().lower() for name in re.sub(r" \([^)]*\)", "", cell).split(", ")}


def test_agents_md_names_every_check_type() -> None:
    """Each type of executor.CHECK_MAP is in AGENTS.md (https://github.com/ottogroup/koality/issues/627)."""
    text = (ROOT / "AGENTS.md").read_text()

    assert [name for name in CHECK_MAP if not re.search(rf"\b{name}\b", text)] == []


def test_agents_md_has_no_filter_pairs_or_command_without_its_subcommand() -> None:
    """The filters are a mapping, and the checks run with `koality run` (https://github.com/ottogroup/koality/issues/627)."""
    text = (ROOT / "AGENTS.md").read_text()

    assert "{name}_filter_" not in text
    assert "`koality --config_path" not in text


def test_the_readme_lists_the_databases_of_the_docs_as_tested_there() -> None:
    """Each database of the docs' support table is in a README row saying the same of its tests.

    (https://github.com/ottogroup/koality/issues/633)
    """
    docs = _table_rows((ROOT / "docs" / "databases" / "index.md").read_text(), "| Database | Through | Tested |")
    readme = _table_rows((ROOT / "README.md").read_text(), "| Database | Tested |")
    assert docs
    assert readme

    readme_names = [(_names(names), _tested(where)) for names, where in readme]
    mismatched = [
        f"{name}: {tested}"
        for name_cell, _, tested, _ in docs
        for name in _names(name_cell)
        if (name, _tested(tested)) not in {(n, where) for names, where in readme_names for n in names}
    ]
    assert mismatched == []
