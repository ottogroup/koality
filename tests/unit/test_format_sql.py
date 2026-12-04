# Copyright (c) 2026 koality maintainers
"""Unit tests for `format_sql`, which re-indents SQL for display (explain, verbose logs)."""

import re
from pathlib import Path

import pytest

from koality.utils import format_sql

pytestmark = pytest.mark.unit

SNAPSHOTS = sorted((Path(__file__).parents[1] / "integration" / "snapshots" / "check_sql").glob("*.sql"))


def _queries(path: Path) -> list[str]:
    """Return the check query and the data-exists query of a SQL snapshot."""
    query, _, exists = path.read_text().partition("-- data exists query\n")
    return [query.removeprefix("-- query\n"), exists]


@pytest.mark.parametrize("path", SNAPSHOTS, ids=[path.stem for path in SNAPSHOTS])
def test_every_check_query_keeps_its_text_and_gets_even_indentation(path: Path) -> None:
    """Only whitespace changes; indentation is in steps of 4, and formatting again changes nothing."""
    for query in _queries(path):
        formatted = format_sql(query)

        assert re.sub(r"\s+", "", formatted) == re.sub(r"\s+", "", query)
        assert all((len(line) - len(line.lstrip(" "))) % 4 == 0 for line in formatted.splitlines())
        assert format_sql(formatted) == formatted


def test_clauses_and_brackets_set_the_indentation() -> None:
    """Clause keywords sit at their block's level, other lines deeper, and a bracket's lines within it."""
    sql = "WITH\nx AS (\nSELECT\na,\nb\nFROM t\n)\nSELECT\nCASE\nWHEN a THEN 1\nELSE 0\nEND AS c\nFROM x"

    assert format_sql(sql) == (
        "WITH\n"
        "    x AS (\n"
        "        SELECT\n"
        "            a,\n"
        "            b\n"
        "        FROM t\n"
        "    )\n"
        "SELECT\n"
        "    CASE\n"
        "        WHEN a THEN 1\n"
        "        ELSE 0\n"
        "    END AS c\n"
        "FROM x"
    )


def test_a_literal_spanning_lines_is_kept_exactly() -> None:
    """Whitespace and brackets inside a string literal are part of the value, so they are kept as they are."""
    literal = "'a (b  \n   c ) '' d  '"
    sql = f"        SELECT *\n        FROM t\nWHERE\n    x = {literal}\nAND\n    y = 1"  # noqa: S608

    formatted = format_sql(sql)

    assert literal in formatted
    # The brackets in the literal don't change the depth: the next clause is back at the top level
    assert formatted.endswith("\nAND\n    y = 1")


def test_brackets_in_quoted_identifiers_and_comments_dont_change_the_depth() -> None:
    """A bracket in a quoted identifier or a comment isn't SQL nesting."""
    sql = 'SELECT\n"col (1",\n`a(b`\nFROM t -- note (\nWHERE\nx = 1'

    assert format_sql(sql) == 'SELECT\n    "col (1",\n    `a(b`\nFROM t -- note (\nWHERE\n    x = 1'


def test_a_between_keeps_its_and_and_a_bracket_without_clauses_indents_once() -> None:
    """The AND of a BETWEEN continues its condition; a function's arguments sit one step inside its bracket."""
    sql = "SELECT\nIF(\na > 0,\n'x',\n'y'\n) AS c\nFROM t\nWHERE\nd BETWEEN 1\nAND 2\nAND e = 3"

    assert format_sql(sql) == (
        "SELECT\n"
        "    IF(\n"
        "        a > 0,\n"
        "        'x',\n"
        "        'y'\n"
        "    ) AS c\n"
        "FROM t\n"
        "WHERE\n"
        "    d BETWEEN 1\n"
        "    AND 2\n"
        "AND e = 3"
    )


def test_a_backslash_escaped_quote_doesnt_leave_a_literal_open() -> None:
    """BigQuery escapes a quote with a backslash; the lines after its literal are still formatted."""
    sql = "\n    SELECT a\n    FROM `d.t`\n    WHERE\n    (name = 'O\\'Brien')\n    AND\n\n    x = 1\n    "

    assert format_sql(sql) == "SELECT a\nFROM `d.t`\nWHERE\n    (name = 'O\\'Brien')\nAND\n    x = 1"


def test_a_margin_isnt_added_inside_a_literal() -> None:
    """The margin indents the SQL's lines, but not a literal's continuation lines, whose whitespace is the value."""
    formatted = format_sql("SELECT *\nFROM t\nWHERE\nx = 'a\n  b'", margin="    ")

    assert formatted == "    SELECT *\n    FROM t\n    WHERE\n        x = 'a\n  b'"
