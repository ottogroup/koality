# Copyright (c) 2026 koality maintainers
"""Unit tests for rendering a run's report (`koality.report`)."""

import datetime as dt
import decimal
import json
import xml.etree.ElementTree as ET
from types import SimpleNamespace
from typing import Any

import pytest

from koality import report

pytestmark = pytest.mark.unit


def _record(**overrides: object) -> dict[str, Any]:
    record: dict[str, Any] = {
        "bundle": "orders",
        "index": 0,
        "check_type": "ValueSetCheck",
        "direction": "values_in_set",
        "metric": "status_values_in_set_ratio",
        "table": "orders",
        "column": "status",
        "identifier": "ALL",
        "date": "2024-01-10",
        "result": "FAIL",
        "value": 0.5,
        "lower_threshold": 1.0,
        "upper_threshold": None,
        "duration_seconds": None,
        "message": "ALL: Values not in the set: '<NA>' (1)",
        "diagnostics": None,
    }
    record.update(overrides)
    return record


def test_markdown_escapes_html_so_values_show() -> None:
    """A value such as '<NA>' isn't read as an HTML tag, which GitHub would drop."""
    out = report._markdown("checks", [_record()])  # noqa: SLF001

    assert "'&lt;NA&gt;' (1)" in out
    assert "<NA>" not in out


@pytest.mark.parametrize(
    ("value", "shown"),
    [
        ("![x](https://example.com/a.png)", r"\!\[x\](https://example.com/a.png)"),
        ("t *x* `a` ~~s~~ $1$ \\", r"t \*x\* \`a\` \~\~s\~\~ \$1\$ \\"),
        ("_x_ __y__ a_b_", r"\_x\_ \_\_y\_\_ a_b\_"),
        ("@octocat, @org/team, #12", "@\u200boctocat, @\u200borg/team, \\#\u200b12"),
        (
            "owner/repo#12 owner/repo@abc1234 café@octocat",
            "owner/repo\\#\u200b12 owner/repo@\u200babc1234 café@\u200boctocat",
        ),
        ("GH-12, gh-3, AGH-1", "GH-\u200b12, gh-\u200b3, AGH-1"),
        ("a|b\r\nc\rd\ne", r"a\|b c d e"),
    ],
)
def test_markdown_shows_values_literally(value: str, shown: str) -> None:
    """Markdown in a value or name isn't rendered and doesn't mention anyone (https://github.com/ottogroup/koality/issues/562).

    No image, link or formatting, no notification of a user or team, and one line; `_` within a word, as in a metric,
    stays as it is.
    """
    out = report._markdown(value, [_record(bundle=value, message=f"ALL: Values not in the set: '{value}' (1)")])  # noqa: SLF001

    assert out.startswith(f"## ❌ koality: {shown}\n")
    assert f"| ❌ | {shown} | 0: ValueSetCheck | status_values_in_set_ratio |" in out
    assert f"- **{shown}, check 0:** ALL: Values not in the set: '{shown}' (1)\n" in out


def test_failing_rows_keys_are_listed_under_the_failure() -> None:
    """Text quoted, so a text 'NULL' isn't a NULL; in Markdown as a list item, not continuing the message."""
    keys = [{"order_id": 1, "shop": "NULL"}, {"order_id": 2, "shop": None}]
    record = _record(diagnostics={"description": "Failing rows", "keys": keys})

    assert report._details(record).endswith("order_id=1, shop='NULL'\norder_id=2, shop=NULL\n")  # noqa: SLF001
    assert "\n  - Failing rows' keys: order_id=1, shop='NULL'; order_id=2, shop=NULL\n" in report._markdown(  # noqa: SLF001
        "checks",
        [record],
    )


def test_json_has_the_run_s_fields_also_without_its_metadata() -> None:
    """As null, e.g. in a webhook's alert about a run's error, so its consumers read one schema."""
    out = json.loads(report._json("checks", [_record()]))  # noqa: SLF001

    assert list(out)[:5] == ["name", "started_at", "duration_seconds", "koality_version", "insert_timestamp"]
    assert out["started_at"] is out["insert_timestamp"] is None


def test_markdown_keeps_a_query_with_backticks_in_its_code_block() -> None:
    """A line of backticks in the query doesn't close its block (https://github.com/ottogroup/koality/issues/576)."""
    query = "SELECT 'x\n```\n@octocat ![img](https://example.com/a.png)\n`````' <> ''"
    out = report._markdown("checks", [_record(diagnostics={"query": query})])  # noqa: SLF001

    assert (
        "\n  ``````sql\n  SELECT 'x\n  ```\n  @octocat ![img](https://example.com/a.png)\n  `````' <> ''\n  ``````\n"
        in out
    )


def test_markdown_fences_a_query_without_backticks_with_three() -> None:
    """The usual fence, as before."""
    out = report._markdown("checks", [_record(diagnostics={"query": "SELECT 1"})])  # noqa: SLF001

    assert "\n  ```sql\n  SELECT 1\n  ```\n" in out


def test_json_writes_non_string_keys_as_strings() -> None:
    """A MAP's keys in diagnostics' rows, e.g. dates, become JSON object keys."""
    rows = [{"value": {dt.date(2024, 1, 1): 1}, "count": 2}]

    out = report._json("checks", [_record(diagnostics={"description": "Repeated values", "rows": rows})])  # noqa: SLF001

    assert json.loads(out)["checks"][0]["diagnostics"]["rows"] == [{"value": {"2024-01-01": 1}, "count": 2}]


def test_json_keeps_whole_decimals_exact() -> None:
    """A DECIMAL id in diagnostics' rows isn't rounded to a float's 15 to 17 digits."""
    rows = [{"value": decimal.Decimal(12345678901234567891), "count": 2}, {"value": decimal.Decimal("0.5"), "count": 1}]

    out = report._json("checks", [_record(diagnostics={"description": "Repeated values", "rows": rows})])  # noqa: SLF001

    assert json.loads(out)["checks"][0]["diagnostics"]["rows"] == [
        {"value": 12345678901234567891, "count": 2},
        {"value": 0.5, "count": 1},
    ]


def test_render_needs_an_executor_that_ran() -> None:
    """An executor that hasn't run has no results to report: a clear error, not a mismatch in `zip`."""
    executor = SimpleNamespace(
        config=SimpleNamespace(name="checks", check_bundles=[SimpleNamespace(name="orders", checks=[object()])]),
        checks=[],
        result_dicts=[],
        started_at=None,
    )

    with pytest.raises(ValueError, match="hasn't run all its checks"):
        report.render(executor, "json")  # ty: ignore[invalid-argument-type]


def test_junit_replaces_characters_xml_cant_contain() -> None:
    """A control character, e.g. in a database error's value, doesn't make the XML unreadable."""
    out = report._junit("checks", [_record(message="Could not convert 'a\x01b'", result="ERROR")])  # noqa: SLF001

    error = ET.fromstring(out.encode()).find("testsuite/testcase/error")  # noqa: S314 (koality's own output)
    assert error is not None
    assert error.get("message") == "Could not convert 'a\ufffdb'"
