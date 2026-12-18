# Copyright (c) 2026 koality maintainers
"""Render a run's results as a report: JSON for tools, JUnit XML for CI systems, Markdown for people.

`koality run --format json|junit|markdown [--output PATH]` writes one; in Python, render an executor that has run:

```python
from koality.executor import CheckExecutor
from koality.models import Config
from koality.report import render

config = Config.model_validate(
    {
        "name": "example",
        "database_setup": "CREATE TABLE orders AS SELECT 1 AS id",
        "database_accessor": "",
        "defaults": {},
        "check_bundles": [
            {
                "name": "orders",
                "checks": [{"check_type": "CountCheck", "table": "orders", "check_column": "*", "lower_threshold": 1}],
            },
        ],
    },
)
with CheckExecutor(config) as executor:
    executor.run()
markdown = render(executor, "markdown")
```
"""

import datetime as dt
import decimal
import html
import importlib.metadata
import json
import math
import re
import xml.etree.ElementTree as ET
from typing import Any, Literal, cast

from koality.executor import CheckExecutor
from koality.utils import escape_control

ReportFormat = Literal["json", "junit", "markdown"]
#: The formats `render` writes
REPORT_FORMATS: tuple[ReportFormat, ...] = ("json", "junit", "markdown")

# What XML 1.0 can't contain, not even escaped, e.g. a control character in a value of a check's message
_XML_ILLEGAL = re.compile("[^\t\n\r\x20-\ud7ff\ue000-\ufffd\U00010000-\U0010ffff]")

# Markdown's punctuation (GitHub's too: `~` strikes through, `$` starts math), `_` apart from within a word, where
# it doesn't emphasize, e.g. in a metric `order_id_null_ratio`
_MARKDOWN_SPECIAL = re.compile(r"[\\`*\[\]!#~$|]|(?<![^\W_])_|_(?![^\W_])")
# What GitHub may read as a mention of a user or team, or a reference to an issue or commit (e.g. `@name`, `#1`,
# `owner/repo#1`, `owner/repo@sha`, `GH-1`): an `@` or `#` before a letter, digit or `_` (ASCII, as GitHub's
# patterns), a `GH-` before a digit
_MARKDOWN_REFERENCE = re.compile(r"[@#](?=[A-Za-z0-9_])|(?<![A-Za-z0-9_])GH-(?=[0-9])", re.IGNORECASE)
_LINE_BREAK = re.compile(r"\r\n?|\n")

# What `run_metadata` returns
_RUN_FIELDS = ("started_at", "duration_seconds", "koality_version", "insert_timestamp")

_MARKDOWN_ICONS = {"SUCCESS": "✅", "FAIL": "❌", "ERROR": "💥", "WARN": "⚠️", "MONITOR_ONLY": "👀"}

#: The most characters of a text (or bytes of a BLOB) of the data a record's diagnostics list, cut with "…" beyond
#: (`check_records`, https://github.com/ottogroup/koality/issues/896)
MAX_VALUE_LENGTH = 1000


def check_records(executor: CheckExecutor) -> list[dict[str, Any]]:
    """Return a record per check of the run: where it is, what it checked, its result and why it failed.

    Each record has `bundle`, `index` (in the bundle), `check_type`, `metric`, `table`, `column`, `identifier`,
    `date`, `result` (SUCCESS, FAIL, ERROR, WARN or MONITOR_ONLY), `value`, `lower_threshold`,
    `upper_threshold`, `duration_seconds` (its data-exists query and its own query), `insert_timestamp` (of its rows
    in `result_table` and `keys_table`: a run of several days writes each day's with its own,
    https://github.com/ottogroup/koality/issues/649), `message` (for a failed, errored or warning check) and
    `diagnostics` (see `DataQualityCheck.diagnose`; a value of their `rows` and `keys` cut to `MAX_VALUE_LENGTH`),
    None where they don't apply, e.g. a check without data has no value. Open thresholds are None, not infinite.
    """
    # Where each check is in the config (`DataQualityCheck.origin`): several checks share one with an identifier
    # filter's `each` (https://github.com/ottogroup/koality/issues/538)
    positions = [(check.origin.bundle, check.origin.index) for check in executor.checks if check.origin is not None]
    if executor.started_at is None or len(positions) < len(executor.checks):
        # Before a run, or checks not created by `create_checks`: all of the config's, in its order
        positions = [
            (bundle.name, index) for bundle in executor.config.check_bundles for index in range(len(bundle.checks))
        ]
    if not len(positions) == len(executor.checks) == len(executor.result_dicts):
        msg = "The executor hasn't run all its checks: render the report of an executor after its run()"
        raise ValueError(msg)
    durations: list[float | None] = (
        list(executor.check_durations)
        if len(executor.check_durations) == len(executor.checks)
        else [None] * len(executor.checks)
    )
    insert_timestamps = (
        list(executor.check_insert_timestamps)
        if len(executor.check_insert_timestamps) == len(executor.checks)
        else [executor.written_insert_timestamp] * len(executor.checks)
    )
    records = []
    for (bundle, index), check, result, duration, insert_timestamp in zip(
        positions,
        executor.checks,
        executor.result_dicts,
        durations,
        insert_timestamps,
        strict=True,
    ):
        missing_data = result.get("METRIC_NAME") in ("data_exists", "table_exists")
        # Missing data is a FAIL (without RESULT), or a WARN with missing_data: warn
        status = (result.get("RESULT") or "FAIL") if missing_data else result.get("RESULT", check.status)
        message = check.message
        if missing_data and message is None:
            # E.g. a check run without the executor, whose message was reset
            message = (
                f"Table {result['TABLE']} not found for: {check.shown_identifier}"
                if result.get("METRIC_NAME") == "table_exists"
                else check.missing_data_message(result["TABLE"], str(result["DATE"]))
            )
        records.append(
            {
                "bundle": bundle,
                "index": index,
                "check_type": type(check).__name__,
                "metric": result.get("METRIC_NAME", check.name),
                "table": check.table,
                "column": check.check_column,
                "identifier": check.identifier,
                "date": result.get("DATE"),
                "result": status,
                "value": result.get("VALUE"),
                # A check without data (or table) has no result thresholds: its configured ones
                "lower_threshold": _finite(check.lower_threshold if missing_data else result.get("LOWER_THRESHOLD")),
                "upper_threshold": _finite(check.upper_threshold if missing_data else result.get("UPPER_THRESHOLD")),
                "duration_seconds": duration,
                "insert_timestamp": insert_timestamp,
                "message": message if status in ("FAIL", "ERROR", "WARN") else None,
                "diagnostics": _cut_values(check.diagnostics),
            },
        )
    return records


def _cut_values(diagnostics: dict[str, Any] | None) -> dict[str, Any] | None:
    """Return `diagnostics` with each text (or BLOB) of their `rows` and `keys` cut to `MAX_VALUE_LENGTH`.

    A value of the data may be large (e.g. a document), which a report or alert needs no more of than a failure message
    (which cuts it shorter), and a webhook's receiver may refuse a large body (https://github.com/ottogroup/koality/issues/896).
    """
    if not diagnostics:
        return diagnostics
    return {field: _cut(value) if field in ("rows", "keys") else value for field, value in diagnostics.items()}


def _cut(value: object) -> object:
    """Return `value` (a part of diagnostics' rows) with each text or bytes longer than `MAX_VALUE_LENGTH` cut."""
    if isinstance(value, dict):
        return {key: _cut(item) for key, item in value.items()}
    if isinstance(value, list | tuple):
        return type(value)(_cut(item) for item in value)
    if isinstance(value, str) and len(value) > MAX_VALUE_LENGTH:
        return value[: MAX_VALUE_LENGTH - 1] + "…"
    if isinstance(value, bytes) and len(value) > MAX_VALUE_LENGTH:
        return value[: MAX_VALUE_LENGTH - 3] + b"..."
    return value


def run_metadata(executor: CheckExecutor) -> dict[str, Any]:
    """Return what a report says about `executor`'s run itself (https://github.com/ottogroup/koality/issues/566).

    `started_at` (UTC), `duration_seconds` (loading its data and running its checks, not writing their results),
    `koality_version` and `insert_timestamp`, the INSERT_TIMESTAMP of the rows it wrote into `result_table` and
    `keys_table` (None if it wrote none; of a run of several days, the latest day's); None where unknown.
    """
    try:
        version: str | None = importlib.metadata.version("koality")
    except importlib.metadata.PackageNotFoundError:
        version = None
    return {
        "started_at": executor.started_at,
        "duration_seconds": executor.duration_seconds,
        "koality_version": version,
        "insert_timestamp": executor.written_insert_timestamp,
    }


def run_stop(executor: CheckExecutor) -> dict[str, Any]:
    """Return how `executor`'s run stopped after (some of) its checks had results, for its report.

    `error` (`CheckExecutor.run_error`: its type, or `interrupted`) and `stopped_on`, the day a run of several days
    stopped on; None if the run went through (https://github.com/ottogroup/koality/issues/648).
    """
    return {"error": executor.run_error, "stopped_on": executor.stopped_on}


def stop_line(run: dict[str, Any], records: list[dict[str, Any]]) -> str | None:
    """Return the sentence that says the `run` (`run_stop`'s fields) stopped after `records` had results, or None."""
    error, day = run.get("error"), run.get("stopped_on")
    if error is None:
        return None
    # Without a day: writing the results or log_path, after the checks ran
    if error == "interrupted":
        if day is None:
            return "The run was interrupted after its checks ran."
        return f"The run was interrupted on {day}, after {len(records)} checks had results."
    if day is None:
        return f"The run's checks ran, but the run failed after them: {error}"
    return f"The run failed on {day}, after {len(records)} checks had results: {error}"


def summary(records: list[dict[str, Any]]) -> dict[str, int]:
    """Return how many checks ran, passed, failed, errored, warned and only monitored."""
    results = [record["result"] for record in records]
    return {
        "checks": len(results),
        "passed": results.count("SUCCESS"),
        "failed": results.count("FAIL"),
        "errored": results.count("ERROR"),
        "warned": results.count("WARN"),
        "monitor_only": results.count("MONITOR_ONLY"),
    }


def render(executor: CheckExecutor, report_format: ReportFormat) -> str:
    """Return the report of `executor`'s run (after it has run) in `report_format`: json, junit or markdown."""
    records = check_records(executor)
    name = executor.config.name
    run = {**run_metadata(executor), **run_stop(executor)}
    if report_format == "json":
        return _json(name, records, run)
    if report_format == "junit":
        return _junit(name, records, run)
    if report_format == "markdown":
        return _markdown(name, records, run)
    msg = f"Unknown report format {report_format!r}; expected one of {', '.join(REPORT_FORMATS)}"
    raise ValueError(msg)


def _finite(value: object) -> object:
    """Return `value`, or None for an infinite (open) threshold, which JSON and people read better as none."""
    return None if isinstance(value, float) and math.isinf(value) else value


def _plain(value: object) -> object:
    """Return `value` (a report, or a part of it) with what JSON can't write converted: strict JSON has no NaN."""
    if isinstance(value, dict):
        # JSON keys are strings, e.g. a MAP's date keys in diagnostics' rows
        return {key if isinstance(key, str) else str(_plain(key)): _plain(item) for key, item in value.items()}
    if isinstance(value, list | tuple):
        return [_plain(item) for item in value]
    if isinstance(value, decimal.Decimal):
        # A whole DECIMAL (e.g. a DECIMAL(20, 0) id in diagnostics' rows) as an int: a float would round it
        value = int(value) if value.is_finite() and value == value.to_integral_value() else float(value)
    if isinstance(value, dt.date | dt.datetime | dt.time):
        return value.isoformat()
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    return value if value is None or isinstance(value, str | int) else str(value)


def json_report(name: str, records: list[dict[str, Any]], run: dict[str, Any] | None = None) -> dict[str, Any]:
    """Return the JSON report of `records` as plain data, which JSON can write.

    `name`, the `run`'s metadata (see `run_metadata`; null if not given, e.g. in an alert about a run's error),
    `summary` and `checks`.
    """
    report = {"name": name, **dict.fromkeys(_RUN_FIELDS), **(run or {}), "summary": summary(records), "checks": records}
    return cast("dict[str, Any]", _plain(report))


def _json(name: str, records: list[dict[str, Any]], run: dict[str, Any] | None = None) -> str:
    return json.dumps(json_report(name, records, run), indent=2, allow_nan=False) + "\n"


def _value(value: object) -> str:
    if value is None:
        return ""
    if isinstance(value, float):
        return f"{value:.15g}"
    return str(value)


def _details(record: dict[str, Any]) -> str:
    """Return a failed or errored check's message and diagnostics as text, e.g. for a JUnit failure's body."""
    lines = [record["message"] or ""]
    diagnostics = record["diagnostics"] or {}
    if "query" in diagnostics:
        lines += ["", "Query:", diagnostics["query"]]
    if diagnostics.get("keys"):
        lines += ["", "Failing rows' keys:", *(_keys(keys) for keys in diagnostics["keys"])]
    return "\n".join(lines).strip() + "\n"


def _keys(keys: dict[str, Any]) -> str:
    """Return a failing row's key columns as text, e.g. `order_id=17, shop='S1'`: text quoted, apart from NULL."""
    return ", ".join(
        f"{column}={'NULL' if value is None else repr(value) if isinstance(value, str) else _value(value)}"
        for column, value in keys.items()
    )


def _set_time(element: ET.Element, seconds: float | None) -> None:
    """Set a JUnit element's `time` to `seconds`, unless unknown."""
    if seconds is not None:
        element.set("time", f"{seconds:.3f}")


def _junit(name: str, records: list[dict[str, Any]], run: dict[str, Any] | None = None) -> str:
    run = run or {}
    totals = summary(records)
    stopped = stop_line(run, records)
    suites = ET.Element(
        "testsuites",
        name=name,
        tests=str(totals["checks"] + (stopped is not None)),
        failures=str(totals["failed"]),
        errors=str(totals["errored"] + (stopped is not None)),
    )
    # A check of several days (`koality run --from/--to`) has a record each, told apart by the date, as CI systems merge
    # test cases of the same name (https://github.com/ottogroup/koality/issues/539); those of an identifier filter's
    # `each` are told apart by their identifier
    repeated = len({(record["bundle"], record["index"], record["identifier"]) for record in records}) < len(records)
    _set_time(suites, run.get("duration_seconds"))
    # JUnit's timestamp has no time zone: UTC's
    started_at = run.get("started_at")
    timestamp = "" if started_at is None else started_at.astimezone(dt.UTC).strftime("%Y-%m-%dT%H:%M:%S")
    for bundle in dict.fromkeys(record["bundle"] for record in records):
        bundle_records = [record for record in records if record["bundle"] == bundle]
        bundle_totals = summary(bundle_records)
        durations = [record["duration_seconds"] for record in bundle_records]
        suite = ET.SubElement(
            suites,
            "testsuite",
            name=bundle,
            tests=str(bundle_totals["checks"]),
            failures=str(bundle_totals["failed"]),
            errors=str(bundle_totals["errored"]),
            skipped="0",
        )
        _set_time(suite, None if None in durations else sum(durations))
        if timestamp:
            suite.set("timestamp", timestamp)
        for record in bundle_records:
            case = ET.SubElement(
                suite,
                "testcase",
                name=f"{record['index']}: {record['check_type']} {record['metric']} "
                f"({escape_control(str(record['identifier']))})" + (f" on {record['date']}" if repeated else ""),
                classname=f"{name}.{bundle}",
            )
            _set_time(case, record["duration_seconds"])
            if record["result"] in ("FAIL", "ERROR"):
                element = ET.SubElement(
                    case,
                    "failure" if record["result"] == "FAIL" else "error",
                    message=record["message"] or record["result"],
                    type=record["result"],
                )
                element.text = _details(record)
            elif record["result"] == "WARN":
                ET.SubElement(case, "system-out").text = f"Warning: {_details(record)}\n"
            elif record["result"] == "MONITOR_ONLY":
                ET.SubElement(case, "system-out").text = f"Monitor only: value {_value(record['value'])}\n"
    if stopped is not None:
        # The run's own test case, so that a run that stopped isn't read as one of passed checks
        # (https://github.com/ottogroup/koality/issues/648)
        suite = ET.SubElement(suites, "testsuite", name="koality run", tests="1", failures="0", errors="1", skipped="0")
        if timestamp:
            suite.set("timestamp", timestamp)
        case = ET.SubElement(suite, "testcase", name="run", classname=name)
        ET.SubElement(case, "error", message=stopped, type="ERROR").text = stopped + "\n"
    ET.indent(suites)
    return _XML_ILLEGAL.sub("\ufffd", ET.tostring(suites, encoding="unicode", xml_declaration=True)) + "\n"


def _cell(value: object) -> str:
    """Return `value` as literal Markdown text, on one line, e.g. in a table cell.

    HTML and Markdown are escaped, e.g. a value `'<NA>'` shows and `![x](url)` is no image, and a mention such as
    `@name` (or a reference such as `#1`) is broken by a zero-width space, so that posting the report doesn't notify
    anyone (https://github.com/ottogroup/koality/issues/562). A URL is escaped as any other text: GitHub still links
    it, though the link may then not lead quite there (e.g. with a `#` or `_` escaped in it).
    """
    text = _MARKDOWN_REFERENCE.sub("\\g<0>\u200b", _LINE_BREAK.sub(" ", html.escape(_value(value), quote=False)))
    return _MARKDOWN_SPECIAL.sub(r"\\\g<0>", text)


def _thresholds(record: dict[str, Any]) -> str:
    lower, upper = record["lower_threshold"], record["upper_threshold"]
    if lower is None and upper is None:
        return ""
    if lower is None:
        return f"≤ {_value(upper)}"
    if upper is None:
        return f"≥ {_value(lower)}"
    return f"{_value(lower)} to {_value(upper)}"


def counts_line(totals: dict[str, int]) -> str:
    """Return the counts of a `summary` as a sentence, e.g. `4 checks: 1 passed, 2 failed, 1 errored.`."""
    counts = [f"{totals['passed']} passed", f"{totals['failed']} failed", f"{totals['errored']} errored"]
    if totals["warned"]:
        counts.append(f"{totals['warned']} warned")
    if totals["monitor_only"]:
        counts.append(f"{totals['monitor_only']} monitor only")
    return f"{totals['checks']} checks: {', '.join(counts)}."


def _markdown(name: str, records: list[dict[str, Any]], run: dict[str, Any] | None = None) -> str:
    totals = summary(records)
    stopped = stop_line(run or {}, records)
    icon = "❌" if totals["failed"] or totals["errored"] else "⚠️" if totals["warned"] else "✅"
    duration = (run or {}).get("duration_seconds")
    lines = [
        # A run that stopped is no clean one, whatever its checks' results (https://github.com/ottogroup/koality/issues/648)
        f"## {'💥' if stopped is not None else icon} koality: {_cell(name)}",
        "",
        *([] if stopped is None else [f"**{_cell(stopped)}**", ""]),
        counts_line(totals) + ("" if duration is None else f" Took {duration:.2f} s."),
        "",
        "| | Bundle | Check | Metric | Table | Identifier | Date | Value | Thresholds |",
        "|---|---|---|---|---|---|---|---|---|",
    ]
    lines += [
        f"| {_MARKDOWN_ICONS.get(record['result'], '')} | {_cell(record['bundle'])} | {record['index']}: "
        f"{record['check_type']} | {_cell(record['metric'])} | {_cell(record['table'])} | "
        f"{_cell(escape_control(str(record['identifier'])))} | {_cell(record['date'])} | {_cell(record['value'])} | "
        f"{_cell(_thresholds(record))} |"
        for record in records
    ]
    for title, results in (("Failures", ("FAIL", "ERROR")), ("Warnings", ("WARN",))):
        listed = [record for record in records if record["result"] in results]
        if listed:
            lines += ["", f"### {title}", ""]
        for record in listed:
            lines.append(f"- **{_cell(record['bundle'])}, check {record['index']}:** {_cell(record['message'])}")
            keys = (record["diagnostics"] or {}).get("keys")
            if keys:
                # A list item of its own: a plain indented line would continue the message's paragraph
                lines.append(f"  - Failing rows' keys: {'; '.join(_cell(_keys(row)) for row in keys)}")
            query = (record["diagnostics"] or {}).get("query")
            if query:
                # Longer than any run of backticks in the query, which would otherwise close the block early
                # (https://github.com/ottogroup/koality/issues/576)
                fence = "`" * max([3, *(len(run) + 1 for run in re.findall("`+", query))])
                lines += ["", f"  {fence}sql", *(f"  {line}" for line in query.splitlines()), f"  {fence}", ""]
    return "\n".join(lines) + "\n"
