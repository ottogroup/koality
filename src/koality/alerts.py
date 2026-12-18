# Copyright (c) 2026 koality maintainers
"""Send alerts about a run's failed, errored and warning checks to Slack, Microsoft Teams or any webhook.

The config's `alerts` (see `koality.models.AlertConfig`) say where to; `CheckExecutor` sends them after the checks
ran: a message per destination, if one of its bundles' checks has a result in its `on`, with the counts and a line
per such check. A run that fails before its checks have results (e.g. loading their data) sends the error's type
to the destinations with `error` in their `on`. Alerts are sent with the standard library (no extra dependency);
a failure to send one is logged and never changes the run's result.

```yaml
defaults:
  alerts:
    - type: slack
      url: ${SLACK_WEBHOOK_URL}
      on: [fail, error]
```

With `changes: true`, an alert lists only the checks whose result isn't their last one in `result_table`, and with
`recovered` in its `on`, the checks that pass again (https://github.com/ottogroup/koality/issues/630): the executor
reads those last results before the checks run (`last_results`).

With `include_values: false`, an alert has no diagnostics, error texts or identifiers, which may be or repeat values of
the data (https://github.com/ottogroup/koality/issues/740): it's made of the fields of `without_values` alone, not of
the checks' messages.
"""

import base64
import contextlib
import http.client
import json
import logging
import math
import os
import re
import socket
import ssl
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter
from collections.abc import Iterable, Sequence
from http import HTTPStatus
from typing import Any, NamedTuple

from koality.backends import Backend
from koality.checks import DataQualityCheck, _value_text
from koality.executor import _MISSING_DATA_MESSAGE, CheckExecutor, run_error_text
from koality.models import AlertConfig, Config, alert_url_problem
from koality.report import check_records, counts_line, json_report, run_metadata, summary
from koality.utils import escape_control

log = logging.getLogger(__name__)

#: Seconds to wait for a webhook to connect, and for each read of its answer
TIMEOUT = 10
#: Seconds an alert is sent for in all, tries again included: a webhook that hasn't answered by then has failed
DEADLINE = 30
# Tries of a webhook that answers 429 or 5xx, or can't be reached; the seconds to wait before the second and third,
# or a 429's Retry-After, up to _MAX_RETRY_WAIT
_ATTEMPTS = 3
_RETRY_WAITS = (1, 3)
_MAX_RETRY_WAIT = 5
# A message lists this many checks (or tables missing data), then how many more checks there are
_MAX_LISTED = 20
_MAX_MESSAGE_LENGTH = 500
# A path segment or query value is masked alone from this length: a secret (Slack's 24 characters), not a word
_MIN_MASKED_PART = 16
_MIN_MASKED_PATH = 8
# A shorter part (a user, a password, or a path segment or query value like a secret) is masked as a whole word
_MIN_MASKED_WORD = 4
# An HTTP error's body (and a reason phrase or error): read, masked, then cut to what's logged
_MAX_READ = 8 * 1024
_MAX_BODY_WAIT = 2
_MAX_LOGGED = 200
_VARIABLE = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")
_RESULTS = {"fail": "FAIL", "error": "ERROR", "warn": "WARN"}
# The fields of a check's record an alert with `include_values: false` sends: names and dates of the configuration,
# results, and numbers. A field added to the records (`check_records`) isn't sent until it's listed here
# (https://github.com/ottogroup/koality/issues/740)
_VALUE_FREE_FIELDS = (
    "bundle",
    "index",
    "check_type",
    "metric",
    "table",
    "column",
    "date",
    "result",
    "value",
    "lower_threshold",
    "upper_threshold",
    "duration_seconds",
    "insert_timestamp",
    "previous_result",
    "previous_metric",
)
# The results of missing data, a row per table, date and result in result_table, with the identifiers joined
_MISSING_DATA_METRICS = ("data_exists", "table_exists")
# Markup characters of Slack's mrkdwn and Teams' Markdown; an _ within a word (snake_case) is none
_UNDERSCORE = r"(?<![^\W_])_|_(?![^\W_])"
_SLACK_MARKUP = re.compile(rf"[*~`]|{_UNDERSCORE}")
_TEAMS_MARKUP = re.compile(rf"[\\*~`\[\]]|{_UNDERSCORE}")


def send_alerts(executor: CheckExecutor) -> bool:
    """Send the config's alerts about `executor`'s run, after it ran: a message per destination with checks to report.

    A destination gets a message if a check of a bundle that sends to it has a result in its `on`. Return whether an
    alert with `required` couldn't be sent (https://github.com/ottogroup/koality/issues/869).
    """
    found = destinations(executor.config)
    if not found:
        return False
    records = check_records(executor)
    # Each check's last result before the run, if an alert reads them (aligned with records, which are per check)
    last = executor.last_results
    with_last = [
        {**record, "previous_result": previous[0], "previous_metric": previous[1]}
        for record, check in zip(records, executor.checks, strict=True)
        for previous in [last.get(id(check)) or (None, None)]
    ]
    failed = False
    for alert, bundles in found:
        alert_records = _bundles_records(executor.config, with_last if alert.reads_history else records, bundles)
        listed, recovered, _ = _reported(alert_records, alert.on, changes=alert.changes)
        if listed or recovered:
            sent = _send(alert, payload(alert, executor.config.name, alert_records, run=run_metadata(executor)))
            failed |= alert.required and not sent
    return failed


def reads_history(config: Config) -> bool:
    """Return whether an alert of `config` compares the checks' results with their last ones (`last_results`)."""
    return any(alert.reads_history for alert, _ in destinations(config))


def last_results(
    checks: Sequence[DataQualityCheck],
    backend: Backend,
    result_table: str,
    identifier_column: str,
) -> dict[int, tuple[str, str] | None]:
    """Return each check's last RESULT and METRIC_NAME in `result_table` (by the check's `id`), None if it has none.

    Read before the checks run (https://github.com/ottogroup/koality/issues/630): the latest of its own results (same
    METRIC_NAME, TABLE, COLUMN and identifier), of any date, and of the missing data of a table it reads (one of a
    two-table check's) whose identifiers include its own (a FAIL, or a WARN with `missing_data: warn`). Missing data is
    a row per table, date and result, for all checks of the table with an identifier, so it's taken for each, also
    one that another check's filters found no rows for. Checks of the run with the same key (e.g. a check twice, once
    `monitor_only`) can't be told apart in result_table: they have none, with a warning.
    """
    keys = Counter(_key(check) for check in checks)
    if shared := sorted({_key(check) for check in checks if keys[_key(check)] > 1}, key=str):
        log.warning(
            "Checks of the run have the same metric, table, column and identifier (%s), so their last results in "
            "result_table can't be told apart: alerts take their results as changed",
            "; ".join(f"{escape_control(str(identifier))}: {name} on {table}" for name, table, _, identifier in shared),
        )
    metric_names = sorted({check.name for check in checks} | set(_MISSING_DATA_METRICS))
    tables = sorted({table for check in checks for table in [check.table, *check.source_tables()] if table})
    rows = backend.read_latest(result_table, identifier_column, metric_names, tables)
    own: dict[tuple, dict] = {}
    missing: dict[str, list[dict]] = {}
    for row in rows:
        if row["METRIC_NAME"] in _MISSING_DATA_METRICS:
            missing.setdefault(row["TABLE"], []).append(row)
        else:
            own[row["METRIC_NAME"], row["TABLE"], row["COLUMN"], row["IDENTIFIER"]] = row
    # By the run's identifiers, which a joined one of missing data is split into, once per row
    known = {str(check.identifier) for check in checks}
    listed = {joined: _identifiers(joined, known) for joined in {str(row["IDENTIFIER"]) for row in rows}}
    found: dict[int, tuple[str, str] | None] = {}
    for check in checks:
        if keys[_key(check)] > 1:
            found[id(check)] = None
            continue
        # Its own row first, which max() keeps over missing data of the same run (e.g. another check's filters')
        candidates = [] if (row := own.get(_key(check))) is None else [row]
        candidates += [
            row
            # A two-table check's missing table is of its label, its missing data of its tables
            for table in dict.fromkeys([check.table, *check.source_tables()])
            for row in missing.get(table, [])
            if str(check.identifier) in listed[str(row["IDENTIFIER"])]
        ]
        latest = max(candidates, key=_inserted) if candidates else None
        found[id(check)] = None if latest is None else (latest["RESULT"], latest["METRIC_NAME"])
    return found


def _key(check: DataQualityCheck) -> tuple:
    """Return a check's key in result_table: its METRIC_NAME, TABLE, COLUMN and identifier."""
    return (check.name, check.table, check.check_column, check.identifier)


def _identifiers(joined: str, known: Iterable[str]) -> set[str]:
    """Return the `known` identifiers in `joined`, identifiers joined by ", " (`CheckExecutor.aggregate_values`).

    Not split at each ", ", which an identifier may have too (e.g. `shop IN (AT, DE)`): read from the start, a known
    identifier, the longest first, or else the text up to the next ", " (another run's identifier). From the end
    back, each item's start once, so that thousands of identifiers take no recursion.

    >>> sorted(_identifiers("DE, IN (AT, DE, FR)", {"DE", "IN (AT, DE, FR)"})), _identifiers("FR", {"F"})
    (['DE', 'IN (AT, DE, FR)'], set())
    """
    # The known identifiers by their first item, the longest first
    by_first: dict[str, list[str]] = {}
    for identifier in sorted(set(known), key=len, reverse=True):
        by_first.setdefault(identifier.split(", ", 1)[0], []).append(identifier)
    starts = [0, *(match.end() for match in re.finditer(", ", joined))]
    # The known identifiers of a reading from each item's start to the end, None if there's none
    found: dict[int, set[str] | None] = {len(joined): set()}
    for start in reversed(starts):
        end = joined.find(", ", start)
        item = joined[start:] if end < 0 else joined[start:end]
        found[start] = None
        for identifier, is_known in [*((known_, True) for known_ in by_first.get(item, [])), (item, False)]:
            if not joined.startswith(identifier, start):
                continue
            after = start + len(identifier)
            if after == len(joined):
                rest = found[after]
            elif joined.startswith(", ", after):
                rest = found.get(after + 2)
            else:
                continue
            if rest is not None:
                found[start] = rest | ({identifier} if is_known else set())
                break
    return found[0] or set()


def _inserted(row: dict) -> tuple:
    """Return a key that orders rows by INSERT_TIMESTAMP, one without first."""
    return (0,) if row["INSERT_TIMESTAMP"] is None else (1, row["INSERT_TIMESTAMP"])


def _reported(
    records: list[dict[str, Any]],
    on: Sequence[str],
    *,
    changes: bool,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], int]:
    """Return the `records` an alert reports: those listed, those recovered, and how many are left out as unchanged.

    Listed are those with a result in `on`; with `changes`, only those whose result isn't their `previous_result`.
    Recovered, with `recovered` in `on`, are those that pass after a last result in `on` (fail, error or warn), or,
    with `recovered` alone, after one that failed or errored.
    """
    results = {_RESULTS[result] for result in on if result in _RESULTS}
    matching = [record for record in records if record["result"] in results]
    # Also a FAIL of missing data after one of the check's thresholds (or the other way round): another metric
    listed = [
        record
        for record in matching
        if not changes
        or record.get("previous_result") != record["result"]
        or record.get("previous_metric") != record.get("metric")
    ]
    recovered: list[dict[str, Any]] = []
    if "recovered" in on:
        # From a result the alert is on; with `recovered` alone, from a failure or error
        failed = {_RESULTS[result] for result in on if result in _RESULTS} or {"FAIL", "ERROR"}
        recovered = [
            record for record in records if record["result"] == "SUCCESS" and record.get("previous_result") in failed
        ]
    return listed, recovered, len(matching) - len(listed)


def send_run_error_alerts(
    config: Config,
    error: BaseException,
    *,
    checks_ran: bool = False,
    records: list[dict[str, Any]] | None = None,
    stopped_on: str | None = None,
    run: dict[str, Any] | None = None,
) -> bool:
    """Send `error`, which stopped a run, to the alerts with `error` in their `on`; return if a `required` one failed.

    It stopped the run before its checks had results (e.g. `database_setup` failed,
    https://github.com/ottogroup/koality/issues/216), or with `checks_ran`, after them, writing their results
    (`result_table` or `log_path`, https://github.com/ottogroup/koality/issues/217). Then a webhook's body has the
    `records` (`check_records`) of the bundles that send to it, as the checks' alert
    (https://github.com/ottogroup/koality/issues/354), and the `run`'s metadata (`run_metadata`), if given. With
    `stopped_on`, it stopped a run of several days on that day, after the `records` of the days before had results
    (https://github.com/ottogroup/koality/issues/539).
    """
    # One message per destination: alerts that differ only in `changes` get the same error
    failed = False
    for alert, bundles in _urls(config):
        if "error" in alert.on:
            alert_records = [] if records is None else _bundles_records(config, records, bundles)
            sent = _send(
                alert,
                payload(
                    alert,
                    config.name,
                    alert_records,
                    error=error,
                    checks_ran=checks_ran,
                    stopped_on=stopped_on,
                    run=run,
                ),
            )
            failed |= alert.required and not sent
    return failed


def _bundles_records(config: Config, records: list[dict[str, Any]], bundles: set[int]) -> list[dict[str, Any]]:
    """Return the `records` of the checks of the bundles at the positions `bundles` of `config`.

    By the bundle's name, as a run of some of the checks (https://github.com/ottogroup/koality/issues/537) or of several
    days has records of some bundles, or several of a check.
    """
    names = {config.check_bundles[position].name for position in bundles}
    return [record for record in records if record["bundle"] in names]


def destinations(config: Config) -> list[tuple[AlertConfig, set[int]]]:
    """Return each distinct alert of `config` with the positions of the bundles that send it.

    A bundle sends its `defaults.alerts`, or, without them, the global `defaults.alerts`. Bundles that send the same
    alert (type, URL, `on` in any order, `changes` and `include_values`) share its message, `required` if one is.
    """
    found: dict[tuple, tuple[AlertConfig, set[int]]] = {}
    for position, bundle in enumerate(config.check_bundles):
        alerts = config.defaults.alerts if bundle.defaults.alerts is None else bundle.defaults.alerts
        for alert in alerts:
            key = (alert.type, alert.url.strip(), frozenset(alert.on), alert.changes, alert.include_values)
            known, positions = found.get(key, (alert, set()))
            found[key] = (_required_if(known, alert), positions | {position})
    return list(found.values())


def _required_if(alert: AlertConfig, other: AlertConfig) -> AlertConfig:
    """Return `alert`, `required` if `other` is, as they share a message."""
    return alert.model_copy(update={"required": True}) if other.required and not alert.required else alert


def _urls(config: Config) -> list[tuple[AlertConfig, set[int]]]:
    """Return `destinations`, those that differ only in `changes` or `include_values` as one, for a run's error.

    Their checks' messages differ, not more. One with `include_values: false` makes it the shared one's, as the
    message (a webhook's has the checks' records) is of the bundles of both.
    """
    merged: dict[tuple, tuple[AlertConfig, set[int]]] = {}
    for alert, bundles in destinations(config):
        key = (alert.type, alert.url.strip(), frozenset(alert.on))
        known, positions = merged.get(key, (alert, set()))
        shared = _required_if(known, alert) if alert.include_values else _required_if(alert, known)
        merged[key] = (shared, positions | bundles)
    return list(merged.values())


def url_warnings(config: Config) -> list[str]:
    """Return why an alert of `config` won't be sent to its URL, per alert, without the URL, for `koality validate`.

    A URL from environment variables that are set, or one the config's validation leaves to sending: an `@` after a
    host without a dot, taken for an unencoded user or password (`alert_url_problem`), which a URL to a service's
    dotless host (`http://relay:8080/notify?to=team@corp.example`) has too
    (https://github.com/ottogroup/koality/issues/466).
    """
    found = []
    for alert, bundles in _urls(config):
        try:
            problem = alert_url_problem(resolve_url(alert.url).strip())
        except ValueError:
            # An environment variable that isn't set here, maybe where it runs
            continue
        if problem:
            names = ", ".join(config.check_bundles[position].name for position in sorted(bundles))
            found.append(f"The {alert.type} alert of {names} won't be sent: {problem}")
    return found


def without_values(record: dict[str, Any]) -> dict[str, Any]:
    """Return a check's `record` (`check_records`) for an alert with `include_values: false`.

    Without values of the data, but for the measured value (a MaxCheck's is a row's): with the fields of
    `_VALUE_FREE_FIELDS` alone. `identifier` and `diagnostics` are None (an identifier may be a value, e.g.
    `customer_id=4711`), and `message`, for a failed, errored or warning check, is made from those fields anew, not
    from the check's, which may list values or quote one in an error. Only missing data's is the check's, up to its
    identifiers: the table (a two-table check's empty one, which no field has) and the date, or "any date".
    """
    found = {field: record[field] for field in _VALUE_FREE_FIELDS if field in record}
    missing_data = _missing_data(record)
    text = missing_data[0] if missing_data else _value_free_message(found)
    return {**found, "identifier": None, "message": text, "diagnostics": None}


def _value_free_message(record: dict[str, Any]) -> str | None:
    """Return why the check of `record` (with `_VALUE_FREE_FIELDS` alone) failed, errored or warned, None if not."""
    result, metric, table, date = (record.get(field) for field in ("result", "metric", "table", "date"))
    if result not in _RESULTS.values():
        return None
    if result == "ERROR":
        return f"Metric {metric} errored on {date} for {table} (see the run's log)"
    lower, upper = record.get("lower_threshold"), record.get("upper_threshold")
    lower, upper = -math.inf if lower is None else lower, math.inf if upper is None else upper
    value = record.get("value")
    return (
        f"Metric {metric} {'failed' if result == 'FAIL' else 'warned'} on {date} for {table}. "
        f"Value {'NULL' if value is None else _value_text(value, lower, upper)} is not between {lower} and {upper}."
    )


def _missing_data(record: dict[str, Any]) -> tuple[str, str] | None:
    """Return what the missing data (or table) of `record` is of, and its identifiers; None for another result.

    Split at the first ` for: ` of its message, so an identifier's text is never in the former.
    """
    if record.get("metric") not in _MISSING_DATA_METRICS:
        return None
    match = _MISSING_DATA_MESSAGE.fullmatch(record["message"] or "")
    return None if match is None else (match[1], match[2].strip())


def message(
    name: str,
    records: list[dict[str, Any]],
    on: Sequence[str],
    error: BaseException | None = None,
    *,
    checks_ran: bool = False,
    stopped_on: str | None = None,
    changes: bool = False,
    include_values: bool = True,
) -> tuple[str, list[str]]:
    """Return an alert's title and lines: the counts, then a line per check with a result in `on`, or the error.

    Missing data (or a missing table) is a line per table and date, with its identifiers and number of checks, as in
    the log, before the other checks' lines (https://github.com/ottogroup/koality/issues/564). With `checks_ran`, the
    error stopped the run after its checks, writing their results; with `stopped_on`, a run of several days on
    that day, after the `records` had results. With `changes` and `recovered` in `on`, see `_reported`: the
    recovered checks' lines follow, then how many checks were left out as unchanged. Without `include_values`, a
    line has the message of `without_values`, and missing data's no identifiers.
    """
    if error is not None:
        if stopped_on is not None:
            line = f"The run failed on {stopped_on}, after {len(records)} checks had results: {run_error_text(error)}"
        elif checks_ran:
            line = f"The run's checks ran, but writing their results failed: {run_error_text(error)}"
        else:
            line = f"The run failed before its checks had results: {run_error_text(error)}"
        return f"💥 koality: {name}", [line]
    listed, recovered, unchanged = _reported(records, on, changes=changes)
    # Per what's missing and result: a FAIL, or a WARN with missing_data: warn
    missing: dict[tuple[str, str], list[str]] = {}
    items: list[tuple[str, int]] = []
    for record in listed:
        missing_data = _missing_data(record)
        if missing_data:
            missing.setdefault((missing_data[0], record["result"]), []).append(missing_data[1])
        else:
            reason = (record if include_values else without_values(record))["message"]
            items.append((_of_check(record) + _shorten(reason or record["result"]), 1))
    items[:0] = [
        (
            _shorten(subject + (f" for: {CheckExecutor.aggregate_values(identifiers)}" if include_values else ""))
            + f" ({len(identifiers)} check{'s' if len(identifiers) > 1 else ''}"
            + f"{', warned' if result == 'WARN' else ''})",
            len(identifiers),
        )
        for (subject, result), identifiers in missing.items()
    ]
    items += [
        (
            _of_check(record)
            + _shorten(
                # As a failure's message: which of its results, one per identifier and day
                # (https://github.com/ottogroup/koality/issues/870)
                (f"{escape_control(str(record['identifier']))}: " if include_values else "")
                + f"Metric {record['metric']}",
            )
            + f" passes again on {record['date']} (last result: {record['previous_result']})",
            1,
        )
        for record in recovered
    ]
    lines = [counts_line(summary(records)), *(text for text, _ in items[:_MAX_LISTED])]
    if len(items) > _MAX_LISTED:
        lines.append(f"… and {sum(checks for _, checks in items[_MAX_LISTED:])} more")
    if unchanged:
        lines.append(f"{unchanged} more check{'s' if unchanged > 1 else ''} with the same result as in their last run")
    # Only warnings: none of the alert's checks failed the run; only recoveries: none fails (or warns, with warn in
    # on), also one that isn't listed
    failing = {"FAIL", "ERROR", *(("WARN",) if "warn" in on else ())}
    if not listed and recovered:
        failed = [record for record in records if record["result"] in failing]
        icon = "✅" if not failed else "⚠️" if all(record["result"] == "WARN" for record in failed) else "❌"
    else:
        icon = "⚠️" if listed and all(record["result"] == "WARN" for record in listed) else "❌"
    return f"{icon} koality: {name}", lines


def _of_check(record: dict[str, Any]) -> str:
    """Return the start of an alert's line about the check of `record`."""
    return f"{record['bundle']}, check {record['index']} ({record['check_type']}): "


def payload(
    alert: AlertConfig,
    name: str,
    records: list[dict[str, Any]],
    error: BaseException | None = None,
    *,
    checks_ran: bool = False,
    stopped_on: str | None = None,
    run: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Return the JSON body that `alert` POSTs about `records` (or about `error`), in the format of its `type`.

    A webhook's has the JSON report, with the `run`'s metadata (`run_metadata`), if given. With the alert's
    `include_values: false`, all of it is of the `records` `without_values`.
    """
    title, (first, *items) = message(
        name,
        records,
        alert.on,
        error,
        checks_ran=checks_ran,
        stopped_on=stopped_on,
        changes=alert.changes,
        include_values=alert.include_values,
    )
    if alert.type == "slack":
        lines = [f"*{_slack(title)}*", _slack(first), *(f"• {_slack(item)}" for item in items)]
        return {"text": "\n".join(lines)}
    if alert.type == "teams":
        body = [
            {"type": "TextBlock", "text": _teams(title), "weight": "Bolder", "size": "Medium", "wrap": True},
            {"type": "TextBlock", "text": _teams(first), "wrap": True},
        ]
        if items:
            body.append({"type": "TextBlock", "text": "\n".join(f"- {_teams(item)}" for item in items), "wrap": True})
        card = {
            "$schema": "http://adaptivecards.io/schemas/adaptive-card.json",
            "type": "AdaptiveCard",
            "version": "1.4",
            "msteams": {"width": "Full"},
            "body": body,
        }
        return {
            "type": "message",
            "attachments": [{"contentType": "application/vnd.microsoft.card.adaptive", "content": card}],
        }
    text = "\n".join([title, first, *(f"- {item}" for item in items)])
    extra = {} if error is None else {"error": run_error_text(error)}
    if not alert.include_values:
        records = [without_values(record) for record in records]
    return {"text": text, **json_report(name, records, run), **extra}


def resolve_url(url: str) -> str:
    """Return `url` with each `${VAR}` replaced with the environment variable `VAR`; a ValueError if one is unset."""

    def replace(match: re.Match) -> str:
        name = match.group(1)
        if name not in os.environ:
            msg = f"the environment variable {name} of its URL isn't set"
            raise ValueError(msg)
        return os.environ[name]

    return _VARIABLE.sub(replace, url)


def _send(alert: AlertConfig, body: dict[str, Any]) -> bool:
    """POST `body` to `alert`'s URL; return whether it was sent, log, but don't raise, if not. The URL is never logged.

    Within `DEADLINE` seconds in all (https://github.com/ottogroup/koality/issues/677), a `429`, a `5xx` or a
    webhook that can't be reached is tried again, `_ATTEMPTS` times in all, after its `Retry-After` or `_RETRY_WAITS`
    (https://github.com/ottogroup/koality/issues/674); the last failure is logged.
    """
    url, host = "", "?"
    try:
        url = resolve_url(alert.url).strip()
        host = _http_host(url)
        headers = {"Content-Type": "application/json", "User-Agent": "koality"}
        parts = urllib.parse.urlsplit(url)
        if credentials := _basic_credentials(parts):
            # urllib would take user:password@host for the host: sent as basic authentication instead
            headers["Authorization"] = f"Basic {credentials}"
        if "@" in parts.netloc:
            url_sent = urllib.parse.urlunsplit(parts._replace(netloc=parts.netloc.rpartition("@")[2]))
        else:
            url_sent = url
        answer = _post(alert, host, url_sent, json.dumps(body).encode("utf-8"), headers)
    except _UrlError as e:
        _log_failure(alert, host, str(e))
    except Exception as e:  # noqa: BLE001 - an alert never fails the run
        _log_failure(alert, host, _masked(str(e) or type(e).__name__, url))
    else:
        if answer is None:
            log.info("Sent the %s alert to %s", alert.type, host)
            return True
        if isinstance(answer, _Answer):
            # The reason phrase is the server's too (https://github.com/ottogroup/koality/issues/466), and a server
            # may repeat the requested path (e.g. "Cannot POST /hooks/<secret>") in its body
            detail = _masked(answer.body.decode("utf-8", errors="replace").strip(), url)
            reason = f"HTTP {answer.status} {_masked(answer.reason, url)}"
            _log_failure(alert, host, reason + (f": {detail}" if detail else ""))
        else:
            _log_failure(alert, host, _failure_text(answer, url))
    return False


class _Answer(NamedTuple):
    """A webhook's answer other than a success: its status, reason phrase, `Retry-After` and its body's start."""

    status: int
    reason: str
    retry_after: str | None
    body: bytes


class _DeadlineError(TimeoutError):
    """The webhook didn't answer within `DEADLINE`."""


def _post(alert: AlertConfig, host: str, url: str, data: bytes, headers: dict[str, str]) -> _Answer | Exception | None:
    """POST `data` to `url` until it's sent, fails for good, or `DEADLINE` passed: None if it was sent, else why not."""
    deadline = time.monotonic() + DEADLINE
    answer: _Answer | Exception | None = None
    for attempt in range(1, _ATTEMPTS + 1):
        # A new request each time: a proxy's handler changes the one it sends (an HTTPS one's to plain HTTP)
        request = urllib.request.Request(url, data=data, headers=headers, method="POST")  # noqa: S310 - http(s) only
        previous, answer = answer, _attempt(request, deadline)
        wait = _retry_wait(answer, attempt)
        if wait is None or time.monotonic() + wait >= deadline:
            # A last try that timed out, e.g. with little time left: the failure before it says more
            return previous if previous is not None and _timed_out(answer) else answer
        log.info("The %s alert to %s failed (%s), trying again in %g s", alert.type, host, _status(answer), wait)
        time.sleep(wait)
    return answer


def _attempt(request: urllib.request.Request, deadline: float) -> _Answer | Exception | None:
    """POST `request` once by `deadline` (`time.monotonic()`): None if it was sent, else its answer or error.

    A socket's timeout is per read, so a server that answers a byte at a time never reaches it: the request runs in a
    thread that is given up at the deadline, its connection shut down (https://github.com/ottogroup/koality/issues/677).
    A success's body isn't read, an error's only its start.
    """
    sockets = _Sockets()
    outcome: dict[str, _Answer | Exception | None] = {}

    def post() -> None:
        try:
            opener = urllib.request.build_opener(_NoRedirect, _HTTPHandler(sockets), _HTTPSHandler(sockets))
            timeout = max(min(TIMEOUT, deadline - time.monotonic()), 0.001)
            try:
                with opener.open(request, timeout=timeout):
                    outcome["answer"] = None
            except urllib.error.HTTPError as e:
                with contextlib.closing(e):
                    # Its status first: a body that doesn't come within the deadline is left out
                    answer = _Answer(e.code, str(e.reason), (e.headers or {}).get("Retry-After"), b"")
                    outcome["answer"] = answer
                    answered.set()
                    with contextlib.suppress(Exception):  # only for the log
                        outcome["answer"] = answer._replace(body=e.read(_MAX_READ))
        except Exception as e:  # noqa: BLE001 - logged by _send
            outcome["answer"] = e
        finally:
            answered.set()

    answered = threading.Event()
    thread = threading.Thread(target=post, name="koality-alert", daemon=True)
    thread.start()
    answered.wait(max(deadline - time.monotonic(), 0))
    # An error's body, for the log, gets a few seconds more, not the time left to try again
    thread.join(max(min(_MAX_BODY_WAIT, deadline - time.monotonic()), 0))
    if not thread.is_alive():
        return outcome.get("answer", _DeadlineError())
    # Given up: what the thread makes of its connection shut down (e.g. a status line cut short) isn't the answer
    answer = outcome.get("answer")
    sockets.shut_down()
    return answer if isinstance(answer, _Answer) else _DeadlineError()


def _retry_wait(answer: _Answer | Exception | None, attempt: int) -> float | None:
    """Return the seconds to wait before trying `answer`'s request again after `attempt`, or None not to.

    For a `429` or a `5xx` its `Retry-After` in seconds (capped), or a connection that failed before the request was
    sent (urllib's `URLError`), but for TLS's errors, e.g. a certificate that isn't trusted, which stay. Not for one
    that failed or timed out while waiting for the answer: the webhook may have taken the alert.
    """
    if answer is None or attempt >= _ATTEMPTS:
        return None
    wait = _RETRY_WAITS[attempt - 1]
    if isinstance(answer, _Answer):
        if answer.status != HTTPStatus.TOO_MANY_REQUESTS and answer.status < HTTPStatus.INTERNAL_SERVER_ERROR:
            return None
        with contextlib.suppress(ValueError):
            retry_after = float((answer.retry_after or "").strip())
            wait = min(max(retry_after, 0), _MAX_RETRY_WAIT) if math.isfinite(retry_after) else wait
        return wait
    # Not one of the configuration (e.g. a socks5:// proxy urllib can't use), whose reason is a text
    if not isinstance(answer, urllib.error.URLError) or not isinstance(answer.reason, OSError):
        return None
    # TLS's errors stay, but for a connection closed during the handshake, as one reset before it
    closed = isinstance(answer.reason, ssl.SSLEOFError | ssl.SSLZeroReturnError)
    return None if isinstance(answer.reason, ssl.SSLError) and not closed else wait


def _timed_out(answer: _Answer | Exception | None) -> bool:
    """Return whether `answer` is a timeout: of the whole send, of a read, of connecting, or of the TLS handshake."""
    reason = answer.reason if isinstance(answer, urllib.error.URLError) else answer
    return isinstance(reason, TimeoutError)


def _failure_text(error: Exception, url: str) -> str:
    """Return why a try failed with `error`, for the log; never with the bytes of an answer cut short or not HTTP."""
    if _timed_out(error):
        return f"no answer in time ({TIMEOUT} seconds to connect and for each read, {DEADLINE} seconds in all)"
    if isinstance(error, http.client.RemoteDisconnected):
        return "the connection was closed without an answer"
    if isinstance(error, http.client.HTTPException):
        # E.g. BadStatusLine, whose text is the line received
        return f"an answer that isn't HTTP ({type(error).__name__})"
    return _masked(str(error) or type(error).__name__, url)


def _status(answer: _Answer | Exception | None) -> str:
    return f"HTTP {answer.status}" if isinstance(answer, _Answer) else type(answer).__name__


class _Sockets:
    """The sockets of a try's connection, shut down when it's given up: the reads waiting on them end."""

    def __init__(self) -> None:
        self._sockets: list[socket.socket] = []
        self._lock = threading.Lock()
        self._given_up = False

    def add(self, sock: socket.socket) -> socket.socket:
        """Add `sock`, a new one, and return it; shut down if the try was given up meanwhile."""
        with self._lock:
            self._sockets.append(sock)
            if self._given_up:
                _shut_down(sock)
        return sock

    def shut_down(self) -> None:
        """Shut the sockets down, and any added later."""
        with self._lock:
            self._given_up = True
            for sock in self._sockets:
                _shut_down(sock)


def _shut_down(sock: socket.socket) -> None:
    with contextlib.suppress(OSError):
        # The base class's: an SSLSocket's own would drop its TLS state under the thread reading it
        socket.socket.shutdown(sock, socket.SHUT_RDWR)


class _HTTPConnection(http.client.HTTPConnection):
    """An HTTP connection that adds its socket to `sockets` (a proxy's too), for `_attempt` to shut it down."""

    def __init__(self, *args: Any, sockets: _Sockets, **kwargs: Any) -> None:  # noqa: ANN401
        super().__init__(*args, **kwargs)
        create = self._create_connection
        self._create_connection = lambda *args, **kwargs: sockets.add(create(*args, **kwargs))


class _HTTPSConnection(http.client.HTTPSConnection):
    """An HTTPS connection that adds its sockets, TCP's (a proxy's too) and TLS's, to `sockets`, for `_attempt`.

    The TLS handshake in between ends within `TIMEOUT` (Python's limit for all of it, not for each read).
    """

    def __init__(self, *args: Any, sockets: _Sockets, **kwargs: Any) -> None:  # noqa: ANN401
        super().__init__(*args, **kwargs)
        self._sockets = sockets
        create = self._create_connection
        self._create_connection = lambda *args, **kwargs: sockets.add(create(*args, **kwargs))

    def connect(self) -> None:
        super().connect()
        self._sockets.add(self.sock)


class _HTTPHandler(urllib.request.HTTPHandler):
    def __init__(self, sockets: _Sockets) -> None:
        super().__init__()
        self._sockets = sockets

    def http_open(self, req: urllib.request.Request) -> http.client.HTTPResponse:
        return self.do_open(self._connection, req)

    def _connection(self, host: str, /, **kwargs: Any) -> http.client.HTTPConnection:  # noqa: ANN401
        """Return a connection to `host` that adds its socket to the handler's sockets."""
        return _HTTPConnection(host, sockets=self._sockets, **kwargs)


class _HTTPSHandler(urllib.request.HTTPSHandler):
    def __init__(self, sockets: _Sockets) -> None:
        super().__init__()
        self._sockets = sockets

    def https_open(self, req: urllib.request.Request) -> http.client.HTTPResponse:
        return self.do_open(self._connection, req)

    def _connection(self, host: str, /, **kwargs: Any) -> http.client.HTTPSConnection:  # noqa: ANN401
        """Return a connection to `host` that adds its sockets to the handler's sockets."""
        return _HTTPSConnection(host, sockets=self._sockets, **kwargs)


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *_: object, **__: object) -> None:
        """Don't follow a redirect: its HTTPError is logged as a failure to send."""
        return


def _masked(text: str, url: str) -> str:
    """Return `text`, a server's or an error's, for the log: `url` and the proxies' credentials masked, then cut.

    The credentials of `HTTP_PROXY`, `HTTPS_PROXY` and the like, which urllib sends to the proxy as
    `Proxy-Authorization`, a proxy may repeat (https://github.com/ottogroup/koality/issues/673).
    """
    text = _mask_url(text, url)
    proxies = {}
    with contextlib.suppress(Exception):  # a platform's settings urllib couldn't read either
        proxies = urllib.request.getproxies()
    for scheme, proxy in proxies.items():
        if scheme != "no" and "@" in proxy:
            proxy_url = proxy if "://" in proxy else f"http://{proxy}"
            with contextlib.suppress(ValueError):
                # One that doesn't split isn't used for a request: not all of the text masked for it
                urllib.parse.urlsplit(proxy_url)
                text = _mask_url(text, proxy_url)
    return text[:_MAX_LOGGED]


def _mask_url(text: str, url: str) -> str:
    """Return `text` with `url` and the parts of it a server or http.client repeats as `<url>`.

    That's the selector (path and query, also quoted), the path or the query alone, a path segment or a query value
    alone, the user and the password, also percent-decoded, and the basic authentication's credentials as sent
    (base64, which a server echoing the request's headers repeats: https://github.com/ottogroup/koality/issues/498).
    A part shorter than 16 characters is masked alone if it is like a secret (`_like_a_secret`: Ab3x9Q, not a word
    such as services or a date such as 2016-06-01), as a whole word, but a password like one anywhere; a password that
    isn't, as a whole word too (not `pass` in `password`) (https://github.com/ottogroup/koality/issues/466). Otherwise
    a short part is masked only within a longer one.
    """
    try:
        parts = urllib.parse.urlsplit(url)
    except ValueError:
        # Not split, so not knowing what of it the text repeats (https://github.com/ottogroup/koality/issues/417)
        return "<url>"
    selector = parts.path + (f"?{parts.query}" if parts.query else "")
    # A query's values, or a parameter without one (?SECRET)
    alone = {*parts.path.split("/"), *(value if sep else key for key, sep, value in map(_pair, parts.query.split("&")))}
    # The user too, e.g. a token (https://<token>@host/...)
    credentials = {parts.username or "", parts.password or ""}
    pieces = {piece for piece in (parts.path, parts.query) if len(piece) >= _MIN_MASKED_PATH}
    pieces |= {piece for piece in alone | credentials if len(piece) >= _MIN_MASKED_PART}
    if basic := _basic_credentials(parts):
        # A short one only alone, not within other base64, but after a percent-encoded character (%20YTo%3D)
        short = len(basic) < _MIN_MASKED_PATH
        before = r"(?:(?<![0-9A-Za-z+/])|(?<=%[0-9A-Fa-f]{2}))" if short else ""
        after = r"(?![0-9A-Za-z+/=])" if short else ""
        text = re.sub(before + _escaped_pattern(basic) + after, "<url>", text)
    secrets = {url, selector, repr(selector)[1:-1], *pieces}
    secrets |= {decoded for decoded in _decoded(pieces | {selector}) if len(decoded) >= _MIN_MASKED_PATH}
    password = _decoded({parts.password}) if parts.password else set()
    secrets |= {piece for piece in password if len(piece) >= _MIN_MASKED_WORD and _like_a_secret(piece)}
    for secret in sorted(secrets, key=len, reverse=True):
        if len(secret) > 1:
            text = text.replace(secret, "<url>")
    words = {word for word in password if len(word) >= _MIN_MASKED_WORD}
    user = _decoded({parts.username}) if parts.username else set()
    words |= {word for word in _decoded(alone) | user if len(word) >= _MIN_MASKED_WORD and _like_a_secret(word)}
    for word in sorted(words, key=len, reverse=True):
        # After a percent-encoded character too (%3Apass), as in a URL the server repeats encoded
        text = re.sub(rf"(?:(?<![0-9A-Za-z])|(?<=%[0-9A-Fa-f]{{2}})){re.escape(word)}(?![0-9A-Za-z])", "<url>", text)
    return text


def _basic_credentials(parts: urllib.parse.SplitResult) -> str | None:
    """Return the base64 credentials of basic authentication that `parts` (a URL with `user:password@`) is sent with."""
    if "@" not in parts.netloc:
        return None
    user = urllib.parse.unquote(parts.username or "")
    password = urllib.parse.unquote(parts.password or "")
    return base64.b64encode(f"{user}:{password}".encode()).decode("ascii")


def _escaped_pattern(text: str) -> str:
    r"""Return a regular expression of ASCII `text`, each character also percent-encoded or JSON-escaped.

    As a server may repeat it, e.g. `/` also as `%2F`, `%2f`, `\u002F` or `\/`.
    """

    def either_case(code: str) -> str:
        return "".join(f"[{digit}{digit.lower()}]" if digit.isalpha() else digit for digit in code)

    pattern = ""
    for char in text:
        forms = [re.escape(char), "%" + either_case(f"{ord(char):02X}"), r"\\u" + either_case(f"{ord(char):04X}")]
        if char == "/":
            forms.append(r"\\/")
        pattern += f"(?:{'|'.join(forms)})"
    return pattern


def _like_a_secret(text: str) -> bool:
    """Return whether `text` (a short part of a URL) has a letter and a digit, as a token does, not a word or date."""
    return any(char.isalpha() for char in text) and any(char.isdigit() for char in text)


def _decoded(pieces: set[str]) -> set[str]:
    """Return `pieces`, also percent-decoded (p%40ss as p@ss, + as a space or not)."""
    return pieces | {decode(piece) for piece in pieces for decode in (urllib.parse.unquote, urllib.parse.unquote_plus)}


def _pair(parameter: str) -> tuple[str, str, str]:
    return parameter.partition("=")


class _UrlError(ValueError):
    """Why an alert's URL can't be sent to (`alert_url_problem`), without repeating it."""


def _http_host(url: str) -> str:
    """Return the host of `url`; a _UrlError if it can't be sent to (`alert_url_problem`)."""
    if problem := alert_url_problem(url):
        raise _UrlError(problem)
    return urllib.parse.urlsplit(url).hostname or ""


def _log_failure(alert: AlertConfig, host: str, reason: str) -> None:
    # The server's answer on one line, which can't add lines to the log (https://github.com/ottogroup/koality/issues/712)
    log.error("Could not send the %s alert to %s: %s", alert.type, host, escape_control(reason))


def _shorten(text: str) -> str:
    """Return `text` on one line, cut to a length a chat message shows (diagnostics can be long)."""
    text = " ".join(text.split())
    return text if len(text) <= _MAX_MESSAGE_LENGTH else text[: _MAX_MESSAGE_LENGTH - 1] + "…"


def _slack(text: str) -> str:
    """Return `text` (with names and values from the data) shown as it is in Slack's mrkdwn.

    Slack reads &, < and > as markup (e.g. <url|link>), unless escaped. It has no escape for `*`, `_`, `~` and
    backticks, so these get a zero-width space on each side, which keeps them from starting or ending bold, italics,
    strikethrough or code (https://github.com/ottogroup/koality/issues/672).
    """
    text = text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
    return _SLACK_MARKUP.sub(lambda match: f"\u200b{match[0]}\u200b", text)


def _teams(text: str) -> str:
    """Return `text` (with names and values from the data) shown as it is in a Teams card's Markdown.

    Its characters that start or end bold, italics, strikethrough, code or a link are backslash-escaped, and a `{{`,
    which starts a date or time function, broken with a zero-width space
    (https://github.com/ottogroup/koality/issues/672).
    """
    # A {{DATE(...)}} or {{TIME(...)}} would be formatted
    text = re.sub(r"\{(?=\{)", "{\u200b", _TEAMS_MARKUP.sub(r"\\\g<0>", text))
    # A list's marker at its start (an item's bundle "- orders" or "1. orders")
    return re.sub(r"^(?:([-+])|(\d+)\.)(?=\s)", lambda match: match[2] + "\\." if match[2] else "\\" + match[1], text)
