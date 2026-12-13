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
"""

import base64
import contextlib
import json
import logging
import os
import re
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Sequence
from typing import Any

from koality.executor import _MISSING_DATA_MESSAGE, CheckExecutor
from koality.models import AlertConfig, Config, alert_url_problem
from koality.report import check_records, counts_line, json_report, run_metadata, summary

log = logging.getLogger(__name__)

#: Seconds to wait for a webhook to answer
TIMEOUT = 10
# A message lists this many checks (or tables missing data), then how many more checks there are
_MAX_LISTED = 20
_MAX_MESSAGE_LENGTH = 500
# A path segment or query value is masked alone from this length: a secret (Slack's 24 characters), not a word
_MIN_MASKED_PART = 16
_MIN_MASKED_PATH = 8
# A shorter part (a user, a password, or a path segment or query value like a secret) is masked as a whole word
_MIN_MASKED_WORD = 4
# An HTTP error's body: read, masked, then cut to what's logged
_MAX_ERROR_READ = 8 * 1024
_MAX_ERROR_BODY = 200
_VARIABLE = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")
_RESULTS = {"fail": "FAIL", "error": "ERROR", "warn": "WARN"}


def send_alerts(executor: CheckExecutor) -> None:
    """Send the config's alerts about `executor`'s run, after it ran: a message per destination with checks to report.

    A destination gets a message if a check of a bundle that sends to it has a result in its `on`.
    """
    found = destinations(executor.config)
    if not found:
        return
    records = check_records(executor)
    for alert, bundles in found:
        alert_records = _bundles_records(executor.config, records, bundles)
        results = {_RESULTS[on] for on in alert.on}
        if any(record["result"] in results for record in alert_records):
            _send(alert, payload(alert, executor.config.name, alert_records, run=run_metadata(executor)))


def send_run_error_alerts(
    config: Config,
    error: BaseException,
    *,
    checks_ran: bool = False,
    records: list[dict[str, Any]] | None = None,
    stopped_on: str | None = None,
    run: dict[str, Any] | None = None,
) -> None:
    """Send `error`, which stopped a run, to the alerts with `error` in their `on`.

    It stopped the run before its checks had results (e.g. `database_setup` failed,
    https://github.com/ottogroup/koality/issues/216), or with `checks_ran`, after them, writing their results
    (`result_table` or `log_path`, https://github.com/ottogroup/koality/issues/217). Then a webhook's body has the
    `records` (`check_records`) of the bundles that send to it, as the checks' alert
    (https://github.com/ottogroup/koality/issues/354), and the `run`'s metadata (`run_metadata`), if given. With
    `stopped_on`, it stopped a run of several days on that day, after the `records` of the days before had results
    (https://github.com/ottogroup/koality/issues/539).
    """
    for alert, bundles in destinations(config):
        if "error" in alert.on:
            alert_records = [] if records is None else _bundles_records(config, records, bundles)
            _send(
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
    alert (type, URL and `on`, in any order) share its message.
    """
    found: dict[tuple, tuple[AlertConfig, set[int]]] = {}
    for position, bundle in enumerate(config.check_bundles):
        alerts = config.defaults.alerts if bundle.defaults.alerts is None else bundle.defaults.alerts
        for alert in alerts:
            key = (alert.type, alert.url.strip(), frozenset(alert.on))
            found.setdefault(key, (alert, set()))[1].add(position)
    return list(found.values())


def url_warnings(config: Config) -> list[str]:
    """Return why an alert of `config` won't be sent to its URL, per alert, without the URL, for `koality validate`.

    A URL from environment variables that are set, or one the config's validation leaves to sending: an `@` after a
    host without a dot, taken for an unencoded user or password (`alert_url_problem`), which a URL to a service's
    dotless host (`http://relay:8080/notify?to=team@corp.example`) has too
    (https://github.com/ottogroup/koality/issues/466).
    """
    found = []
    for alert, bundles in destinations(config):
        try:
            problem = alert_url_problem(resolve_url(alert.url).strip())
        except ValueError:
            # An environment variable that isn't set here, maybe where it runs
            continue
        if problem:
            names = ", ".join(config.check_bundles[position].name for position in sorted(bundles))
            found.append(f"The {alert.type} alert of {names} won't be sent: {problem}")
    return found


def message(
    name: str,
    records: list[dict[str, Any]],
    on: Sequence[str],
    error: BaseException | None = None,
    *,
    checks_ran: bool = False,
    stopped_on: str | None = None,
) -> tuple[str, list[str]]:
    """Return an alert's title and lines: the counts, then a line per check with a result in `on`, or the error.

    Missing data (or a missing table) is a line per table and date, with its identifiers and number of checks, as in
    the log, before the other checks' lines (https://github.com/ottogroup/koality/issues/564). With `checks_ran`, the
    error stopped the run after its checks, writing their results; with `stopped_on`, a run of several days on
    that day, after the `records` had results.
    """
    if error is not None:
        if stopped_on is not None:
            line = f"The run failed on {stopped_on}, after {len(records)} checks had results: {_error_text(error)}"
        elif checks_ran:
            line = f"The run's checks ran, but writing their results failed: {_error_text(error)}"
        else:
            line = f"The run failed before its checks had results: {_error_text(error)}"
        return f"💥 koality: {name}", [line]
    results = {_RESULTS[result] for result in on}
    listed = [record for record in records if record["result"] in results]
    # Per what's missing and result: a FAIL, or a WARN with missing_data: warn
    missing: dict[tuple[str, str], list[str]] = {}
    items: list[tuple[str, int]] = []
    for record in listed:
        match = (
            _MISSING_DATA_MESSAGE.fullmatch(record["message"] or "")
            if record.get("metric") in ("data_exists", "table_exists")
            else None
        )
        if match:
            missing.setdefault((match[1], record["result"]), []).append(match[2].strip())
        else:
            text = f"{record['bundle']}, check {record['index']} ({record['check_type']}): "
            items.append((text + _shorten(record["message"] or record["result"]), 1))
    items[:0] = [
        (
            _shorten(f"{subject} for: {CheckExecutor.aggregate_values(identifiers)}")
            + f" ({len(identifiers)} check{'s' if len(identifiers) > 1 else ''}"
            + f"{', warned' if result == 'WARN' else ''})",
            len(identifiers),
        )
        for (subject, result), identifiers in missing.items()
    ]
    lines = [counts_line(summary(records)), *(text for text, _ in items[:_MAX_LISTED])]
    if len(items) > _MAX_LISTED:
        lines.append(f"… and {sum(checks for _, checks in items[_MAX_LISTED:])} more")
    # Only warnings: none of the alert's checks failed the run
    icon = "⚠️" if listed and all(record["result"] == "WARN" for record in listed) else "❌"
    return f"{icon} koality: {name}", lines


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

    A webhook's has the JSON report, with the `run`'s metadata (`run_metadata`), if given.
    """
    title, (first, *items) = message(name, records, alert.on, error, checks_ran=checks_ran, stopped_on=stopped_on)
    if alert.type == "slack":
        # Slack reads &, < and > as markup (e.g. <url|link>), unless escaped
        lines = [f"*{_slack(title)}*", _slack(first), *(f"• {_slack(item)}" for item in items)]
        return {"text": "\n".join(lines)}
    if alert.type == "teams":
        body = [
            {"type": "TextBlock", "text": title, "weight": "Bolder", "size": "Medium", "wrap": True},
            {"type": "TextBlock", "text": first, "wrap": True},
        ]
        if items:
            body.append({"type": "TextBlock", "text": "\n".join(f"- {item}" for item in items), "wrap": True})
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
    extra = {} if error is None else {"error": _error_text(error)}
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


def _send(alert: AlertConfig, body: dict[str, Any]) -> None:
    """POST `body` to `alert`'s URL; log, but don't raise, if that fails. The URL, a secret, is never logged."""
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
        request = urllib.request.Request(  # noqa: S310 - http(s) only, checked above
            url_sent,
            data=json.dumps(body).encode("utf-8"),
            headers=headers,
            method="POST",
        )
        # Not redirected: urllib would turn the POST into a GET without its body
        with urllib.request.build_opener(_NoRedirect).open(request, timeout=TIMEOUT) as response:
            response.read()
    except urllib.error.HTTPError as e:
        detail = ""
        with contextlib.suppress(Exception):  # only for the log
            # A server may repeat the requested path (e.g. "Cannot POST /hooks/<secret>")
            response = e.read(_MAX_ERROR_READ).decode("utf-8", errors="replace").strip()
            detail = _mask_url(response, url)[:_MAX_ERROR_BODY]
        e.close()
        # The reason phrase is the server's too (https://github.com/ottogroup/koality/issues/466)
        reason = _mask_url(str(e.reason), url)
        _log_failure(alert, host, f"HTTP {e.code} {reason}" + (f": {detail}" if detail else ""))
    except _UrlError as e:
        _log_failure(alert, host, str(e))
    except Exception as e:  # noqa: BLE001 - an alert never fails the run
        _log_failure(alert, host, _mask_url(str(e) or type(e).__name__, url))
    else:
        log.info("Sent the %s alert to %s", alert.type, host)


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *_: object, **__: object) -> None:
        """Don't follow a redirect: its HTTPError is logged as a failure to send."""
        return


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
    log.error("Could not send the %s alert to %s: %s", alert.type, host, reason)


def _error_text(error: BaseException) -> str:
    # Only the type: the error's text may repeat database_setup's variables (e.g. a password in a connection string),
    # which the executor can't mask (https://github.com/ottogroup/koality/issues/216)
    return f"{type(error).__name__} (see the run's log)"


def _shorten(text: str) -> str:
    """Return `text` on one line, cut to a length a chat message shows (diagnostics can be long)."""
    text = " ".join(text.split())
    return text if len(text) <= _MAX_MESSAGE_LENGTH else text[: _MAX_MESSAGE_LENGTH - 1] + "…"


def _slack(text: str) -> str:
    return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
