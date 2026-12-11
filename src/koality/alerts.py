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
from typing import TYPE_CHECKING, Any

from koality.models import AlertConfig, Config
from koality.report import check_records, counts_line, json_report, summary

if TYPE_CHECKING:
    from koality.executor import CheckExecutor

log = logging.getLogger(__name__)

#: Seconds to wait for a webhook to answer
TIMEOUT = 10
# A message lists this many checks, then how many more there are
_MAX_LISTED = 20
_MAX_MESSAGE_LENGTH = 500
_VARIABLE = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")
_RESULTS = {"fail": "FAIL", "error": "ERROR", "warn": "WARN"}


def send_alerts(executor: "CheckExecutor") -> None:
    """Send the config's alerts about `executor`'s run, after it ran: a message per destination with checks to report.

    A destination gets a message if a check of a bundle that sends to it has a result in its `on`.
    """
    found = destinations(executor.config)
    if not found:
        return
    records = check_records(executor)
    positions = [position for position, bundle in enumerate(executor.config.check_bundles) for _ in bundle.checks]
    for alert, bundles in found:
        alert_records = [record for record, position in zip(records, positions, strict=True) if position in bundles]
        results = {_RESULTS[on] for on in alert.on}
        if any(record["result"] in results for record in alert_records):
            _send(alert, payload(alert, executor.config.name, alert_records))


def send_run_error_alerts(
    config: Config,
    error: BaseException,
    *,
    checks_ran: bool = False,
    records: list[dict[str, Any]] | None = None,
) -> None:
    """Send `error`, which stopped a run, to the alerts with `error` in their `on`.

    It stopped the run before its checks had results (e.g. `database_setup` failed,
    https://github.com/ottogroup/koality/issues/216), or with `checks_ran`, after them, writing their results
    (`result_table` or `log_path`, https://github.com/ottogroup/koality/issues/217). Then a webhook's body has the
    `records` (`check_records`) of the bundles that send to it, as the checks' alert
    (https://github.com/ottogroup/koality/issues/354).
    """
    positions = [position for position, bundle in enumerate(config.check_bundles) for _ in bundle.checks]
    for alert, bundles in destinations(config):
        if "error" in alert.on:
            alert_records = (
                []
                if records is None
                else [record for record, position in zip(records, positions, strict=True) if position in bundles]
            )
            _send(alert, payload(alert, config.name, alert_records, error=error, checks_ran=checks_ran))


def destinations(config: Config) -> list[tuple[AlertConfig, set[int]]]:
    """Return each distinct alert of `config` with the positions of the bundles that send it.

    A bundle sends its `defaults.alerts`, or, without them, the global `defaults.alerts`. Bundles that send the same
    alert (type, URL and `on`, in any order) share its message.
    """
    found: dict[tuple, tuple[AlertConfig, set[int]]] = {}
    for position, bundle in enumerate(config.check_bundles):
        alerts = config.defaults.alerts if bundle.defaults.alerts is None else bundle.defaults.alerts
        for alert in alerts:
            key = (alert.type, alert.url, frozenset(alert.on))
            found.setdefault(key, (alert, set()))[1].add(position)
    return list(found.values())


def message(
    name: str,
    records: list[dict[str, Any]],
    on: Sequence[str],
    error: BaseException | None = None,
    *,
    checks_ran: bool = False,
) -> tuple[str, list[str]]:
    """Return an alert's title and lines: the counts, then a line per check with a result in `on`, or the error.

    With `checks_ran`, the error stopped the run after its checks, writing their results.
    """
    if error is not None:
        if checks_ran:
            line = f"The run's checks ran, but writing their results failed: {_error_text(error)}"
        else:
            line = f"The run failed before its checks had results: {_error_text(error)}"
        return f"💥 koality: {name}", [line]
    results = {_RESULTS[result] for result in on}
    listed = [record for record in records if record["result"] in results]
    lines = [counts_line(summary(records))]
    lines += [
        f"{record['bundle']}, check {record['index']} ({record['check_type']}): "
        f"{_shorten(record['message'] or record['result'])}"
        for record in listed[:_MAX_LISTED]
    ]
    if len(listed) > _MAX_LISTED:
        lines.append(f"… and {len(listed) - _MAX_LISTED} more")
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
) -> dict[str, Any]:
    """Return the JSON body that `alert` POSTs about `records` (or about `error`), in the format of its `type`."""
    title, (first, *items) = message(name, records, alert.on, error, checks_ran=checks_ran)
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
    return {"text": text, **json_report(name, records), **extra}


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
        if any(ord(char) < 0x20 or ord(char) == 0x7F for char in url):  # noqa: PLR2004
            # e.g. a secret wrapped across lines: urlsplit drops \t, \r and \n, so _mask_url wouldn't find what
            # http.client repeats (https://github.com/ottogroup/koality/issues/418)
            msg = "its URL contains a control character (e.g. a line break)"
            raise ValueError(msg)  # noqa: TRY301
        host = _http_host(url)
        headers = {"Content-Type": "application/json", "User-Agent": "koality"}
        parts = urllib.parse.urlsplit(url)
        if "@" in parts.netloc:
            # urllib would take user:password@host for the host: sent as basic authentication instead
            user = urllib.parse.unquote(parts.username or "")
            password = urllib.parse.unquote(parts.password or "")
            headers["Authorization"] = "Basic " + base64.b64encode(f"{user}:{password}".encode()).decode("ascii")
            url = urllib.parse.urlunsplit(parts._replace(netloc=parts.netloc.rpartition("@")[2]))
        request = urllib.request.Request(  # noqa: S310 - http(s) only, checked above
            url,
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
            detail = _mask_url(e.read(200).decode("utf-8", errors="replace").strip(), url)
        e.close()
        _log_failure(alert, host, f"HTTP {e.code} {e.reason}" + (f": {detail}" if detail else ""))
    except Exception as e:  # noqa: BLE001 - an alert never fails the run
        _log_failure(alert, host, _mask_url(str(e) or type(e).__name__, url))
    else:
        log.info("Sent the %s alert to %s", alert.type, host)


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *_: object, **__: object) -> None:
        """Don't follow a redirect: its HTTPError is logged as a failure to send."""
        return


def _mask_url(text: str, url: str) -> str:
    """Return `text` with `url` and its path and query (which http.client repeats, e.g. quoted) as `<url>`."""
    try:
        parts = urllib.parse.urlsplit(url)
    except ValueError:
        # Masking must not raise out of _send (https://github.com/ottogroup/koality/issues/417)
        return text.replace(url, "<url>") if len(url) > 1 else text
    selector = parts.path + (f"?{parts.query}" if parts.query else "")
    # Also the path alone and both percent-decoded, as a server may repeat them (e.g. "Cannot POST /hooks/SEC+RET"
    # for /hooks/SEC%2BRET?x=1, or "SEC RET" for ?token=SEC+RET)
    secrets = {url, selector, repr(selector)[1:-1], parts.path}
    secrets |= {
        decode(secret)
        for secret in (selector, parts.path)
        for decode in (urllib.parse.unquote, urllib.parse.unquote_plus)
    }
    for secret in sorted(secrets, key=len, reverse=True):
        if len(secret) > 1:
            text = text.replace(secret, "<url>")
    return text


def _http_host(url: str) -> str:
    """Return the host of `url`; a ValueError if it isn't an http(s) URL (urllib would also open e.g. a file)."""
    try:
        parts = urllib.parse.urlsplit(url)
        # Raises for a port that isn't a number, e.g. of a password with an unencoded ? or # (https://ci:pa?ss@host),
        # which http.client would repeat
        parts.port  # noqa: B018
    except ValueError:
        # urlsplit's error may repeat the netloc, e.g. a user:password@ (https://github.com/ottogroup/koality/issues/417)
        msg = "its URL isn't a valid URL"
        raise ValueError(msg) from None
    if parts.scheme not in ("http", "https") or not parts.hostname:
        msg = "its URL isn't an http(s) URL"
        raise ValueError(msg)
    # A user or password with an unencoded ? or # ends the host early: https://ci:12?SECRET@host/x would go to host
    # ci, port 12 (https://github.com/ottogroup/koality/issues/461)
    if "@" in url.partition("//")[2].split("/", 1)[0] and "@" not in parts.netloc:
        msg = (
            "its URL has an @ after its host: "
            "percent-encode a ?, #, / or @ in its user or password (%3F, %23, %2F, %40)"
        )
        raise ValueError(msg)
    return parts.hostname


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
