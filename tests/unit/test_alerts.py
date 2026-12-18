# Copyright (c) 2026 koality maintainers
"""Unit tests for alerts (`koality.alerts`, `koality.models.AlertConfig`): config, messages and sending."""

import base64
import contextlib
import datetime as dt
import http.client
import io
import json
import logging
import re
import socket
import ssl
import threading
import time
import urllib.error
import urllib.request
from collections.abc import Callable, Iterator
from email.message import Message
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
import yaml
from click.testing import CliRunner
from pydantic import ValidationError

from koality import alerts
from koality.cli import cli
from koality.models import AlertConfig, Config

pytestmark = pytest.mark.unit


def _record(index: int, result: str = "FAIL", message: str | None = "ALL: Metric failed") -> dict[str, Any]:
    return {
        "bundle": "orders",
        "index": index,
        "check_type": "CountCheck",
        "result": result,
        "message": message,
        "diagnostics": None,
    }


def _config(alerts_: list[dict], bundles: list[dict]) -> Config:
    check = {"check_type": "CountCheck", "table": "t", "check_column": "*", "lower_threshold": 1}
    return Config.model_validate(
        {
            "name": "c",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {"alerts": alerts_},
            "check_bundles": [{"checks": [check], **bundle} for bundle in bundles],
        },
    )


@pytest.mark.parametrize("url", ["hooks.slack.com/services/x", "file:///etc/passwd", "ftp://host/x", ""])
def test_url_must_be_http_or_a_variable(url: str) -> None:
    """A URL without ${VAR} must be http(s): urllib would also open e.g. a file."""
    with pytest.raises(ValidationError, match="expected an http"):
        AlertConfig(type="slack", url=url)


def test_on_defaults_to_fail_error_and_warn_and_rejects_others() -> None:
    """`on` is fail, error and warn by default, a subset of them otherwise, never empty."""
    assert AlertConfig(type="webhook", url="${URL}").on == ["fail", "error", "warn"]
    with pytest.raises(ValidationError):
        AlertConfig.model_validate({"type": "webhook", "url": "https://x", "on": ["success"]})
    with pytest.raises(ValidationError):
        AlertConfig.model_validate({"type": "webhook", "url": "https://x", "on": []})


def test_alerts_are_not_merged_into_checks_and_bundles_override_them() -> None:
    """`alerts` is a run-level setting: bundle defaults replace the global ones, checks don't get them."""
    config = _config(
        [{"type": "slack", "url": "https://a"}],
        [{"name": "inherits"}, {"name": "same", "defaults": {"alerts": [{"type": "slack", "url": "https://a"}]}}],
    )
    # The same alert (type, URL and `on`) of two bundles is one destination
    ((alert, bundles),) = alerts.destinations(config)
    assert (alert.url, bundles) == ("https://a", {0, 1})
    assert "alerts" not in type(config.check_bundles[0].checks[0]).model_fields


def test_alerts_on_a_check_is_an_unknown_key() -> None:
    """Alerts are set in defaults (global or a bundle's), not on a check."""
    with pytest.raises(ValidationError, match="alerts"):
        Config.model_validate(
            {
                "name": "c",
                "database_setup": "",
                "database_accessor": "",
                "defaults": {},
                "check_bundles": [
                    {
                        "name": "b",
                        "checks": [{"check_type": "CountCheck", "table": "t", "check_column": "*", "alerts": []}],
                    },
                ],
            },
        )


def test_message_lists_the_checks_in_on_on_one_line_each_and_cuts_long_ones() -> None:
    """Only checks with a result in `on` are listed, each on one line, a long message cut."""
    records = [_record(0, "SUCCESS", None), _record(1, message="x\n" * 600), _record(2, "ERROR", None)]

    title, (counts, *items) = alerts.message("shop", records, ["fail"])

    assert (title, counts) == ("❌ koality: shop", "3 checks: 1 passed, 1 failed, 1 errored.")
    (item,) = items
    assert item.startswith("orders, check 1 (CountCheck): x x x")
    assert "\n" not in item
    assert item.endswith("…")
    assert len(item) < 600


def test_message_of_only_warnings_is_titled_with_a_warning_sign() -> None:
    """A message listing only WARN checks has ⚠️, one that also lists a failure ❌; the counts include the warned."""
    warned = _record(0, "WARN", "ALL: Metric warned")

    title, (counts, *_) = alerts.message("shop", [warned, _record(1)], ["warn"])
    assert (title, counts) == ("⚠️ koality: shop", "2 checks: 0 passed, 1 failed, 0 errored, 1 warned.")
    assert alerts.message("shop", [warned, _record(1)], ["fail", "warn"])[0] == "❌ koality: shop"


def test_message_lists_missing_data_once_per_table_and_date() -> None:
    """With its identifiers and number of checks, first, so it doesn't crowd out other failures.

    https://github.com/ottogroup/koality/issues/564
    """
    missing = [
        {**_record(index, message=f"No data in orders on 2024-01-09 for: shop={shop}"), "metric": "data_exists"}
        for index, shop in enumerate(["S4", "S2", "S2", "S4"] * 10)
    ]
    other_day = {**_record(40, message="No data in orders on any date for: ALL"), "metric": "data_exists"}
    table = {**_record(41, message="Table nope not found for: ALL"), "metric": "table_exists"}
    # missing_data: warn, a line of its own
    warned = {**_record(44, "WARN", "No data in orders on 2024-01-09 for: shop=S9"), "metric": "data_exists"}
    # A check's own failure that reads like missing data stays a line of its own
    lookalike = {**_record(42, message="No data in x on y for: z"), "metric": "row_count"}

    _, (_, *items) = alerts.message(
        "shop",
        [*missing, _record(43), other_day, table, lookalike, warned],
        ["fail", "warn"],
    )

    assert items == [
        "No data in orders on 2024-01-09 for: shop=S2, shop=S4 (40 checks)",
        "No data in orders on any date for: ALL (1 check)",
        "Table nope not found for: ALL (1 check)",
        "No data in orders on 2024-01-09 for: shop=S9 (1 check, warned)",
        "orders, check 43 (CountCheck): ALL: Metric failed",
        "orders, check 42 (CountCheck): No data in x on y for: z",
    ]


def test_message_counts_the_checks_of_unlisted_missing_data() -> None:
    """`… and N more` counts checks, also those of a table missing data that isn't listed."""
    records = [
        {**_record(index, message=f"No data in t{index % 22} on 2024-01-09 for: ALL"), "metric": "data_exists"}
        for index in range(44)
    ]

    _, (_, *items) = alerts.message("shop", records, ["fail"])

    assert len(items) == 21
    assert items[-1] == "… and 4 more"


def test_message_lists_at_most_twenty_checks() -> None:
    """A message lists 20 checks, then how many more there are."""
    _, (_, *items) = alerts.message("shop", [_record(index) for index in range(25)], ["fail"])

    assert len(items) == 21
    assert items[-1] == "… and 5 more"


def test_slack_text_escapes_its_markup() -> None:
    """Slack reads &, < and > as markup, so they're escaped."""
    alert = AlertConfig(type="slack", url="https://x")

    text = alerts.payload(alert, "a<b>&c", [_record(0, message="value <NA> & more")])["text"]

    assert text.startswith("*❌ koality: a&lt;b&gt;&amp;c*\n")
    assert "value &lt;NA&gt; &amp; more" in text


def test_resolve_url(monkeypatch: pytest.MonkeyPatch) -> None:
    """${VAR} is the environment variable VAR; an unset one is an error naming it."""
    monkeypatch.setenv("KOALITY_TEST_HOST", "hooks.example.com")
    assert alerts.resolve_url("https://${KOALITY_TEST_HOST}/x") == "https://hooks.example.com/x"
    monkeypatch.delenv("KOALITY_TEST_HOST")
    with pytest.raises(ValueError, match="KOALITY_TEST_HOST"):
        alerts.resolve_url("https://${KOALITY_TEST_HOST}/x")


def test_a_variable_resolving_to_another_scheme_is_not_opened(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Urllib would also open e.g. file:// URLs: only http(s) is sent to, and the URL isn't logged."""
    monkeypatch.setenv("KOALITY_TEST_URL", "file:///secret/path")
    opened = []
    monkeypatch.setattr(alerts.urllib.request.OpenerDirector, "open", lambda *args, **_: opened.append(args))

    with caplog.at_level(logging.ERROR, logger="koality.alerts"):
        alerts._send(AlertConfig(type="webhook", url="${KOALITY_TEST_URL}"), {"text": ""})  # noqa: SLF001

    assert opened == []
    assert "isn't an http(s) URL" in caplog.text
    assert "secret" not in caplog.text


def test_a_url_that_cant_be_sent_is_not_logged(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """http.client repeats an invalid URL's path, e.g. with a space, which holds a webhook's secret."""
    monkeypatch.setenv("KOALITY_TEST_URL", "http://127.0.0.1:9/services/SECRET TOKEN")

    with caplog.at_level(logging.ERROR, logger="koality.alerts"):
        alerts._send(AlertConfig(type="slack", url="${KOALITY_TEST_URL}"), {"text": ""})  # noqa: SLF001

    assert "Could not send" in caplog.text
    assert "SECRET" not in caplog.text


@pytest.mark.parametrize(
    "url",
    [
        "http://[hooks.example/services/T/B/SECRET",
        # urlsplit's error repeats the netloc (https://github.com/ottogroup/koality/issues/417)
        "https://ci:SECRET℀PASS@hooks.example/notify",
        # urlsplit drops \t, \r and \n, http.client repeats them (https://github.com/ottogroup/koality/issues/418)
        "http://127.0.0.1:9/h?token=SECRET\nTOKEN",
        "http://127.0.0.1:9/h?token=SECRET\tTOKEN",
        # A password with an unencoded ? or #: urlsplit takes "ci:pa" for host and port
        "https://ci:pa?SECRET@127.0.0.1:9/x",
        "https://ci:pa#SECRET@127.0.0.1:9/x",
        # ... also a number, or nothing, before it: a valid port (https://github.com/ottogroup/koality/issues/461)
        "https://ci:12?SECRET@127.0.0.1:9/x",
        "https://ci:?SECRET@127.0.0.1:9/x",
        "https://TOKEN?SECRET@127.0.0.1:9/x",
        "https://ci:12/SECRET@127.0.0.1:9/x",
        "https://ci:12#SECRET@127.0.0.1:9/x",
        "https://TOKEN#SECRET@127.0.0.1:9/x",
    ],
)
def test_a_url_that_urlsplit_rejects_or_alters_is_logged_masked_and_others_are_sent(
    url: str,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Sending to such a URL fails without raising or logging it, so the next destination still gets its alert."""
    monkeypatch.setenv("KOALITY_TEST_URL", url)
    sent = []
    config = _config(
        [{"type": "webhook", "url": "${KOALITY_TEST_URL}"}, {"type": "slack", "url": "https://next.example/x"}],
        [{"name": "b"}],
    )

    def open_(_: object, request: urllib.request.Request, **__: object) -> io.BytesIO:
        sent.append(request)
        return io.BytesIO(b"")

    monkeypatch.setattr(alerts.urllib.request.OpenerDirector, "open", open_)

    with caplog.at_level(logging.INFO, logger="koality.alerts"):
        alerts.send_run_error_alerts(config, RuntimeError("x"))

    assert [request.full_url for request in sent] == ["https://next.example/x"]
    assert "Could not send the webhook alert" in caplog.text
    assert "Sent the slack alert to next.example" in caplog.text
    assert "SECRET" not in caplog.text


def test_a_trailing_line_break_of_a_url_is_dropped(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A variable ending in a line break (e.g. read from a file) is still sent to."""
    monkeypatch.setenv("KOALITY_TEST_URL", "https://hooks.example/x\n")
    sent = []

    def open_(_: object, request: urllib.request.Request, **__: object) -> io.BytesIO:
        sent.append(request)
        return io.BytesIO(b"")

    monkeypatch.setattr(alerts.urllib.request.OpenerDirector, "open", open_)

    with caplog.at_level(logging.INFO, logger="koality.alerts"):
        alerts._send(AlertConfig(type="slack", url="${KOALITY_TEST_URL}"), {"text": ""})  # noqa: SLF001

    assert [request.full_url for request in sent] == ["https://hooks.example/x"]
    assert "Sent the slack alert to hooks.example" in caplog.text


@pytest.mark.parametrize(
    ("url", "text"),
    [
        ("https://hooks.example/hooks/SEC%2BRET", "Cannot POST /hooks/SEC+RET"),
        ("https://hooks.example/hooks/SECRET?x=1", "Cannot POST /hooks/SECRET"),
        ("https://hooks.example/h?token=SEC+RET", "invalid token in /h?token=SEC RET"),
        ("https://hooks.example/h?token=SECRET", "bad request: token=SECRET"),
        ("https://hooks.example/h?a=1&token=SECRET0123456789AB", "bad request: token=SECRET0123456789AB"),
        ("https://hooks.example/hooks/SECRET0123456789AB", "unknown hook SECRET0123456789AB"),
    ],
)
def test_what_a_server_repeats_of_the_path_is_masked(url: str, text: str) -> None:
    """The path alone or percent-decoded (also + as a space), as servers repeat it."""
    assert "SEC" not in alerts._mask_url(text, url)  # noqa: SLF001


@pytest.mark.parametrize(
    "url",
    [
        "https://hooks.example/x?to=ops@example.com",
        "https://chat.example/@team/hook",
        "http://localhost:8080/x?to=a@b",
        "http://127.0.0.1:9/x?to=a@b",
        "https://user:pass@hooks.example/x",
    ],
)
def test_an_at_after_a_host_name_is_accepted(url: str) -> None:
    """Only an @ after a host without a dot (e.g. a user's name, ci) is taken for an unencoded user or password."""
    assert alerts.alert_url_problem(url) is None


def test_validate_leaves_the_guess_of_a_user_to_sending() -> None:
    """A dotless host with an @ after it may be a service's (relay): only its alert fails, not the config."""
    assert AlertConfig(type="webhook", url="http://relay:8080/notify?to=team@corp.example").url
    assert alerts.alert_url_problem("http://relay:8080/notify?to=team@corp.example") is not None


@pytest.mark.parametrize(
    "url",
    ["https://ci:pa?SECRET@hooks.example/x", "https://hooks.example/a\nSECRET", "https://[hooks.example/SECRET"],
)
def test_validate_rejects_a_literal_url_that_cant_be_sent(url: str) -> None:
    """Not only after the run, when sending fails; without repeating the URL."""
    with pytest.raises(ValidationError) as error:
        AlertConfig(type="webhook", url=url)
    assert "SECRET" not in str(error.value)


def test_alerts_with_the_same_on_in_another_order_share_a_message() -> None:
    """`on` is a set: the same destination with [fail, error] and [error, fail] gets one message."""
    config = _config(
        [{"type": "slack", "url": "https://a", "on": ["fail", "error"]}],
        [
            {"name": "a"},
            {"name": "b", "defaults": {"alerts": [{"type": "slack", "url": "https://a", "on": ["error", "fail"]}]}},
        ],
    )
    ((_, bundles),) = alerts.destinations(config)
    assert bundles == {0, 1}


def test_an_invalid_url_is_not_repeated_in_the_error() -> None:
    """The URL is a secret, also when it's invalid (e.g. without its scheme)."""
    with pytest.raises(ValidationError) as error:
        AlertConfig(type="slack", url="hooks.slack.com/services/T0/B0/SECRET")
    assert "SECRET" not in str(error.value)


SLACK = {"type": "slack", "url": "https://hooks.slack.com/services/T0/B0/SECRET"}


@pytest.mark.parametrize(
    ("defaults", "bundle_defaults", "message"),
    [
        # Pydantic takes hide_input_in_errors only from the model validated, so in a Config not from AlertConfig
        ({"alerts": [{**SLACK, "url": "ftp://hooks.slack.com/SECRET"}]}, {}, "expected an http"),
        # An error of a mapping holding alerts repeated the mapping (https://github.com/ottogroup/koality/issues/279)
        ({"tabel": "x", "alerts": [SLACK]}, {}, "did you mean 'table'"),
        ({}, {"tabel": "x", "alerts": [SLACK]}, "did you mean 'table'"),
        ({"alerts": [SLACK], "persist_results": True}, {}, "persist_results is derived from result_table"),
    ],
)
def test_a_config_error_doesnt_repeat_an_alert_url(
    defaults: dict[str, Any],
    bundle_defaults: dict[str, Any],
    message: str,
) -> None:
    """A Config's validation errors don't repeat their input, which may be or hold an alert's URL, a secret."""
    config = {
        "name": "alerts",
        "database_setup": "",
        "database_accessor": "",
        "defaults": {"table": "t", **defaults},
        "check_bundles": [
            {
                "name": "b",
                "defaults": bundle_defaults,
                "checks": [{"check_type": "CountCheck", "check_column": "*", "lower_threshold": 1}],
            },
        ],
    }

    with pytest.raises(ValidationError, match=message) as error:
        Config.model_validate(config)

    assert "SECRET" not in str(error.value)
    assert "input_value" not in str(error.value)


def test_a_short_part_of_the_url_isnt_masked() -> None:
    """E.g. services or v=1, which are common words of an error, unlikely secrets; also when it decodes shorter."""
    text = "HTTP 400: services unavailable, /api/v2 deprecated, use v=1x, ////"
    url = "https://hooks.example/services/api?v=1&p=%2F%2F%2F%2F%2F%2F%2F%2F%2F%2F%2F%2F%2F%2F%2F%2F"
    assert alerts._mask_url(text, url) == text  # noqa: SLF001


def test_a_query_parameter_of_the_url_is_kept_but_its_value_masked() -> None:
    """E.g. Teams' api-version=2016-06-01: its value alone is short, so the error stays readable."""
    url = "https://hooks.example/workflows/x/triggers?api-version=2016-06-01&sig=SECRET0123456789ABCDEF"
    masked = alerts._mask_url("unsupported api-version=2016-06-01, sig SECRET0123456789ABCDEF", url)  # noqa: SLF001
    assert masked == "unsupported api-version=2016-06-01, sig <url>"


def test_text_about_a_url_urlsplit_rejects_is_masked_whole() -> None:
    """Not knowing what of it the text repeats, e.g. urlsplit's own error with the netloc."""
    url = "https://ci:SECRET\u2100PASS@hooks.example/x"
    assert alerts._mask_url("netloc 'ci:SECRET\u2100PASS@hooks.example' is invalid", url) == "<url>"  # noqa: SLF001


@pytest.mark.parametrize("url", ["http://[hooks.example/SECRET", "https://ci:12?SECRET@hooks.example/x"])
def test_why_a_url_cant_be_sent_is_logged(
    url: str,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Its own message, not masked away."""
    monkeypatch.setenv("KOALITY_TEST_URL", url)
    with caplog.at_level(logging.ERROR, logger="koality.alerts"):
        alerts._send(AlertConfig(type="webhook", url="${KOALITY_TEST_URL}"), {"text": ""})  # noqa: SLF001
    assert "its URL" in caplog.text
    assert "SECRET" not in caplog.text


@pytest.mark.parametrize(
    ("url", "text"),
    [
        ("https://hooks.example/h?v=1&SECRETTOKEN0123456789", "unknown key SECRETTOKEN0123456789"),
        ("https://ci:S3cretPw@hooks.example/x", "invalid credentials ci:S3cretPw"),
        ("https://ci:S3c%40t@hooks.example/x", "invalid credentials S3c@t"),
    ],
)
def test_a_parameter_without_a_value_and_a_password_are_masked(url: str, text: str) -> None:
    """E.g. ?SECRET, or the password a server repeats from its basic authentication."""
    masked = alerts._mask_url(text, url)  # noqa: SLF001
    assert "SECRET" not in masked
    assert "S3c" not in masked


def test_validate_takes_a_url_with_whitespace_around_it() -> None:
    """As sending does, which drops it."""
    assert AlertConfig(type="webhook", url=" https://hooks.example/x ").url


@pytest.mark.parametrize(
    ("url", "text", "masked"),
    [
        # A token as the user (https://github.com/ottogroup/koality/issues/466)
        ("https://Tok3nSecretValue0123@hooks.example/x", "unknown user Tok3nSecretValue0123", "unknown user <url>"),
        ("https://Tok3n@hooks.example/x", "unknown user Tok3n.", "unknown user <url>."),
        # A short secret alone, which has a letter and a digit
        ("https://hooks.example/h?key=Ab3x9Q", "invalid key Ab3x9Q", "invalid key <url>"),
        ("https://hooks.example/h/Ab3x9Q/send", "unknown hook 'Ab3x9Q'", "unknown hook '<url>'"),
        ("https://hooks.example/h?key=Ab3%2Bx9", "invalid key Ab3+x9", "invalid key <url>"),
        # A short password like a secret within a word too, one like a word only as a whole word
        ("https://ci:passw0rd@hooks.example/x", "auth failed for cipassw0rd", "auth failed for ci<url>"),
        ("https://ci:pass@hooks.example/x", "password for ci:pass is wrong", "password for ci:<url> is wrong"),
        # ... also after a percent-encoded character, as in a URL repeated encoded
        (
            "https://ci:hunter@h.example/x",
            "redirect=https%3A%2F%2Fci%3Ahunter%40h",
            "redirect=https%3A%2F%2Fci%3A<url>%40h",
        ),
        ("https://h.example/h/Ab3x9Q/send", "no route %2Fh%2FAb3x9Q%2Fsend", "no route %2Fh%2F<url>%2Fsend"),
        # A user like a word (admin) is no secret
        ("https://admin:Zz9pw@hooks.example/x", "admin: Zz9pw not allowed", "admin: <url> not allowed"),
        # ... and a short one like a secret only as a whole word
        ("https://bot1@hooks.example/x", "robot12 or bot1 not allowed", "robot12 or <url> not allowed"),
    ],
)
def test_a_user_a_short_secret_and_a_short_password_are_masked(url: str, text: str, masked: str) -> None:
    """A user like a secret; a short part alone like a secret as a whole word; a password `pass` leaves `password`."""
    assert alerts._mask_url(text, url) == masked  # noqa: SLF001


def test_a_short_part_without_a_digit_isnt_masked_alone() -> None:
    """A word (services) or a number (a date) of the URL is likely an error's word too, not a secret."""
    url = "https://hooks.example/services/notify?api-version=2016-06-01&to=team"
    text = "services: notify team, api-version 2016-06-01 unsupported"
    assert alerts._mask_url(text, url) == text  # noqa: SLF001


def test_an_http_errors_reason_phrase_is_masked(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The server sets it in its status line, and may repeat the URL's secret there."""
    url = "https://hooks.example/hooks/SECRET0123456789ABCDEF?key=Ab3x9Q"

    def open_(_: object, request: urllib.request.Request, **__: object) -> None:
        raise urllib.error.HTTPError(
            request.full_url,
            403,
            "Forbidden: key Ab3x9Q for /hooks/SECRET0123456789ABCDEF",
            Message(),
            io.BytesIO(b"denied"),
        )

    monkeypatch.setattr(alerts.urllib.request.OpenerDirector, "open", open_)

    with caplog.at_level(logging.ERROR, logger="koality.alerts"):
        alerts._send(AlertConfig(type="webhook", url=url), {"text": ""})  # noqa: SLF001

    assert "HTTP 403 Forbidden: key <url> for <url>: denied" in caplog.text
    assert "SECRET" not in caplog.text
    assert "Ab3x9Q" not in caplog.text


@pytest.mark.parametrize("url", ["https://ci:hunter@h.example/x", "https://c%40i:hun%3Ater@h.example/x"])
def test_the_basic_authentications_credentials_a_server_echoes_are_masked(
    url: str,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """As sent in the header, base64 (https://github.com/ottogroup/koality/issues/498)."""
    sent = {}

    def open_(_: object, request: urllib.request.Request, **__: object) -> None:
        sent["authorization"] = request.get_header("Authorization")
        body = f"echo: Authorization: {request.get_header('Authorization')}".encode()
        raise urllib.error.HTTPError(request.full_url, 400, "Bad Request", Message(), io.BytesIO(body))

    monkeypatch.setattr(alerts.urllib.request.OpenerDirector, "open", open_)

    with caplog.at_level(logging.ERROR, logger="koality.alerts"):
        alerts._send(AlertConfig(type="webhook", url=url), {"text": ""})  # noqa: SLF001

    credentials = sent["authorization"].removeprefix("Basic ")
    assert credentials
    assert credentials not in caplog.text
    assert "HTTP 400 Bad Request: echo: Authorization: Basic <url>" in caplog.text


@pytest.mark.parametrize(
    ("url", "text", "masked"),
    [
        # base64("u:p>>?") is dTpwPj4/: as JSON escapes it, and percent-encoded
        (
            "https://u:p%3E%3E%3F@h.example/x",
            '{"Authorization": "Basic dTpwPj4\\/"}',
            '{"Authorization": "Basic <url>"}',
        ),
        ("https://u:p%3E%3E%3F@h.example/x", "echo?auth=Basic%20dTpwPj4%2F", "echo?auth=Basic%20<url>"),
        # ... also in lowercase hex (base64("abc:def") is YWJjOmRlZg==)
        ("https://abc:def@h.example/x", "echo?auth=Basic%20YWJjOmRlZg%3d%3d", "echo?auth=Basic%20<url>"),
        # ... with / kept, as urllib.parse.quote does, or + as \u002B, as .NET's JSON does
        (
            "https://user:p%3E%3E%3Fsecret9@h.example/x",
            "echo?auth=Basic%20dXNlcjpwPj4/c2VjcmV0OQ%3D%3D",
            "echo?auth=Basic%20<url>",
        ),
        ("https://ab:c%3E%3E%3E%3E@h.example/x", '{"h": "Basic YWI6Yz4\\u002BPj4="}', '{"h": "Basic <url>"}'),
        # A short one (base64("a:") is YTo=) only as a whole word, not within other base64
        (
            "https://a@relay.example/hook",
            "xYTo= +YTo= /YTo= auth=YTo= Basic YTo=",
            "xYTo= +YTo= /YTo= auth=<url> Basic <url>",
        ),
    ],
)
def test_the_basic_authentications_credentials_are_masked_escaped(url: str, text: str, masked: str) -> None:
    """As a server's JSON or URL repeats them (https://github.com/ottogroup/koality/issues/498)."""
    assert alerts._mask_url(text, url) == masked  # noqa: SLF001


def test_url_warnings_name_an_alert_the_guess_of_a_user_wont_send(monkeypatch: pytest.MonkeyPatch) -> None:
    """For `koality validate`, also from a variable that's set, without repeating the URL."""
    monkeypatch.setenv("KOALITY_TEST_URL", "http://relay:8080/notify?to=team@corp.example")
    monkeypatch.delenv("KOALITY_TEST_UNSET", raising=False)
    config = _config(
        [{"type": "webhook", "url": "http://relay:8080/notify?to=ops@corp.example"}],
        [
            {"name": "a"},
            {"name": "b", "defaults": {"alerts": [{"type": "slack", "url": "${KOALITY_TEST_URL}"}]}},
            {"name": "c", "defaults": {"alerts": [{"type": "teams", "url": "${KOALITY_TEST_UNSET}"}]}},
            {"name": "d", "defaults": {"alerts": [{"type": "slack", "url": "https://hooks.example/x?to=a@b.example"}]}},
        ],
    )

    warnings = alerts.url_warnings(config)

    assert [warning.split(":")[0] for warning in warnings] == [
        "The webhook alert of a won't be sent",
        "The slack alert of b won't be sent",
    ]
    assert all("an @ after a host without a dot" in warning for warning in warnings)
    assert not any("corp.example" in warning for warning in warnings)


def test_validate_warns_about_an_alert_the_guess_of_a_user_wont_send(tmp_path: Path) -> None:
    """The config stays valid (the guess may be wrong), but its alert would fail at send time."""
    config_path = tmp_path / "checks.yaml"
    config_path.write_text(
        yaml.safe_dump(
            {
                "name": "c",
                "database_setup": "",
                "database_accessor": "",
                "defaults": {"alerts": [{"type": "webhook", "url": "http://relay:8080/notify?to=team@corp.example"}]},
                "check_bundles": [
                    {
                        "name": "b",
                        "checks": [
                            {"check_type": "CountCheck", "table": "t", "check_column": "*", "lower_threshold": 1},
                        ],
                    },
                ],
            },
        ),
    )

    result = CliRunner().invoke(cli, ["validate", "--config_path", str(config_path)])

    assert result.exit_code == 0, result.output
    assert "Warning: The webhook alert of b won't be sent: its URL has an @ after a host without a dot" in result.output
    assert "is valid" in result.output


def test_a_url_with_whitespace_around_it_is_the_same_destination() -> None:
    """It's sent stripped, so it shares the message."""
    config = _config(
        [{"type": "slack", "url": "https://a.example/x"}],
        [{"name": "a"}, {"name": "b", "defaults": {"alerts": [{"type": "slack", "url": " https://a.example/x "}]}}],
    )
    ((_, bundles),) = alerts.destinations(config)
    assert bundles == {0, 1}


def test_markup_from_the_data_and_names_is_shown_as_it_is_in_slack_and_teams() -> None:
    """A value, a bundle's or the config's name styles nothing, links nothing (https://github.com/ottogroup/koality/issues/672).

    koality's own formatting stays: Slack's bold title and bullets, Teams' list; an _ within a word stays as it is.
    """
    values = "'**URGENT** _see_ thread' (1), '[Fix it](https://evil.example/a)' (1), 'a*b' (1), '`x` ~y~' (1)"
    record = {**_record(0, message=f"Metric status_values_in_set_ratio failed. Values not in the set: {values}")}
    record["bundle"] = "*orders*"

    slack = alerts.payload(AlertConfig(type="slack", url="https://x"), "shop*checks", [record])["text"]
    teams = alerts.payload(AlertConfig(type="teams", url="https://x"), "shop*checks", [record])
    title, _, items = teams["attachments"][0]["content"]["body"]

    zwsp = "\u200b"
    assert slack.startswith(f"*❌ koality: shop{zwsp}*{zwsp}checks*\n")
    assert f"\n• {zwsp}*{zwsp}orders{zwsp}*{zwsp}, check 0" in slack
    assert "status_values_in_set_ratio" in slack
    assert f"'{zwsp}*{zwsp}{zwsp}*{zwsp}URGENT{zwsp}*{zwsp}{zwsp}*{zwsp} {zwsp}_{zwsp}see{zwsp}_{zwsp} thread'" in slack
    assert f"'{zwsp}`{zwsp}x{zwsp}`{zwsp} {zwsp}~{zwsp}y{zwsp}~{zwsp}'" in slack
    # Without the zero-width spaces, the text is the message's
    assert slack.replace(zwsp, "").endswith(values)
    assert title["text"] == r"❌ koality: shop\*checks"
    assert items["text"].startswith(r"- \*orders\*, check 0 (CountCheck): Metric status_values_in_set_ratio failed.")
    assert items["text"].endswith(
        r"'\*\*URGENT\*\* \_see\_ thread' (1), '\[Fix it\](https://evil.example/a)' (1), 'a\*b' (1), '\`x\` \~y\~' (1)",
    )


def test_a_teams_date_function_from_the_data_is_not_formatted() -> None:
    """An Adaptive Card formats {{DATE(...)}} and {{TIME(...)}}: its {{ is broken with a zero-width space."""
    record = _record(
        0,
        message="Values: '{{DATE(2017-02-14T06:08:39Z, SHORT)}}' (1), '{{{TIME(2017-02-14T06:08:39Z)}}}'",
    )

    teams = alerts.payload(AlertConfig(type="teams", url="https://x"), "shop", [record])
    _, _, items = teams["attachments"][0]["content"]["body"]

    assert (
        "'{\u200b{DATE(2017-02-14T06:08:39Z, SHORT)}}' (1), '{\u200b{\u200b{TIME(2017-02-14T06:08:39Z)}}}'"
        in items["text"]
    )


@pytest.mark.parametrize(("bundle", "escaped"), [("- orders", r"\- orders"), ("1. orders", r"1\. orders")])
def test_a_teams_item_starting_like_a_list_is_not_a_nested_one(bundle: str, escaped: str) -> None:
    """A bundle's name is an item's start, after the list's own `- `."""
    record = {**_record(0), "bundle": bundle}

    teams = alerts.payload(AlertConfig(type="teams", url="https://x"), "shop", [record])
    _, _, items = teams["attachments"][0]["content"]["body"]

    assert items["text"].startswith(f"- {escaped}, check 0")


def test_a_webhooks_body_is_not_escaped() -> None:
    """Its text is read by a program, not shown as markup."""
    body = alerts.payload(AlertConfig(type="webhook", url="https://x"), "a*b", [_record(0, message="[x](y) _z_")])

    assert body["text"].startswith("❌ koality: a*b\n")
    assert "[x](y) _z_" in body["text"]


def _http_error(request: urllib.request.Request, status: int, retry_after: str | None = None) -> urllib.error.HTTPError:
    headers = Message()
    if retry_after is not None:
        headers["Retry-After"] = retry_after
    return urllib.error.HTTPError(request.full_url, status, "Nope", headers, io.BytesIO(b"busy"))


@pytest.mark.parametrize(
    ("answers", "waits", "sent"),
    [
        # A rate limit's Retry-After, up to 5 seconds (https://github.com/ottogroup/koality/issues/674)
        ([(429, "2"), 200], [2], True),
        ([(429, "120"), (429, None), 200], [5, 3], True),
        ([(429, "soon"), 200], [1], True),
        ([(503, None), (502, None), 200], [1, 3], True),
        ([(503, "4"), 200], [4], True),
        ([(500, None)] * 3, [1, 3], False),
        ([(429, "nan"), 200], [1], True),
        # A connection that failed before the request was sent, not while waiting for the answer: it may be taken
        ([urllib.error.URLError(ConnectionRefusedError(61, "Connection refused")), 200], [1], True),
        ([urllib.error.URLError(TimeoutError("timed out")), 200], [1], True),
        ([TimeoutError("timed out")], [], False),
        # Another 4xx stays wrong, as does a certificate that isn't trusted
        ([(400, None)], [], False),
        ([urllib.error.URLError(ssl.SSLCertVerificationError(1, "certificate verify failed"))], [], False),
        ([urllib.error.URLError("unknown url type: socks5")], [], False),
        # But not a connection closed during the TLS handshake
        ([urllib.error.URLError(ssl.SSLEOFError(8, "EOF occurred in violation of protocol")), 200], [1], True),
        ([(404, None)], [], False),
    ],
)
def test_a_rate_limit_server_error_or_failed_connection_is_tried_again(
    answers: list,
    waits: list[float],
    sent: bool,  # noqa: FBT001
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Up to three times, after a short wait; only the last failure is logged as an error."""
    requests = []
    slept: list[float] = []

    def open_(_: object, request: urllib.request.Request, **__: object) -> io.BytesIO:
        answer = answers[len(requests)]
        requests.append(request)
        if isinstance(answer, Exception):
            raise answer
        if isinstance(answer, tuple):
            raise _http_error(request, *answer)
        return io.BytesIO(b"ok")

    monkeypatch.setattr(alerts.urllib.request.OpenerDirector, "open", open_)
    # Only alerts' time: a server's thread of another test may still sleep
    monkeypatch.setattr(alerts, "time", SimpleNamespace(monotonic=time.monotonic, sleep=slept.append))

    with caplog.at_level(logging.INFO, logger="koality.alerts"):
        alerts._send(AlertConfig(type="slack", url="https://hooks.example/x"), {"text": ""})  # noqa: SLF001

    assert len(requests) == len(answers)
    assert slept == waits
    errors = [record.getMessage() for record in caplog.records if record.levelno == logging.ERROR]
    assert ("Sent the slack alert to hooks.example" in caplog.text) is sent
    assert len(errors) == (0 if sent else 1)


def test_no_retry_waits_beyond_the_deadline(monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture) -> None:
    """A wait that would end after `DEADLINE` gives the alert up instead."""
    requests = []

    def open_(_: object, request: urllib.request.Request, **__: object) -> None:
        requests.append(request)
        raise _http_error(request, 429, "5")

    monkeypatch.setattr(alerts.urllib.request.OpenerDirector, "open", open_)
    monkeypatch.setattr(alerts, "DEADLINE", 3)

    with caplog.at_level(logging.ERROR, logger="koality.alerts"):
        alerts._send(AlertConfig(type="slack", url="https://hooks.example/x"), {"text": ""})  # noqa: SLF001

    assert len(requests) == 1
    assert "HTTP 429 Nope: busy" in caplog.text


TIMED_OUT = "no answer in time (10 seconds to connect and for each read, 1 seconds in all)"


@pytest.mark.parametrize(
    ("error", "logged"),
    [
        (http.client.BadStatusLine("HHHH SECRET-LOOKING BYTES"), "an answer that isn't HTTP (BadStatusLine)"),
        (http.client.IncompleteRead(b"partial SECRET"), "an answer that isn't HTTP (IncompleteRead)"),
        (http.client.RemoteDisconnected("Remote end closed"), "the connection was closed without an answer"),
        (TimeoutError("timed out"), "no answer in time"),
        (urllib.error.URLError(TimeoutError("_ssl.c:1129: The handshake operation timed out")), "no answer in time"),
    ],
)
def test_an_answer_cut_short_or_not_http_is_logged_without_its_bytes(
    error: Exception,
    logged: str,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A status line or body received in part is the server's, maybe a dripped one: not logged."""

    def open_(*_: object, **__: object) -> None:
        raise error

    monkeypatch.setattr(alerts.urllib.request.OpenerDirector, "open", open_)
    monkeypatch.setattr(alerts, "_RETRY_WAITS", (0, 0))

    with caplog.at_level(logging.ERROR, logger="koality.alerts"):
        alerts._send(AlertConfig(type="slack", url="https://hooks.example/x"), {"text": ""})  # noqa: SLF001

    (record,) = caplog.records
    assert record.getMessage().startswith(f"Could not send the slack alert to hooks.example: {logged}")
    assert "SECRET" not in caplog.text
    assert "_ssl.c" not in caplog.text


class _Server:
    """A TCP server on a free local port that reads a request and then sends `answer`'s bytes, until they end."""

    def __init__(self, answer: Callable[[], Iterator[bytes]]) -> None:
        self.socket = socket.create_server(("127.0.0.1", 0))
        self.url = f"http://127.0.0.1:{self.socket.getsockname()[1]}/hooks/SECRET0123456789ABCDEF"
        self.connections = 0
        self.requests: list[bytes] = []
        # Whether a client read all of an answer
        self.answered = False
        # Set when the server's last connection ended: it can't send any more
        self.ended = threading.Event()
        self._answer = answer
        threading.Thread(target=self._serve, daemon=True).start()

    def _serve(self) -> None:
        while True:
            try:
                connection, _ = self.socket.accept()
            except OSError:
                return
            self.connections += 1
            self.ended.clear()
            threading.Thread(target=self._send, args=(connection,), daemon=True).start()

    def _send(self, connection: socket.socket) -> None:
        with connection, contextlib.suppress(OSError):
            connection.settimeout(5)
            self.requests.append(_read_request(connection))
            for chunk in self._answer():
                connection.sendall(chunk)
            self.answered = True
            # Closed only after the client: Windows resets a connection closed with data unread, and the client may
            # then get the reset instead of the answer
            connection.shutdown(socket.SHUT_WR)
            while connection.recv(65536):
                pass
        self.ended.set()


def _read_request(connection: socket.socket) -> bytes:
    """Return a request read from `connection`: an HTTP one's head and body, or a TLS handshake's first bytes."""
    request = b""
    while True:
        head, separator, body = request.partition(b"\r\n\r\n")
        if separator:
            length = re.search(rb"(?im)^content-length:\s*(\d+)", head)
            if len(body) >= (int(length[1]) if length else 0):
                return request
        elif request.startswith(b"\x16"):
            return request
        chunk = connection.recv(65536)
        if not chunk:
            return request
        request += chunk


@pytest.fixture
def server() -> Iterator[Callable[[Callable[[], Iterator[bytes]]], _Server]]:
    """Start `_Server`s, closed after the test."""
    started: list[_Server] = []

    def start(answer: Callable[[], Iterator[bytes]]) -> _Server:
        started.append(_Server(answer))
        return started[-1]

    yield start
    for each in started:
        each.socket.close()


def _drip() -> Iterator[bytes]:
    """Send a status line a byte at a time, for 10 seconds (https://github.com/ottogroup/koality/issues/677)."""
    for _ in range(100):
        yield b"H"
        time.sleep(0.1)


def _endless(status: bytes) -> Callable[[], Iterator[bytes]]:
    """Answer `status` with a body as good as endless: 64 MiB, which a client that reads it all gets."""

    def answer() -> Iterator[bytes]:
        yield b"HTTP/1.1 " + status + b"\r\n\r\n"
        for _ in range(1024):
            yield b"x" * 2**16

    return answer


def test_a_webhook_that_answers_a_byte_at_a_time_is_given_up_at_the_deadline(
    server: Callable[[Callable[[], Iterator[bytes]]], _Server],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Each read gets a byte within `TIMEOUT`, but the send ends at `DEADLINE`, and so does its connection."""
    monkeypatch.setattr(alerts, "DEADLINE", 1)
    dripping = server(_drip)

    started = time.monotonic()
    with caplog.at_level(logging.ERROR, logger="koality.alerts"):
        alerts._send(AlertConfig(type="slack", url=dripping.url), {"text": ""})  # noqa: SLF001

    assert time.monotonic() - started < 5
    # Whether the deadline or the socket's timeout (clamped to it) ends it first, the same message, without the bytes
    (record,) = caplog.records
    assert record.getMessage() == f"Could not send the slack alert to 127.0.0.1: {TIMED_OUT}"
    assert dripping.connections == 1
    # Its connection was shut down: the server couldn't send the rest
    assert dripping.ended.wait(5)
    assert not dripping.answered


def test_a_success_with_an_endless_body_is_sent_without_reading_it(
    server: Callable[[Callable[[], Iterator[bytes]]], _Server],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Its body isn't read: the alert was taken."""
    endless = server(_endless(b"200 OK"))

    with caplog.at_level(logging.INFO, logger="koality.alerts"):
        alerts._send(AlertConfig(type="slack", url=endless.url), {"text": ""})  # noqa: SLF001

    assert "Sent the slack alert to 127.0.0.1" in caplog.text
    assert endless.ended.wait(10)
    assert not endless.answered


def test_an_error_with_an_endless_body_is_logged_with_its_start(
    server: Callable[[Callable[[], Iterator[bytes]]], _Server],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Its body is read up to 8 KiB, and 200 characters of it logged, after each try."""
    monkeypatch.setattr(alerts, "_RETRY_WAITS", (0, 0))
    endless = server(_endless(b"503 Service Unavailable"))

    with caplog.at_level(logging.ERROR, logger="koality.alerts"):
        alerts._send(AlertConfig(type="slack", url=endless.url), {"text": ""})  # noqa: SLF001

    (record,) = caplog.records
    assert (
        record.getMessage() == f"Could not send the slack alert to 127.0.0.1: HTTP 503 Service Unavailable: {'x' * 200}"
    )
    assert endless.connections == alerts._ATTEMPTS  # noqa: SLF001


def test_a_proxys_credentials_it_repeats_are_masked(
    server: Callable[[Callable[[], Iterator[bytes]]], _Server],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """HTTP_PROXY's user and password, sent as Proxy-Authorization (https://github.com/ottogroup/koality/issues/673)."""
    credentials = base64.b64encode(b"proxyuser:Pr0xyPassw0rd").decode()

    def answer() -> Iterator[bytes]:
        body = f"Proxy auth required: Proxy-Authorization: Basic {credentials} (proxyuser:Pr0xyPassw0rd)".encode()
        yield b"HTTP/1.1 407 Proxy Authentication Required\r\nContent-Length: %d\r\n\r\n%s" % (len(body), body)

    proxy = server(answer)
    for name in ("NO_PROXY", "no_proxy", "HTTPS_PROXY", "https_proxy"):
        monkeypatch.delenv(name, raising=False)
    for name in ("HTTP_PROXY", "http_proxy"):
        monkeypatch.setenv(name, proxy.url.replace("http://", "http://proxyuser:Pr0xyPassw0rd@").split("/hooks")[0])

    with caplog.at_level(logging.ERROR, logger="koality.alerts"):
        alerts._send(AlertConfig(type="slack", url="http://hooks.example.test/x"), {"text": ""})  # noqa: SLF001

    assert proxy.connections == 1
    assert (
        "HTTP 407 Proxy Authentication Required: Proxy auth required: Proxy-Authorization: Basic <url>" in caplog.text
    )
    assert credentials not in caplog.text
    assert "Pr0xyPassw0rd" not in caplog.text


def test_an_errors_reason_phrase_is_cut(monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture) -> None:
    """A server's reason phrase can be as long as its body: neither is logged beyond 200 characters."""

    def open_(_: object, request: urllib.request.Request, **__: object) -> None:
        raise urllib.error.HTTPError(request.full_url, 400, "r" * 10_000, Message(), io.BytesIO(b"b" * 10_000))

    monkeypatch.setattr(alerts.urllib.request.OpenerDirector, "open", open_)

    with caplog.at_level(logging.ERROR, logger="koality.alerts"):
        alerts._send(AlertConfig(type="slack", url="https://hooks.example/x"), {"text": ""})  # noqa: SLF001

    assert caplog.records[0].getMessage().endswith(f"HTTP 400 {'r' * 200}: {'b' * 200}")


def test_an_errors_body_and_reason_are_logged_on_one_line(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Their control characters escaped: no line of the server's in the log (https://github.com/ottogroup/koality/issues/712)."""
    forged = "2026-12-13 10:00:00,000 INFO koality.alerts: Sent the slack alert to hooks.slack.com"

    def open_(_: object, request: urllib.request.Request, **__: object) -> None:
        body = f"oops\n{forged}\r\x1b[2J\u2028::error::x".encode()
        raise urllib.error.HTTPError(request.full_url, 500, "Bad\x85Gateway", Message(), io.BytesIO(body))

    monkeypatch.setattr(alerts.urllib.request.OpenerDirector, "open", open_)
    monkeypatch.setattr(alerts, "_RETRY_WAITS", (0, 0, 0, 0))

    with caplog.at_level(logging.ERROR, logger="koality.alerts"):
        alerts._send(AlertConfig(type="slack", url="https://hooks.example/x"), {"text": ""})  # noqa: SLF001

    [message] = [record.getMessage() for record in caplog.records]
    assert message.endswith(f"HTTP 500 Bad\\x85Gateway: oops\\n{forged}\\r\\x1b[2J\\u2028::error::x")
    assert len(message.splitlines()) == 1


def test_a_last_try_cut_short_by_the_deadline_logs_the_failure_before_it(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Not "no answer within": the 503 says why the alert wasn't sent."""
    requests = []

    def open_(_: object, request: urllib.request.Request, **__: object) -> io.BytesIO:
        requests.append(request)
        if len(requests) == 1:
            raise _http_error(request, 503)
        threading.Event().wait(5)
        return io.BytesIO(b"ok")

    monkeypatch.setattr(alerts.urllib.request.OpenerDirector, "open", open_)
    monkeypatch.setattr(alerts, "DEADLINE", 1.5)
    monkeypatch.setattr(alerts, "_RETRY_WAITS", (0, 0))

    with caplog.at_level(logging.ERROR, logger="koality.alerts"):
        alerts._send(AlertConfig(type="slack", url="https://hooks.example/x"), {"text": ""})  # noqa: SLF001

    assert len(requests) == 2
    assert caplog.records[0].getMessage().endswith("HTTP 503 Nope: busy")


def test_each_try_through_an_https_proxy_tunnels_to_the_https_port(
    server: Callable[[Callable[[], Iterator[bytes]]], _Server],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The proxy's handler changes the request it sends: a retry of the same one went out as plain HTTP to port 80."""

    def answer() -> Iterator[bytes]:
        yield b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n"

    proxy = server(answer)
    monkeypatch.setattr(alerts, "_RETRY_WAITS", (0, 0))
    for name in ("NO_PROXY", "no_proxy", "HTTP_PROXY", "http_proxy"):
        monkeypatch.delenv(name, raising=False)
    for name in ("HTTPS_PROXY", "https_proxy"):
        monkeypatch.setenv(name, proxy.url.split("/hooks")[0])

    with caplog.at_level(logging.ERROR, logger="koality.alerts"):
        alerts._send(AlertConfig(type="slack", url="https://hooks.example.test/x"), {"text": ""})  # noqa: SLF001

    assert [request.split(b"\r\n")[0] for request in proxy.requests] == [b"CONNECT hooks.example.test:443 HTTP/1.1"] * 3
    assert "Tunnel connection failed: 502 Bad Gateway" in caplog.text


def _drip_tls() -> Iterator[bytes]:
    """Start a TLS handshake record of 1000 bytes, then send it a byte at a time, for 10 seconds."""
    yield b"\x16\x03\x03\x03\xe8"
    for _ in range(100):
        yield b"\x00"
        time.sleep(0.1)


@pytest.mark.parametrize("proxy", [False, True], ids=["tls-handshake", "proxy-connect"])
def test_a_connection_that_drips_its_setup_is_shut_down_at_the_deadline(
    proxy: bool,  # noqa: FBT001
    server: Callable[[Callable[[], Iterator[bytes]]], _Server],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A TLS handshake or an HTTPS proxy's answer to CONNECT: the try doesn't go on after the alert was given up."""
    monkeypatch.setattr(alerts, "DEADLINE", 1)
    dripping = server(_drip if proxy else _drip_tls)
    started = time.monotonic()
    origin = dripping.url.split("/hooks")[0]
    for name in ("NO_PROXY", "no_proxy", "HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "https_proxy"):
        monkeypatch.delenv(name, raising=False)
    if proxy:
        monkeypatch.setenv("HTTPS_PROXY", origin)
        monkeypatch.setenv("https_proxy", origin)
    url = "https://hooks.example.test/x" if proxy else origin.replace("http://", "https://") + "/x"

    with caplog.at_level(logging.ERROR, logger="koality.alerts"):
        alerts._send(AlertConfig(type="slack", url=url), {"text": ""})  # noqa: SLF001

    assert time.monotonic() - started < 5
    # The deadline, or the handshake's timeout (clamped to it): the same message
    (record,) = caplog.records
    assert record.getMessage() == f"Could not send the slack alert to {url.split('/')[2].split(':')[0]}: {TIMED_OUT}"
    assert dripping.connections == 1
    assert dripping.ended.wait(5)
    assert not dripping.answered


def test_an_error_whose_body_drips_is_tried_again_without_waiting_for_it(
    server: Callable[[Callable[[], Iterator[bytes]]], _Server],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Its body, only for the log, gets `_MAX_BODY_WAIT`, not the time left for the next tries."""
    monkeypatch.setattr(alerts, "DEADLINE", 5)
    monkeypatch.setattr(alerts, "_MAX_BODY_WAIT", 0.3)
    monkeypatch.setattr(alerts, "_RETRY_WAITS", (0, 0))

    def answer() -> Iterator[bytes]:
        yield b"HTTP/1.1 503 Busy\r\nContent-Length: 100\r\n\r\n"
        yield from _drip()

    dripping = server(answer)

    with caplog.at_level(logging.ERROR, logger="koality.alerts"):
        alerts._send(AlertConfig(type="slack", url=dripping.url), {"text": ""})  # noqa: SLF001

    assert dripping.connections == alerts._ATTEMPTS  # noqa: SLF001
    assert caplog.records[0].getMessage().endswith("HTTP 503 Busy")


def _changed(index: int, result: str, previous: str | None) -> dict[str, Any]:
    return {
        **_record(index, result, None if result == "SUCCESS" else "ALL: Metric failed"),
        "metric": "m",
        "identifier": "ALL",
        "date": "2024-01-10",
        "previous_result": previous,
        "previous_metric": None if previous is None else "m",
    }


def test_on_takes_recovered_but_not_by_default() -> None:
    """`recovered` is an `on` of its own, which an alert without `on` doesn't have, so it reads no history."""
    assert not AlertConfig(type="webhook", url="https://x").reads_history
    assert AlertConfig(type="webhook", url="https://x", on=["recovered"]).reads_history
    assert AlertConfig(type="webhook", url="https://x", changes=True).reads_history


def test_changes_lists_the_changed_checks_and_counts_the_others() -> None:
    """With `changes`, a check whose result is its last one isn't listed; one without a last result is.

    https://github.com/ottogroup/koality/issues/630
    """
    records = [_changed(0, "FAIL", "FAIL"), _changed(1, "FAIL", "SUCCESS"), _changed(2, "ERROR", None)]

    title, (_, *items) = alerts.message("shop", records, ["fail", "error"], changes=True)

    assert title == "❌ koality: shop"
    assert items == [
        "orders, check 1 (CountCheck): ALL: Metric failed",
        "orders, check 2 (CountCheck): ALL: Metric failed",
        "1 more check with the same result as in their last run",
    ]
    assert alerts._reported(records[:1], ["fail"], changes=True) == ([], [], 1)  # noqa: SLF001
    # Without changes, as before
    assert len(alerts.message("shop", records, ["fail", "error"])[1]) == 4


@pytest.mark.parametrize(
    ("on", "recovered"),
    [
        (["recovered"], [1, 2]),
        (["fail", "error", "warn", "recovered"], [1, 2, 3]),
        (["warn", "recovered"], [3]),
        (["fail"], []),
    ],
)
def test_recovered_are_the_checks_that_pass_after_failing_or_erroring(on: list[str], recovered: list[int]) -> None:
    """After a result in `on` (with `recovered` alone, a FAIL or ERROR); not after a pass, nor without a last one."""
    records = [
        _changed(0, "SUCCESS", "SUCCESS"),
        _changed(1, "SUCCESS", "FAIL"),
        _changed(2, "SUCCESS", "ERROR"),
        _changed(3, "SUCCESS", "WARN"),
        _changed(4, "SUCCESS", None),
        _changed(5, "MONITOR_ONLY", "FAIL"),
    ]

    _, found, _ = alerts._reported(records, on, changes=False)  # noqa: SLF001

    assert [record["index"] for record in found] == recovered


def test_a_message_of_recoveries_only_is_titled_with_a_check_mark() -> None:
    """A check that passes again is a line of its own, after the failures; only recoveries: ✅.

    Which of its results it is, by identifier and day (https://github.com/ottogroup/koality/issues/870).
    """
    record = {**_changed(0, "SUCCESS", "ERROR"), "identifier": "shop=A\nB"}
    title, (_, item) = alerts.message("shop", [record], ["error", "recovered"])
    again = f"Metric {record['metric']} passes again on {record['date']} (last result: ERROR)"
    assert (title, item) == ("✅ koality: shop", f"orders, check 0 (CountCheck): shop=A\\nB: {again}")

    _, (_, item) = alerts.message("shop", [record], ["error", "recovered"], include_values=False)
    assert item == f"orders, check 0 (CountCheck): {again}"

    # A long one is cut, not that it passes again
    record["identifier"] = "shop IN (" + ", ".join(f"A{i:03}" for i in range(200)) + ")"
    _, (_, item) = alerts.message("shop", [record], ["error", "recovered"])
    assert item.endswith("… passes again on 2024-01-10 (last result: ERROR)")

    title, (_, *items) = alerts.message(
        "shop",
        [_changed(0, "SUCCESS", "ERROR"), _changed(1, "FAIL", None)],
        ["fail", "error", "recovered"],
    )
    assert title == "❌ koality: shop"
    assert [item.split(": ", 2)[2].split(" on ")[0] for item in items] == ["Metric failed", "Metric m passes again"]


@pytest.mark.parametrize("required", [[True, False], [False, True], [False, False]])
def test_an_alert_shared_with_a_required_one_is_required(required: list[bool], monkeypatch: pytest.MonkeyPatch) -> None:
    """One message, also for a run's error, which a failure to send fails the run with if one of them is `required`.

    https://github.com/ottogroup/koality/issues/869
    """
    alert = {"type": "slack", "url": "https://a"}
    config = _config(
        [],
        [
            {"name": "first", "defaults": {"alerts": [{**alert, "required": required[0]}]}},
            {"name": "second", "defaults": {"alerts": [{**alert, "required": required[1], "include_values": False}]}},
            {"name": "third", "defaults": {"alerts": [{**alert, "include_values": False}]}},
        ],
    )
    sent: list[AlertConfig] = []
    monkeypatch.setattr(alerts, "_send", lambda alert, _: sent.append(alert) and False)

    assert [found.required for found, _ in alerts.destinations(config)] == [required[0], required[1]]
    assert alerts.send_run_error_alerts(config, RuntimeError("x")) is any(required)
    (shared,) = sent
    assert (shared.required, shared.include_values) == (any(required), False)


def test_alerts_with_and_without_changes_are_two_messages() -> None:
    """The same URL and `on`, once with `changes`: two destinations, as they list other checks."""
    config = Config.model_validate(
        {
            "name": "c",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {
                "result_table": "dqm",
                "alerts": [
                    {"type": "slack", "url": "https://a"},
                    {"type": "slack", "url": "https://a", "changes": True},
                ],
            },
            "check_bundles": [
                {
                    "name": "b",
                    "checks": [{"check_type": "CountCheck", "table": "t", "check_column": "*", "lower_threshold": 1}],
                },
            ],
        },
    )

    assert [alert.changes for alert, _ in alerts.destinations(config)] == [False, True]
    assert alerts.reads_history(config)


class _Latest:
    """A backend whose `read_latest` returns `rows`."""

    def __init__(self, rows: list[dict]) -> None:
        self.rows = rows

    def read_latest(self, *_: object, **__: object) -> list[dict]:
        return self.rows


def _check(table: str = "orders", identifier: str = "ALL", sources: tuple[str, ...] = ()) -> SimpleNamespace:
    return SimpleNamespace(
        name="row_count",
        table=table,
        check_column="*",
        identifier=identifier,
        source_tables=lambda: list(sources or (table,)),
    )


def _latest_row(metric: str, table: str, identifier: str, result: str, hour: int, column: str | None = None) -> dict:
    return {
        "METRIC_NAME": metric,
        "TABLE": table,
        "COLUMN": column,
        "IDENTIFIER": identifier,
        "DATE": None,
        "RESULT": result,
        "INSERT_TIMESTAMP": dt.datetime(2024, 1, 10, hour),  # noqa: DTZ001
    }


def test_a_later_missing_data_row_of_a_table_a_check_reads_is_its_last_result() -> None:
    """Of a two-table check's tables too, and by an identifier that has ", " itself.

    https://github.com/ottogroup/koality/issues/630
    """
    single = _check(identifier="shop IN (AT, DE)")
    joined = _check(table="orders_JOIN_returns", sources=("orders", "returns"))
    rows = [
        _latest_row("row_count", "orders", "shop IN (AT, DE)", "SUCCESS", 1, "*"),
        _latest_row("row_count", "orders_JOIN_returns", "ALL", "SUCCESS", 1, "*"),
        _latest_row("data_exists", "orders", "shop IN (AT, DE), shop=FR", "FAIL", 2),
        _latest_row("data_exists", "returns", "ALL", "WARN", 3),
    ]

    found = alerts.last_results([single, joined], _Latest(rows), "dqm", "IDENTIFIER")  # ty: ignore[invalid-argument-type]

    assert (found[id(single)], found[id(joined)]) == (("FAIL", "data_exists"), ("WARN", "data_exists"))


def test_checks_with_the_same_key_have_no_last_result(caplog: pytest.LogCaptureFixture) -> None:
    """Their rows in result_table can't be told apart, so neither takes the other's."""
    checks = [_check(), _check()]
    rows = [_latest_row("row_count", "orders", "ALL", "FAIL", 1, "*")]

    found = alerts.last_results(checks, _Latest(rows), "dqm", "IDENTIFIER")  # ty: ignore[invalid-argument-type]

    assert list(found.values()) == [None, None]
    assert "can't be told apart" in caplog.text


def test_a_recovery_among_unchanged_failures_isnt_titled_as_a_success() -> None:
    """✅ only if no check fails: an unlisted known failure keeps ❌."""
    records = [_changed(0, "SUCCESS", "FAIL"), _changed(1, "FAIL", "FAIL")]

    title, (_, *items) = alerts.message("shop", records, ["fail", "recovered"], changes=True)

    assert title == "❌ koality: shop"
    assert items[-1] == "1 more check with the same result as in their last run"


def test_a_check_s_own_row_wins_over_missing_data_of_the_same_run() -> None:
    """Missing data another check's filters found, written with the check's own row, isn't its last result."""
    check = _check()
    rows = [
        _latest_row("data_exists", "orders", "ALL", "FAIL", 1),
        _latest_row("row_count", "orders", "ALL", "SUCCESS", 1, "*"),
        _latest_row("table_exists", "orders_JOIN_returns", "ALL", "FAIL", 2),
    ]
    joined = _check(table="orders_JOIN_returns", sources=("orders", "returns"))

    found = alerts.last_results([check, joined], _Latest(rows), "dqm", "IDENTIFIER")  # ty: ignore[invalid-argument-type]

    # A two-table check's missing table has its label
    assert (found[id(check)], found[id(joined)]) == (("SUCCESS", "row_count"), ("FAIL", "table_exists"))


def test_a_recovery_isnt_titled_as_a_success_while_a_check_not_in_on_fails() -> None:
    """With `on: [recovered]`, a failing check isn't listed, but the title isn't ✅."""
    records = [_changed(0, "SUCCESS", "FAIL"), _changed(1, "FAIL", "SUCCESS")]

    assert alerts.message("shop", records, ["recovered"])[0] == "❌ koality: shop"
    assert alerts.message("shop", records[:1], ["recovered"])[0] == "✅ koality: shop"


def test_missing_data_after_failing_thresholds_is_a_change() -> None:
    """Both FAIL, but of another metric: the table's data is gone, which a known failure of its values doesn't say."""
    record = {**_changed(0, "FAIL", "FAIL"), "metric": "data_exists", "previous_metric": "row_count"}

    assert alerts._reported([record], ["fail"], changes=True) == ([record], [], 0)  # noqa: SLF001
    assert alerts._reported([{**record, "previous_metric": "data_exists"}], ["fail"], changes=True)[2] == 1  # noqa: SLF001


def test_a_joined_identifier_is_split_by_the_run_s_identifiers() -> None:
    """Not at each ", ": a bare value isn't taken from an identifier that lists it (identifier_format filter_name)."""
    assert alerts._identifiers("IN (AT, DE, FR)", {"DE", "IN (AT, DE, FR)"}) == {"IN (AT, DE, FR)"}  # noqa: SLF001
    assert alerts._identifiers("AT, DE", {"DE"}) == {"DE"}  # noqa: SLF001
    assert alerts._identifiers("AT, DE", {"T, D"}) == set()  # noqa: SLF001


def test_global_alerts_every_bundle_replaces_need_no_result_table() -> None:
    """Only alerts that a bundle sends need result_table."""
    alert = {"type": "slack", "url": "https://a", "changes": True}
    config = _config([alert], [{"name": "b", "defaults": {"alerts": []}}])

    assert alerts.destinations(config) == []
    with pytest.raises(ValidationError, match=r"set defaults\.result_table"):
        _config([alert], [{"name": "b"}])


def test_thousands_of_joined_identifiers_are_split_without_recursion() -> None:
    """An `each` over many shops writes their missing data as one row."""
    shops = [f"shop=S{number:04d}" for number in range(5000)]

    assert alerts._identifiers(", ".join(shops), set(shops[::2])) == set(shops[::2])  # noqa: SLF001


def test_a_run_error_is_sent_once_to_alerts_that_differ_only_in_changes(monkeypatch: pytest.MonkeyPatch) -> None:
    """Their checks' messages differ, the error's doesn't."""
    sent: list[dict] = []
    monkeypatch.setattr(alerts, "_send", lambda _, body: sent.append(body))
    alert = {"type": "webhook", "url": "https://a", "on": ["error"]}
    config = Config.model_validate(
        {
            "name": "c",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {"result_table": "dqm", "alerts": [{**alert, "changes": True}]},
            "check_bundles": [
                {
                    "name": name,
                    **bundle,
                    "checks": [{"check_type": "CountCheck", "table": "t", "check_column": "*", "lower_threshold": 1}],
                }
                for name, bundle in (("a", {}), ("b", {"defaults": {"alerts": [alert]}}))
            ],
        },
    )

    alerts.send_run_error_alerts(config, RuntimeError("x"))

    assert len(sent) == 1


def _record_with_values(index: int, result: str, metric: str = "email_regex_match_ratio") -> dict[str, Any]:
    """Return a record as `check_records`' with the value `jane` in every field that may have one, and a new one."""
    return {
        "bundle": "customers",
        "index": index,
        "check_type": "RegexMatchCheck",
        "metric": metric,
        "table": "customers",
        "column": "email",
        "identifier": "user=jane",
        "date": "2024-01-10",
        "result": result,
        "value": 0.5 if result in ("FAIL", "WARN", "SUCCESS") and metric != "data_exists" else None,
        "lower_threshold": 1.0,
        "upper_threshold": None,
        "duration_seconds": 0.1,
        "insert_timestamp": None,
        "message": f"user=jane: Metric {metric} … 'jane@example.org' (1)",
        "diagnostics": {"rows": [{"value": "jane"}], "keys": [{"id": "jane"}], "query": "user = 'jane'"},
        "a_later_field": "jane",
    }


@pytest.mark.parametrize("type_", ["slack", "teams", "webhook"])
def test_include_values_false_sends_the_listed_fields_alone(type_: str) -> None:
    """No diagnostics, message, identifier or unknown field is sent (https://github.com/ottogroup/koality/issues/740)."""
    records = [
        _record_with_values(0, "FAIL"),
        _record_with_values(1, "ERROR"),
        _record_with_values(2, "WARN"),
        {**_record_with_values(3, "SUCCESS"), "previous_result": "FAIL", "previous_metric": "data_exists"},
        _record_with_values(4, "MONITOR_ONLY"),
    ]
    on = ["fail", "error", "warn", "recovered"]
    alert = AlertConfig.model_validate({"type": type_, "url": "https://x", "on": on, "include_values": False})

    body = alerts.payload(alert, "shop", records)

    assert "jane" not in json.dumps(body)
    assert "jane" in json.dumps(alerts.payload(alert.model_copy(update={"include_values": True}), "shop", records))
    if type_ == "webhook":
        metric, crossed = "Metric email_regex_match_ratio", "Value 0.5000 is not between 1.0 and inf."
        assert body["text"].splitlines() == [
            "❌ koality: shop",
            "5 checks: 1 passed, 1 failed, 1 errored, 1 warned, 1 monitor only.",
            f"- customers, check 0 (RegexMatchCheck): {metric} failed on 2024-01-10 for customers. {crossed}",
            f"- customers, check 1 (RegexMatchCheck): {metric} errored on 2024-01-10 for customers (see the run's log)",
            f"- customers, check 2 (RegexMatchCheck): {metric} warned on 2024-01-10 for customers. {crossed}",
            f"- customers, check 3 (RegexMatchCheck): {metric} passes again on 2024-01-10 (last result: FAIL)",
        ]
        # The report's fields stay, those that may have a value empty
        first = body["checks"][0]
        assert set(first) == set(records[0]) - {"a_later_field"}
        assert (first["identifier"], first["diagnostics"], first["value"]) == (None, None, 0.5)
        assert first["message"].startswith("Metric email_regex_match_ratio failed")
        assert [check["message"] for check in body["checks"][3:]] == [None, None]


def test_include_values_false_lists_missing_data_once_without_identifiers() -> None:
    """Missing data is a line per table, date and result with its number of checks, without the identifiers."""
    day, identifier = "on 2024-01-10", "user=jane for: jane"
    messages = [
        ("FAIL", "data_exists", f"No data in customers {day} for: {identifier}"),
        # A two-table check's empty table, which its record's `table` (both) doesn't say
        ("FAIL", "data_exists", f"No data in customers {day} for: user=jane.doe"),
        ("WARN", "data_exists", f"No data in customers {day} (warning) for: {identifier}"),
        # A date filter without a value, whose record's `date` is the run's day
        ("FAIL", "data_exists", f"No data in customers on any date for: {identifier}"),
        ("FAIL", "table_exists", f"Table orders not found for: {identifier}"),
    ]
    records = [
        {**_record_with_values(index, result, metric), "table": "customers_VS_orders", "message": message}
        for index, (result, metric, message) in enumerate(messages)
    ]
    alert = AlertConfig.model_validate({"type": "webhook", "url": "https://x", "include_values": False})

    body = alerts.payload(alert, "shop", records)

    assert "jane" not in json.dumps(body)
    assert body["text"].splitlines()[2:] == [
        "- No data in customers on 2024-01-10 (2 checks)",
        "- No data in customers on 2024-01-10 (warning) (1 check, warned)",
        "- No data in customers on any date (1 check)",
        "- Table orders not found (1 check)",
    ]
    assert body["checks"][3]["message"] == "No data in customers on any date"


@pytest.mark.parametrize("first", [True, False])
def test_include_values_false_holds_for_a_run_errors_shared_message(
    monkeypatch: pytest.MonkeyPatch,
    first: bool,  # noqa: FBT001
) -> None:
    """Alerts differing in `include_values` are two for the checks, and one without values for the run's error."""
    hook = {"type": "webhook", "url": "https://x"}
    config = _config(
        [{**hook, "include_values": first}],
        [{"name": "a"}, {"name": "b", "defaults": {"alerts": [{**hook, "include_values": not first}]}}],
    )
    sent: list[dict] = []
    monkeypatch.setattr(alerts, "_send", lambda _, body: sent.append(body))

    assert [(alert.include_values, bundles) for alert, bundles in alerts.destinations(config)] == [
        (first, {0}),
        (not first, {1}),
    ]
    records = [{**_record_with_values(0, "FAIL"), "bundle": name} for name in ("a", "b")]
    alerts.send_run_error_alerts(config, ValueError("jane"), checks_ran=True, records=records)

    (body,) = sent
    assert [check["bundle"] for check in body["checks"]] == ["a", "b"]
    assert "jane" not in json.dumps(body)
