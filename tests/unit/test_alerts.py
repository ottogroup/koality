# Copyright (c) 2026 koality maintainers
"""Unit tests for alerts (`koality.alerts`, `koality.models.AlertConfig`): config, messages and sending."""

import io
import logging
import urllib.error
import urllib.request
from email.message import Message
from pathlib import Path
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
