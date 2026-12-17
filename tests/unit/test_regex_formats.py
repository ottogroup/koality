# Copyright (c) 2026 koality maintainers
"""RegexMatchCheck's formats: vetted patterns that every backend's regex dialect matches alike.

DuckDB and BigQuery match with RE2, Snowflake with POSIX ERE (https://github.com/ottogroup/koality/issues/542). The
patterns keep to the syntax all of them read the same way, and each format's samples match alike in DuckDB, Python's
`re` and POSIX ERE (`grep -E`, where available).
"""

import os
import re
import shutil
import subprocess
import sys
from typing import get_args

import duckdb
import pytest
from pydantic import ValidationError

from koality.checks import REGEX_FORMATS, RegexMatchCheck
from koality.exceptions import KoalityError
from koality.models import Config, _RegexMatchCheck

pytestmark = pytest.mark.unit

# Per format: values that match, values that don't
SAMPLES: dict[str, tuple[list[str], list[str]]] = {
    "email": (
        ["jane.doe@example.com", "o'brien+news@mail.example.co.uk", "a@b.de", "x_y-z@sub-domain.example.org"],
        [
            "jane@example",
            "jane.@example.com",
            ".jane@example.com",
            "ja..ne@example.com",
            "jane@-example.com",
            "jane@example-.com",
            "jane doe@example.com",
            "jane@exa_mple.com",
            "@example.com",
            "jane@@example.com",
            " jane@example.com",
            "",
        ],
    ),
    "uuid": (
        ["123e4567-e89b-12d3-a456-426614174000", "123E4567-E89B-12D3-A456-426614174000"],
        [
            "123e4567e89b12d3a456426614174000",
            "123e4567-e89b-12d3-a456-42661417400",
            "123e4567-e89b-12d3-a456-4266141740000",
            "g23e4567-e89b-12d3-a456-426614174000",
            "{123e4567-e89b-12d3-a456-426614174000}",
        ],
    ),
    "url": (
        [
            "https://example.com",
            "http://example.com/",
            "HTTPS://shop.example.co.uk:8443/a/b?q=1&r=%20#top",
            "http://localhost:8080",
            "https://192.168.0.1/x",
            "http://1password.com",
            "http://4b5e0a91c2d3:80/",
            "http://1-2.3-4/",
            f"http://1a{'b' * 60}1/",
            f"http://{'1' * 61}a1",
            "http://0.0.0.0.example.com",
            "https://example.com/path_(1);a=b,c*d+e!~",
        ],
        [
            "ftp://example.com",
            "example.com",
            "https://",
            "https://exa mple.com",
            "https://example.com/a b",
            "https://example.com:port",
            "https://-example.com",
            # Not an IPv4 address, nor a host name (https://github.com/ottogroup/koality/issues/868)
            "http://999.1.1.1",
            "http://1.2.3",
            "http://example.1/",
            "http://123",
            "http://1.2.3.4.5",
            "https://example.com/<script>",
            "mailto:jane@example.com",
        ],
    ),
    "ipv4": (
        ["0.0.0.0", "192.168.0.1", "255.255.255.255", "10.0.0.99"],  # noqa: S104
        ["256.0.0.1", "1.2.3", "1.2.3.4.5", "01.2.3.4", "1.2.3.-4", "1.2.3.4 ", "a.b.c.d"],
    ),
    "ipv6": (
        [
            "2001:0db8:85a3:0000:0000:8a2e:0370:7334",
            "2001:db8:85a3::8a2e:370:7334",
            "::",
            "::1",
            "fe80::",
            "1::",
            "1:2:3:4:5:6:7::",
            "::2:3:4:5:6:7:8",
            "1::8",
            "1:2::7:8",
            "::ffff:192.168.0.1",
            "64:ff9b::192.0.2.33",
            "1:2:3:4:5:6:1.2.3.4",
            "1::5:6:1.2.3.4",
        ],
        [
            "1:2:3:4:5:6:7:8:9",
            "1:2:3:4:5:6:7",
            "1::2::3",
            ":::",
            "12345::",
            "g::1",
            "1:2:3:4:5:6:7:1.2.3.4",
            "::1.2.3.256",
            "fe80::1%eth0",
            "192.168.0.1",
        ],
    ),
    "iso_date": (
        ["2024-01-31", "1999-12-01", "2024-02-29"],
        [
            "2024-1-31",
            "2024-13-01",
            "2024-00-10",
            "2024-01-32",
            "2024-01-00",
            "24-01-31",
            "2024/01/31",
            "2024-01-31T00",
        ],
    ),
    "iso_timestamp": (
        [
            "2024-01-31T23:59:59",
            "2024-01-31 08:00:00",
            "2024-01-31T08:00",
            "2024-01-31T08:00:00.123456Z",
            "2024-01-31T08:00:00+01:00",
            "2024-01-31T08:00:00-0530",
            "2024-01-31t08:00:00z",
        ],
        [
            "2024-01-31",
            "2024-01-31T24:00:00",
            "2024-01-31T08:60",
            "2024-01-31T08:00:61",
            "2024-01-31T08",
            "2024-01-31T08:00:00.",
            "2024-01-31T08:00:00+25:00",
            "2024-01-31  08:00:00",
            "yesterday",
        ],
    ),
}


def _without_bracket_expressions(pattern: str) -> str:
    """Return `pattern` without its bracket expressions (none of the patterns has a `]` inside one)."""
    return re.sub(r"\[[^]]*\]", "[]", pattern)


def test_every_format_has_samples_and_a_config_name() -> None:
    """The config accepts exactly the formats that have a pattern, and each is tested here."""
    annotation = _RegexMatchCheck.model_fields["format"].annotation
    (literal, _) = get_args(annotation)
    assert set(get_args(literal)) == set(REGEX_FORMATS) == set(SAMPLES)


@pytest.mark.parametrize("name", REGEX_FORMATS)
def test_patterns_use_portable_syntax(name: str) -> None:
    """Anchored, without backslashes, `.`, non-capturing groups, lookarounds, flags or lazy quantifiers."""
    pattern = REGEX_FORMATS[name]
    outside = _without_bracket_expressions(pattern)

    assert pattern.startswith("^")
    assert pattern.endswith("$")
    assert "\\" not in pattern
    assert "." not in outside
    assert "(?" not in outside
    assert not re.search(r"[*+?}]\?", outside)
    # A bracket expression's `-` comes last, so that it's literal in every dialect
    assert not re.search(r"\[[^]]*-[^]a-zA-Z0-9][^]]*\]", pattern)


@pytest.mark.parametrize("name", REGEX_FORMATS)
def test_duckdb_and_python_match_the_samples_alike(name: str) -> None:
    """DuckDB's RE2 (as BigQuery's) and Python's `re` match each sample as expected."""
    matching, not_matching = SAMPLES[name]
    pattern = REGEX_FORMATS[name]
    conn = duckdb.connect()

    for value in matching + not_matching:
        expected = value in matching
        (duckdb_match,) = conn.execute("SELECT regexp_matches(?, ?)", [value, pattern]).fetchone()
        assert duckdb_match is expected, (name, value)
        assert (re.search(pattern, value) is not None) is expected, (name, value)
    # RE2's `$` is the end of the text, not of a line (Python's would also match before a final newline)
    (with_newline,) = conn.execute("SELECT regexp_matches(?, ?)", [matching[0] + "\n", pattern]).fetchone()
    assert not with_newline


# Git for Windows' grep failed every sample and hung on the ipv6 pattern on the Windows runners
@pytest.mark.skipif(sys.platform == "win32" or shutil.which("grep") is None, reason="no POSIX grep")
@pytest.mark.parametrize("name", REGEX_FORMATS)
def test_posix_ere_matches_the_samples_alike(name: str) -> None:
    """POSIX ERE (as Snowflake's REGEXP_INSTR reads it) matches each sample as expected."""
    matching, not_matching = SAMPLES[name]
    samples = matching + not_matching
    grep = shutil.which("grep")
    assert grep is not None

    result = subprocess.run(  # noqa: S603
        [grep, "-E", "-n", "--", REGEX_FORMATS[name]],
        # Bytes, so that no line ending is translated
        input=("\n".join(samples) + "\n").encode(),
        capture_output=True,
        check=False,
        env={"LC_ALL": "C", "PATH": os.environ.get("PATH", "")},
        timeout=60,
    )

    assert result.returncode in {0, 1}, result.stderr
    matched = {int(line.split(b":", 1)[0]) - 1 for line in result.stdout.splitlines()}
    assert {samples[i] for i in matched} == set(matching)


def test_a_format_check_names_its_metric_and_uses_the_pattern() -> None:
    """The metric is `<column>_<format>_format_ratio`; the SQL matches the format's pattern."""
    check = RegexMatchCheck("", None, "customers", "email", format="email", lower_threshold=0.99)

    assert check.name == "email_email_format_ratio"
    assert check.regex_to_match == REGEX_FORMATS["email"]
    assert "regexp_matches(email, '^[A-Za-z0-9!#$%&''*+/=?^_`{|}~-]+" in check.query


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        ({}, "either regex_to_match or format"),
        ({"regex_to_match": "^a", "format": "email"}, "either regex_to_match or format"),
        ({"format": "phone"}, "Unknown format 'phone'"),
        ({"format": ["email"]}, "Unknown format"),
    ],
)
def test_the_check_takes_one_pattern(kwargs: dict[str, str], message: str) -> None:
    """Exactly one of regex_to_match and a known format."""
    with pytest.raises(KoalityError, match=message):
        RegexMatchCheck("", None, "customers", "email", **kwargs)


def _config(check: dict[str, str]) -> Config:
    return Config.model_validate(
        {
            "name": "formats",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {"table": "customers", "check_column": "email", "lower_threshold": 0.99},
            "check_bundles": [{"name": "b", "checks": [{"check_type": "RegexMatchCheck", **check}]}],
        },
    )


@pytest.mark.parametrize(
    ("check", "message"),
    [
        ({}, "either regex_to_match or format"),
        ({"regex_to_match": "^a", "format": "email"}, "either regex_to_match or format"),
        ({"format": "phone"}, "Input should be 'email'"),
    ],
)
def test_the_config_takes_one_pattern(check: dict[str, str], message: str) -> None:
    """The config rejects the same settings."""
    with pytest.raises(ValidationError, match=message):
        _config(check)


def test_the_config_passes_the_format() -> None:
    """A format in the config reaches the check."""
    assert _config({"format": "uuid"}).check_bundles[0].checks[0].format == "uuid"


def test_a_bundles_default_pattern_replaces_the_global_one() -> None:
    """A bundle's default format replaces a global default regex_to_match; a check's own None replaces neither."""
    config = Config.model_validate(
        {
            "name": "formats",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {"table": "customers", "lower_threshold": 0.99, "regex_to_match": "^A"},
            "check_bundles": [
                {
                    "name": "b",
                    "defaults": {"check_type": "RegexMatchCheck", "format": "email"},
                    "checks": [{"check_column": "e"}],
                },
                {
                    "name": "c",
                    "defaults": {"check_type": "RegexMatchCheck"},
                    "checks": [{"check_column": "a", "format": None}],
                },
            ],
        },
    )

    (email,), (regex,) = (bundle.checks for bundle in config.check_bundles)
    assert (email.regex_to_match, email.format) == (None, "email")
    assert (regex.regex_to_match, regex.format) == ("^A", None)


@pytest.mark.parametrize(
    ("default", "own"),
    [({"regex_to_match": "^A"}, {"format": "email"}), ({"format": "email"}, {"regex_to_match": "^A"})],
)
def test_a_checks_own_pattern_replaces_the_default_one(default: dict[str, str], own: dict[str, str]) -> None:
    """A check's own format replaces a default regex_to_match, and the other way round."""
    config = Config.model_validate(
        {
            "name": "formats",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {"table": "customers", "lower_threshold": 0.99},
            "check_bundles": [
                {
                    "name": "b",
                    "defaults": {"check_type": "RegexMatchCheck", **default},
                    "checks": [{"check_column": "a"}, {"check_column": "e", **own}],
                },
            ],
        },
    )

    inherited, replaced = config.check_bundles[0].checks
    assert (inherited.regex_to_match, inherited.format) == (default.get("regex_to_match"), default.get("format"))
    assert (replaced.regex_to_match, replaced.format) == (own.get("regex_to_match"), own.get("format"))
