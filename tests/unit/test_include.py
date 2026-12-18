# Copyright (c) 2026 koality maintainers
"""Bundles in files of their own, which a configuration's `include` adds (https://github.com/ottogroup/koality/issues/541)."""

import glob
import json
import os
from pathlib import Path

import pytest
from click.testing import CliRunner

from koality.cli import EXIT_ERROR, cli
from koality.exceptions import ConfigError
from koality.models import CHECKS_URL, Config, _matches, config_json_schema, include_bundles, load_yaml

pytestmark = pytest.mark.unit

MAIN = """
name: dqm
defaults:
  lower_threshold: 1
  filters:
    day: {column: date, value: "2024-01-10", type: date}
include: INCLUDE
check_bundles:
  - {name: own, checks: [{check_type: CountCheck, table: own, check_column: "*"}]}
"""


def _bundle(name: str, table: str = "orders") -> str:
    return f"name: {name}\ndefaults: {{table: {table}}}\nchecks:\n  - {{check_type: CountCheck, check_column: '*'}}\n"


def _write(root: Path, files: dict[str, str], include: str = "[bundles/*.yaml]") -> Path:
    for name, text in files.items():
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        (root / name).write_text(text)
    config_path = root / "dqm" / "checks.yaml"
    config_path.parent.mkdir(parents=True, exist_ok=True)
    config_path.write_text(MAIN.replace("INCLUDE", include))
    return config_path


def _names(config: Config) -> list[str]:
    return [bundle.name for bundle in config.check_bundles]


def test_the_included_bundles_follow_the_own_ones_in_sorted_order(tmp_path: Path) -> None:
    """Each pattern relative to the configuration's directory, its files sorted, each a bundle or a list of them."""
    config_path = _write(
        tmp_path,
        {
            "dqm/bundles/b.yaml": _bundle("b"),
            "dqm/bundles/a.yaml": "- {name: a1, checks: []}\n- {name: a2, checks: []}",
            "dqm/bundles/deep/er/c.yaml": _bundle("c"),
            "dqm/bundles/notes.txt": "not a bundle",
            "dqm/extra.yaml": _bundle("extra"),
        },
        "[bundles/*.yaml, extra.yaml, 'bundles/**/*.yaml']",
    )
    config = Config.from_yaml(config_path.read_text(), path=config_path)
    # b.yaml, matched again by bundles/**/*.yaml, is read once
    assert _names(config) == ["own", "a1", "a2", "b", "extra", "c"]
    # The configuration's defaults apply to them as to its own bundles
    check = config.check_bundles[3].checks[0]
    assert (check.table, check.lower_threshold, check.filters["day"].column) == ("orders", 1, "date")


def test_a_single_pattern_and_the_configurations_own_file(tmp_path: Path) -> None:
    """A single pattern may be given; the configuration's own file, which it may match, isn't read as a bundle."""
    config_path = _write(tmp_path, {"dqm/orders.yaml": _bundle("orders")}, "'*.yaml'")
    data = load_yaml(config_path.read_text())
    sources = include_bundles(data, config_path)
    assert "include" not in data
    assert sources == {1: config_path.parent / "orders.yaml"}
    assert _names(Config.model_validate(data)) == ["own", "orders"]


def test_without_own_bundles(tmp_path: Path) -> None:
    """All bundles may come from included files; the schema accepts such a configuration too."""
    config_path = _write(tmp_path, {"dqm/bundles/a.yaml": _bundle("a")})
    config_path.write_text(config_path.read_text().split("check_bundles:")[0])
    assert _names(Config.from_yaml(config_path.read_text(), path=config_path)) == ["a"]
    jsonschema = pytest.importorskip("jsonschema")
    validator = jsonschema.Draft202012Validator(config_json_schema())
    data = load_yaml(config_path.read_text())
    assert list(validator.iter_errors(data)) == []
    # koality reads a null include as none, which leaves no bundle
    assert len(list(validator.iter_errors({**data, "include": None}))) == 1
    assert len(list(validator.iter_errors({**data, "include": []}))) == 1
    del data["include"]
    assert [error.message for error in validator.iter_errors(data)] == [
        f"{data!r} is not valid under any of the given schemas",
    ]


@pytest.mark.parametrize(
    ("files", "include", "error"),
    [
        pytest.param({}, "[bundles/*.yaml]", r"include 'bundles/\*.yaml' matches no file in '.*dqm'", id="no file"),
        pytest.param({}, "[1]", "include takes a file's path or a glob pattern", id="no pattern"),
        pytest.param({}, "'*.yaml'", r"include '\*.yaml' matches no file", id="only the configuration's own"),
        pytest.param(
            {"dqm/bundles/a.yaml": "just text"},
            "[bundles/*.yaml]",
            r"Included file '.*a\.yaml' holds no bundle",
            id="no bundle",
        ),
        pytest.param({"dqm/bundles/a.yaml": ""}, "[bundles/*.yaml]", "holds no bundle", id="empty"),
        pytest.param(
            {"dqm/bundles/a.yaml": "name: [a"},
            "[bundles/*.yaml]",
            r"Included file '.*a\.yaml' is invalid: while parsing",
            id="no YAML",
        ),
    ],
)
def test_an_include_that_reads_no_bundle_is_an_error(
    tmp_path: Path,
    files: dict[str, str],
    include: str,
    error: str,
) -> None:
    """Naming the pattern or the file; the CLI says which configuration includes it."""
    config_path = _write(tmp_path, files, include)
    with pytest.raises(ValueError, match=error):
        Config.from_yaml(config_path.read_text(), path=config_path)
    result = CliRunner().invoke(cli, ["validate", "--config_path", str(config_path)])
    assert result.exit_code == EXIT_ERROR
    assert f"Configuration '{config_path}' is invalid: " in result.output


def test_a_validation_error_names_the_file_of_the_bundle(tmp_path: Path) -> None:
    """Also of two bundles of one name, in different files."""
    config_path = _write(
        tmp_path,
        {
            "dqm/bundles/a.yaml": _bundle("orders"),
            "dqm/bundles/b.yaml": "name: broken\nchecks: [{check_type: CountCheck, table: t}]",
            "dqm/bundles/c.yaml": _bundle("fine"),
        },
    )
    result = CliRunner().invoke(cli, ["validate", "--config_path", str(config_path)])
    assert result.exit_code == EXIT_ERROR
    bundles = config_path.parent / "bundles"
    assert f"Bundles from included files:\n  check_bundles.2 ('broken'): {bundles / 'b.yaml'}\n" in result.output
    assert "c.yaml" not in result.output

    # A bundle named like what a message quotes isn't listed, only one it names as a bundle
    (bundles / "b.yaml").write_text(_bundle("day"))
    own = config_path.read_text()
    config_path.write_text(own.replace('check_column: "*"}', 'check_column: "*", drop_filters: [x]}'))
    result = CliRunner().invoke(cli, ["validate", "--config_path", str(config_path)])
    assert result.exit_code == EXIT_ERROR
    assert "theirs are ['day']" in result.output
    assert "Bundles from included files" not in result.output
    config_path.write_text(own)

    (bundles / "b.yaml").write_text(_bundle("orders"))
    result = CliRunner().invoke(cli, ["run", "--config_path", str(config_path)])
    assert result.exit_code == EXIT_ERROR
    assert "check_bundles 1 and 2 are both named 'orders'" in result.output
    assert f"check_bundles.1 ('orders'): {bundles / 'a.yaml'}\n  check_bundles.2 ('orders'): {bundles / 'b.yaml'}" in (
        result.output
    )


def test_overwrites_and_print_see_the_included_bundles(tmp_path: Path) -> None:
    """`-o check_bundles.<name>` reaches an included bundle; print shows one configuration, without include."""
    config_path = _write(tmp_path, {"dqm/bundles/a.yaml": _bundle("orders")})
    result = CliRunner().invoke(
        cli,
        ["print", "--config_path", str(config_path), "-o", "check_bundles.orders.0.table=returns"],
    )
    assert result.exit_code == 0, result.output
    printed = load_yaml(result.output)
    assert "include" not in printed
    config = Config.model_validate(printed)
    assert _names(config) == ["own", "orders"]
    assert config.check_bundles[1].checks[0].table == "returns"


def test_a_configuration_validated_with_include_left_to_read_is_an_error() -> None:
    """Its patterns are relative to the configuration's file, which a mapping doesn't know."""
    with pytest.raises(ValueError, match=r"include is read with the configuration's file: read it with"):
        Config.model_validate({"name": "x", "include": ["bundles/*.yaml"], "check_bundles": []})


def test_an_include_that_adds_no_bundle_to_none_is_an_error(tmp_path: Path) -> None:
    """Rather than a configuration without checks, which would pass."""
    config_path = tmp_path / "checks.yaml"
    for text, error in (
        ("include: []\n", r"check_bundles\n\s+Field required"),
        ("include:\ncheck_bundles:\n", r"check_bundles\n\s+Input should be a valid list"),
    ):
        config_path.write_text(f"name: x\n{text}")
        with pytest.raises(ValueError, match=error):
            Config.from_yaml(config_path.read_text(), path=config_path)


def test_a_path_with_globs_special_characters(tmp_path: Path) -> None:
    """Is read as the path it is when no file matches it as a pattern."""
    config_path = _write(tmp_path, {"dqm/bundles/[eu].yaml": _bundle("eu")}, "['bundles/[eu].yaml']")
    assert _names(Config.from_yaml(config_path.read_text(), path=config_path)) == ["own", "eu"]


def test_a_bundle_named_with_a_quote_is_listed(tmp_path: Path) -> None:
    """Messages quote some names by hand ('o'reilly'), others with repr ("o'reilly")."""
    check = "{check_type: CountCheck, table: t, check_column: '*', filters: {x: {type: other}}}"
    config_path = _write(tmp_path, {"dqm/bundles/a.yaml": f"name: o'reilly\nchecks: [{check}]"})
    result = CliRunner().invoke(cli, ["validate", "--config_path", str(config_path)])
    assert result.exit_code == EXIT_ERROR
    assert 'check_bundles.1 ("o\'reilly"): ' in result.output


def test_the_configurations_own_file_in_another_spelling(tmp_path: Path) -> None:
    """In another case, on a case-insensitive file system, isn't read as a bundle either.

    https://github.com/ottogroup/koality/issues/640
    """
    config_path = _write(tmp_path, {"dqm/orders.yaml": _bundle("orders")}, "'*.yaml'")
    other_spelling = config_path.with_name("Checks.yaml")
    if not other_spelling.exists():
        pytest.skip("a case-sensitive file system")
    assert _names(Config.from_yaml(config_path.read_text(), path=other_spelling)) == ["own", "orders"]


def test_a_file_matched_in_another_case_is_read_once(tmp_path: Path) -> None:
    """On a case-insensitive file system (https://github.com/ottogroup/koality/issues/640)."""
    config_path = _write(tmp_path, {"dqm/bundles/a.yaml": _bundle("a")}, "[bundles/a.yaml, bundles/A.yaml]")
    if not (config_path.parent / "bundles" / "A.yaml").exists():
        pytest.skip("a case-sensitive file system")
    assert _names(Config.from_yaml(config_path.read_text(), path=config_path)) == ["own", "a"]


def test_a_file_matched_by_a_hard_link_is_read_once(tmp_path: Path) -> None:
    """Https://github.com/ottogroup/koality/issues/640."""
    config_path = _write(tmp_path, {"dqm/bundles/a.yaml": _bundle("a")})
    try:
        (config_path.parent / "bundles" / "z.yaml").hardlink_to(config_path.parent / "bundles" / "a.yaml")
    except OSError:
        pytest.skip("no hard links")
    assert _names(Config.from_yaml(config_path.read_text(), path=config_path)) == ["own", "a"]


def test_a_bundle_without_checks_is_an_error(tmp_path: Path) -> None:
    """As the model and the JSON Schema declare (https://github.com/ottogroup/koality/issues/635)."""
    config_path = _write(tmp_path, {"dqm/bundles/x.yaml": "name: x\ndefaults: {table: orders}\n"})
    result = CliRunner().invoke(cli, ["validate", "--config_path", str(config_path)])
    assert result.exit_code == EXIT_ERROR
    assert "holds no bundle: its checks are missing, or aren't a list" in result.output


OUTSIDE = "names a path outside"


@pytest.mark.parametrize(
    "include",
    ["../shared/x.yaml", "'../shared/*.yaml'", "'./../shared/x.yaml'", "'*/../../shared/x.yaml'", "ABSOLUTE"],
)
def test_a_file_outside_the_configurations_directory_is_read_only_if_allowed(tmp_path: Path, include: str) -> None:
    """So validating someone else's configuration reads only its tree (https://github.com/ottogroup/koality/issues/777)."""
    include = include.replace("ABSOLUTE", json.dumps(str(tmp_path / "shared" / "x.yaml")))
    config_path = _write(tmp_path, {"shared/x.yaml": _bundle("x"), "dqm/sub/notes.txt": ""}, include)

    with pytest.raises(ValueError, match=f"include .* {OUTSIDE} '.*dqm'.*--include-outside") as error:
        Config.from_yaml(config_path.read_text(), path=config_path)
    # Not naming the file (but in the pattern), which may be outside
    assert str(error.value).count("x.yaml") == include.count("x.yaml")
    assert _names(Config.from_yaml(config_path.read_text(), path=config_path, include_outside=True)) == ["own", "x"]

    # Nor telling whether a file outside exists
    (tmp_path / "shared" / "x.yaml").unlink()
    with pytest.raises(ValueError, match=OUTSIDE):
        Config.from_yaml(config_path.read_text(), path=config_path)


def test_an_absolute_path_in_the_configurations_directory_is_read(tmp_path: Path) -> None:
    """Https://github.com/ottogroup/koality/issues/777."""
    absolute = json.dumps(str(tmp_path / "dqm" / "bundles" / "a.yaml"))
    config_path = _write(tmp_path, {"dqm/bundles/a.yaml": _bundle("a")}, absolute)
    assert _names(Config.from_yaml(config_path.read_text(), path=config_path)) == ["own", "a"]


def test_a_symlink_out_of_the_configurations_directory_is_read_only_if_allowed(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A path through one is an error, a glob's match through one is left out, as if it didn't exist.

    Whether or not its target exists, so that neither tells it (https://github.com/ottogroup/koality/issues/777).
    """
    config_path = _write(tmp_path, {"secret/x.yaml": _bundle("x"), "dqm/bundles/a.yaml": _bundle("a")})
    link = config_path.parent / "bundles" / "x.yaml"
    try:
        link.symlink_to(tmp_path / "secret" / "x.yaml")
        (config_path.parent / "linked").symlink_to(tmp_path / "secret", target_is_directory=True)
    except OSError:
        pytest.skip("no symlinks")

    def read(include: str, *, include_outside: bool = False) -> list[str]:
        config_path.write_text(MAIN.replace("INCLUDE", include))
        return _names(Config.from_yaml(config_path.read_text(), path=config_path, include_outside=include_outside))

    for target in ("x.yaml", "nope.yaml"):
        link.unlink()
        link.symlink_to(tmp_path / "secret" / target)
        for include in ("[bundles/x.yaml]", "[linked/x.yaml]", f"[linked/{target}]"):
            with pytest.raises(ValueError, match=OUTSIDE):
                read(include)
        # Warned of, as its checks don't run (https://github.com/ottogroup/koality/issues/870)
        caplog.clear()
        assert read("[bundles/*.yaml]") == ["own", "a"]
        (warning,) = caplog.messages
        assert f"leaves out {str(link)!r}, a symlink out of the configuration's directory" in warning
        with pytest.raises(ValueError, match=r"matches no file in "):
            read("['*/x.yaml']")
    link.unlink()
    link.symlink_to(tmp_path / "secret" / "x.yaml")
    assert read("[bundles/*.yaml]", include_outside=True) == ["own", "a", "x"]


def test_a_directory_symlinked_out_of_the_configurations_directory_that_double_star_finds_is_warned_of(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """As one the pattern's other parts match, its bundles left out (https://github.com/ottogroup/koality/issues/916)."""
    config_path = _write(tmp_path, {"secret/x.yaml": _bundle("x"), "dqm/bundles/a.yaml": _bundle("a")})
    link = config_path.parent / "bundles" / "outdir"
    try:
        link.symlink_to(tmp_path / "secret", target_is_directory=True)
        (config_path.parent / "bundles" / "outfile").symlink_to(tmp_path / "secret" / "x.yaml")
    except OSError:
        pytest.skip("no symlinks")
    config_path.write_text(MAIN.replace("INCLUDE", "['**/*.yaml']"))

    for _ in range(2):
        caplog.clear()
        assert _names(Config.from_yaml(config_path.read_text(), path=config_path)) == ["own", "a"]
        # Once each, whatever it points to, which isn't read: a directory, a file
        assert sorted(message.split(",")[0] for message in caplog.messages) == [
            f"include leaves out {str(link)!r}",
            f"include leaves out {str(link.with_name('outfile'))!r}",
        ]
    included = Config.from_yaml(config_path.read_text(), path=config_path, include_outside=True)
    assert _names(included) == ["own", "a", "x"]


def test_a_configuration_that_is_a_symlink_out_of_its_directory_includes_its_neighbours(tmp_path: Path) -> None:
    """Its own file isn't read (https://github.com/ottogroup/koality/issues/777)."""
    config_path = _write(tmp_path, {"dqm/a.yaml": _bundle("a")}, "'*.yaml'")
    (tmp_path / "repo").mkdir()
    try:
        (tmp_path / "repo" / "checks.yaml").symlink_to(config_path)
        (tmp_path / "repo" / "a.yaml").symlink_to(config_path.parent / "a.yaml")
    except OSError:
        pytest.skip("no symlinks")
    (tmp_path / "repo" / "b.yaml").write_text(_bundle("b"))
    # a.yaml is a symlink out of repo, so not read
    assert _names(Config.from_yaml(config_path.read_text(), path=tmp_path / "repo" / "checks.yaml")) == ["own", "b"]


def test_a_symlink_loop_is_no_file(tmp_path: Path) -> None:
    """Not an error of resolving it (https://github.com/ottogroup/koality/issues/777)."""
    config_path = _write(tmp_path, {"dqm/bundles/a.yaml": _bundle("a")})
    try:
        (config_path.parent / "bundles" / "loop.yaml").symlink_to("loop.yaml")
    except OSError:
        pytest.skip("no symlinks")
    assert _names(Config.from_yaml(config_path.read_text(), path=config_path)) == ["own", "a"]


def test_a_configuration_path_with_dotdot_through_a_symlink(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Its includes are in its directory (https://github.com/ottogroup/koality/issues/777)."""
    config_path = _write(tmp_path, {"dqm/bundles/a.yaml": _bundle("a")}, "bundles/a.yaml")
    (tmp_path / "cwd").mkdir()
    try:
        (tmp_path / "link").symlink_to(config_path.parent, target_is_directory=True)
    except OSError:
        pytest.skip("no symlinks")
    monkeypatch.chdir(tmp_path / "cwd")
    path = Path("..") / "link" / "checks.yaml"
    assert _names(Config.from_yaml(config_path.read_text(), path=path)) == ["own", "a"]


def test_an_included_files_hint_is_kept(tmp_path: Path) -> None:
    """Koality's own, e.g. of an unquoted * (https://github.com/ottogroup/koality/issues/777)."""
    config_path = _write(tmp_path, {"dqm/bundles/a.yaml": "name: a\nchecks:\n  - check_column: *\n"})
    with pytest.raises(ValueError, match="Hint: YAML reads an unquoted"):
        Config.from_yaml(config_path.read_text(), path=config_path)


@pytest.mark.parametrize(
    ("text", "error"),
    [
        ("line one\nTOKEN=abc123secret: x: y\n", "mapping values are not allowed here (line 2, column 19)"),
        ("abc123secret: 1\nabc123secret: 2\n", "found duplicate key (line 2, column 1)"),
        ("123456789: 1\n123456789: 2\n", "found duplicate key (line 2, column 1)"),
        ("a:\n\tb: abc123secret\n", "found character '\\t' that cannot start any token (line 2, column 1)"),
        ("[abc123secret, 2", "expected ',' or ']', but got '<stream end>' (line 1, column 17)"),
        ("x: !!int <abc123secret>\n", "found '...' (line 1, column 4)"),
        ("k: abc123secret\x07\n", "it has a character YAML doesn't allow (position 15)"),
        ("x: !!int abc123secret\n", "found '...' (line 1, column 4)"),
        ("x: !!float abc123secret\n", "found '...' (line 1, column 4)"),
        ("x: !!timestamp abc123secret\n", "found '...' (line 1, column 4)"),
    ],
)
def test_an_included_files_error_doesnt_quote_its_text(tmp_path: Path, text: str, error: str) -> None:
    """Which may be a file with a secret in the configuration's tree, e.g. `.git/config`.

    https://github.com/ottogroup/koality/issues/777
    """
    config_path = _write(tmp_path, {"dqm/bundles/a.yaml": text})

    with pytest.raises(ValueError, match="is invalid: ") as raised:
        Config.from_yaml(config_path.read_text(), path=config_path)
    result = CliRunner().invoke(cli, ["validate", "--config_path", str(config_path)])

    # Nor in a traceback, with its cause
    assert raised.value.__cause__ is None
    assert raised.value.__suppress_context__
    for output in (str(raised.value), result.output):
        assert "abc123secret" not in output
        assert "123456789" not in output
    assert str(raised.value).endswith(error), str(raised.value)
    assert result.exit_code == EXIT_ERROR


@pytest.mark.parametrize("command", ["run", "validate", "explain", "print", "setup"])
def test_each_command_reads_an_included_file_outside_only_with_include_outside(tmp_path: Path, command: str) -> None:
    """Https://github.com/ottogroup/koality/issues/777."""
    config_path = _write(tmp_path, {"shared/x.yaml": _bundle("x")}, "../shared/x.yaml")
    args = [command, "--config_path", str(config_path)]

    refused = CliRunner().invoke(cli, args)
    allowed = CliRunner().invoke(cli, [*args, "--include-outside"])

    assert refused.exit_code == EXIT_ERROR
    assert OUTSIDE in refused.output
    assert OUTSIDE not in allowed.output
    if command != "run":
        # The run fails on its tables, which don't exist
        assert allowed.exit_code == 0, allowed.output


def test_an_included_file_that_isnt_utf_8_is_reported_without_its_bytes(tmp_path: Path) -> None:
    """Https://github.com/ottogroup/koality/issues/777."""
    config_path = _write(tmp_path, {})
    (config_path.parent / "bundles").mkdir()
    (config_path.parent / "bundles" / "a.yaml").write_bytes(b"k: \x9f\n")
    with pytest.raises(ValueError, match=r"is invalid: it isn't UTF-8 text \(position 3\)$"):
        Config.from_yaml(config_path.read_text(), path=config_path)


def test_an_absolute_path_through_a_symlink_into_the_directory_is_read(tmp_path: Path) -> None:
    """In it once resolved (https://github.com/ottogroup/koality/issues/777)."""
    config_path = _write(tmp_path, {"dqm/bundles/a.yaml": _bundle("a")})
    try:
        (tmp_path / "link").symlink_to(config_path.parent, target_is_directory=True)
    except OSError:
        pytest.skip("no symlinks")
    for include in (tmp_path / "link" / "bundles" / "a.yaml", tmp_path / "link" / "bundles" / "*.yaml"):
        config_path.write_text(MAIN.replace("INCLUDE", json.dumps(str(include))))
        assert _names(Config.from_yaml(config_path.read_text(), path=config_path)) == ["own", "a"]


def test_an_include_with_a_null_character_is_a_configuration_error(tmp_path: Path) -> None:
    """Not a ValueError of the file system's (https://github.com/ottogroup/koality/issues/777)."""
    config_path = _write(tmp_path, {}, '"a\\0b.yaml"')
    with pytest.raises(ConfigError, match="include takes a file's path"):
        Config.from_yaml(config_path.read_text(), path=config_path)


def test_a_path_through_a_directory_outside_back_into_the_configurations_is_refused(tmp_path: Path) -> None:
    """Whether or not that directory exists, which reading it would tell (https://github.com/ottogroup/koality/issues/777)."""
    config_path = _write(tmp_path, {"dqm/bundles/a.yaml": _bundle("a"), "outside/x": ""})
    for through in ("outside", "nope"):
        config_path.write_text(MAIN.replace("INCLUDE", f"../{through}/../dqm/bundles/a.yaml"))
        with pytest.raises(ValueError, match=OUTSIDE):
            Config.from_yaml(config_path.read_text(), path=config_path)
    # Its parent's, on the way back in, is fine
    config_path.write_text(MAIN.replace("INCLUDE", "../dqm/bundles/a.yaml"))
    assert _names(Config.from_yaml(config_path.read_text(), path=config_path)) == ["own", "a"]


@pytest.mark.parametrize("include_outside", [False, True], ids=["contained", "--include-outside"])
def test_the_configurations_variables_reach_an_included_bundle(tmp_path: Path, include_outside: bool) -> None:  # noqa: FBT001
    """Its `variables`, set with --var, in a file of its tree, and one outside it only with --include-outside.

    https://github.com/ottogroup/koality/issues/777, https://github.com/ottogroup/koality/issues/628
    """
    bundle = (
        "name: NAME\ndefaults: {table: '${SCHEMA}.orders'}\nchecks:\n  - {check_type: CountCheck, check_column: '*'}\n"
    )
    config_path = _write(
        tmp_path,
        {"dqm/bundles/a.yaml": bundle.replace("NAME", "a"), "shared/b.yaml": bundle.replace("NAME", "b")},
        "[bundles/a.yaml, ../shared/b.yaml]",
    )
    config_path.write_text("variables:\n  SCHEMA: dev\n" + config_path.read_text())
    args = ["print", "--config_path", str(config_path), "--format", "json", "--var", "SCHEMA=prod"]

    result = CliRunner().invoke(cli, args + (["--include-outside"] if include_outside else []))

    if include_outside:
        assert result.exit_code == 0, result.output
        tables = {bundle["name"]: bundle["checks"][0]["table"] for bundle in json.loads(result.output)["check_bundles"]}
        assert (tables["a"], tables["b"]) == ("prod.orders", "prod.orders")
        return
    assert result.exit_code == EXIT_ERROR
    assert OUTSIDE in result.output
    # Its own tree's file alone
    config_path.write_text(config_path.read_text().replace(", ../shared/b.yaml", ""))
    result = CliRunner().invoke(cli, args)
    assert result.exit_code == 0, result.output
    tables = [bundle["checks"][0]["table"] for bundle in json.loads(result.output)["check_bundles"]]
    assert tables[1:] == ["prod.orders"]


@pytest.mark.parametrize(
    ("content", "error"),
    [
        (
            '{"name": "SECRET", "checks": [{"check_type": "SECRET"}]}',
            f"none of its checks has a known check_type. (All check types: {CHECKS_URL})",
        ),
        (
            "{name: SECRET, checks: [{check_type: CountChek, SECRET: SECRET}]}",
            "none of its checks has a known check_type. Did you mean 'CountCheck'?",
        ),
        ("{name: SECRET, defaults: {check_type: SECRET}, checks: []}", "none of its checks has a known check_type."),
        # What replaces a removed check type (https://github.com/ottogroup/koality/issues/964)
        (
            "{name: SECRET, checks: [{check_type: ValuesInSetCheck}]}",
            "none of its checks has a known check_type. ValuesInSetCheck was removed in koality 2.0: use ValueSetCheck",
        ),
        ("{SECRET: SECRET}", "a bundle has only the keys name, defaults and checks."),
        ("{name: SECRET, cheks: []}", "a bundle has only the keys name, defaults and checks. Did you mean 'checks'?"),
        ("{name: {SECRET: SECRET}, checks: []}", "its name is missing, or isn't text"),
        ("{name: SECRET}", "its checks are missing, or aren't a list"),
        ("{name: SECRET, checks: {SECRET: SECRET}}", "its checks are missing, or aren't a list"),
        ("{name: SECRET, checks: [SECRET]}", "its defaults or a check isn't a mapping"),
        ("{name: SECRET, checks: [{SECRET: SECRET}]}", "it has no check_type, and an option koality doesn't know."),
        (
            "{name: SECRET, defaults: {tabel: SECRET}, checks: []}",
            "it has no check_type, and an option koality doesn't know. Did you mean 'table'?",
        ),
        ("[SECRET]", "expected a bundle (a mapping) or a list of bundles"),
    ],
)
def test_an_included_file_that_isnt_a_bundle_is_reported_without_its_values(
    tmp_path: Path,
    content: str,
    error: str,
) -> None:
    """Nor its keys: it may be a file with a secret (https://github.com/ottogroup/koality/issues/794)."""
    config_path = _write(tmp_path, {"dqm/bundles/a.yaml": content})
    # With a check_type in the global defaults, which its checks would take
    config_path.write_text(config_path.read_text().replace("defaults:", "defaults:\n  check_type: CountCheck"))

    with pytest.raises(ConfigError) as raised:
        Config.from_yaml(config_path.read_text(), path=config_path)
    result = CliRunner().invoke(cli, ["validate", "--config_path", str(config_path)])

    item = " 0" if content.startswith("[") else ""
    assert f"a.yaml' holds no bundle{item}: {error}" in str(raised.value)
    assert ".." not in str(raised.value)
    assert result.exit_code == EXIT_ERROR
    assert "holds no bundle" in result.output
    assert "SECRET" not in result.output


def test_the_bundle_of_a_list_that_is_none_is_named(tmp_path: Path) -> None:
    """By its index in the file (https://github.com/ottogroup/koality/issues/794)."""
    config_path = _write(tmp_path, {"dqm/bundles/a.yaml": "- {name: a, checks: []}\n- {name: b}"})
    with pytest.raises(ConfigError, match=r"a\.yaml' holds no bundle 1: its checks are missing"):
        Config.from_yaml(config_path.read_text(), path=config_path)


def test_a_mistake_in_an_included_bundle_is_still_quoted(tmp_path: Path) -> None:
    """With a check of a known type, it's a bundle (https://github.com/ottogroup/koality/issues/794)."""
    checks = "[{check_type: CountCheck, table: t, check_column: '*', lower_treshold: 1}, {check_type: CountChek}]"
    config_path = _write(tmp_path, {"dqm/bundles/a.yaml": f"name: orders\nchecks: {checks}"})
    result = CliRunner().invoke(cli, ["validate", "--config_path", str(config_path)])
    assert result.exit_code == EXIT_ERROR
    assert "Bundle 'orders', check 0 (CountCheck): unknown option 'lower_treshold'" in result.output
    assert "Bundle 'orders', check 1: unknown check_type 'CountChek'" in result.output


def test_an_included_bundles_checks_may_take_the_defaults_check_type(tmp_path: Path) -> None:
    """The global ones' (https://github.com/ottogroup/koality/issues/794)."""
    config_path = _write(tmp_path, {"dqm/bundles/a.yaml": "name: a\nchecks: [{table: t, check_column: '*'}]"})
    config_path.write_text(config_path.read_text().replace("defaults:", "defaults:\n  check_type: CountCheck"))
    assert _names(Config.from_yaml(config_path.read_text(), path=config_path)) == ["own", "a"]


PATTERNS = [
    "**",
    "**/*.yaml",
    "**/**/x.yaml",
    "*",
    "*/*",
    "*/x.yaml",
    "a/**",
    "a/**/x.yaml",
    "**/b/*.yaml",
    "**/b/**/x.yaml",
    "[ab]/*.y?ml",
    ".hidden/*.yaml",
    "**/.hidden/*.yaml",
    ".*",
    "nope/**",
    "a/x.yaml/**",
    "a**/x.yaml",
]


@pytest.mark.parametrize("pattern", PATTERNS)
def test_a_pattern_matches_the_files_glob_matches(tmp_path: Path, pattern: str) -> None:
    """Python's own, without symlinks (https://github.com/ottogroup/koality/issues/795)."""
    for name in ("x.yaml", "a/x.yaml", "a/y.yml", "a/b/x.yaml", "a/b/c/x.yaml", "b/x.yaml", ".hidden/x.yaml", "a/.h/x"):
        (tmp_path / name).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / name).write_text("")
    expected = {tmp_path / name for name in glob.glob(pattern, root_dir=tmp_path, recursive=True)}  # noqa: PTH207

    found = _matches(tmp_path, Path(pattern).parts, lambda _: True, lambda _: True)

    assert len(found) == len(set(found))
    assert {path for path in found if path.is_file()} == {path for path in expected if path.is_file()}


@pytest.mark.parametrize("pattern", ["**/*.yaml", "/".join(["*"] * 20) + "/*.yaml"], ids=["**", "*/*/..."])
@pytest.mark.parametrize("include_outside", [False, True], ids=["contained", "--include-outside"])
def test_a_symlink_cycle_is_followed_once(tmp_path: Path, pattern: str, include_outside: bool) -> None:  # noqa: FBT001
    """Instead of along all paths through it, which takes forever (https://github.com/ottogroup/koality/issues/795)."""
    config_path = _write(tmp_path, {"dqm/teams/a/a.yaml": _bundle("a"), "dqm/b.yaml": _bundle("b")}, f"'{pattern}'")
    try:
        for link in ("l1", "l2", "l3"):
            (config_path.parent / link).symlink_to(".", target_is_directory=True)
    except OSError:
        pytest.skip("no symlinks")
    names = _names(Config.from_yaml(config_path.read_text(), path=config_path, include_outside=include_outside))
    assert sorted(names) == ["a", "b", "own"]


def test_a_symlinked_directory_in_the_tree_is_searched_and_one_outside_isnt_listed(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One to / would have the whole file system walked (https://github.com/ottogroup/koality/issues/795)."""
    files = {"dqm/shared/s.yaml": _bundle("s"), "dqm/teams/a/a.yaml": _bundle("a"), "secret/deep/x.yaml": _bundle("x")}
    config_path = _write(tmp_path, files, "'teams/**/*.yaml'")
    teams = config_path.parent / "teams"
    try:
        (teams / "out").symlink_to(tmp_path / "secret", target_is_directory=True)
        (teams / "in").symlink_to(config_path.parent / "shared", target_is_directory=True)
        (teams / "loop").symlink_to("loop", target_is_directory=True)
    except OSError:
        pytest.skip("no symlinks")
    listed = []
    scandir = os.scandir

    def recording(path: str | Path = ".") -> object:
        listed.append(Path(path).resolve())
        return scandir(path)

    monkeypatch.setattr(os, "scandir", recording)
    for pattern in ("teams/**/*.yaml", "teams/*/*.yaml", "teams/*/**/*.yaml"):
        text = config_path.read_text().replace("teams/**/*.yaml", pattern)
        assert _names(Config.from_yaml(text, path=config_path)) == ["own", "a", "s"]
    assert (config_path.parent / "shared").resolve() in listed
    assert not [path for path in listed if path.is_relative_to((tmp_path / "secret").resolve())]
    assert _names(Config.from_yaml(config_path.read_text(), path=config_path, include_outside=True)) == [
        "own",
        "a",
        "s",
        "x",
    ]


@pytest.mark.parametrize("included", [False, True], ids=["own file", "included"])
@pytest.mark.parametrize(
    ("value", "error"),
    [
        ("!!timestamp abc", "expected a date or timestamp, found 'abc'"),
        ("!!float ''", "expected a number, found ''"),
        ("[" * 3000 + "x", "it's nested too deeply"),
    ],
    ids=["timestamp", "float", "nested"],
)
def test_yaml_pyyaml_crashes_on_is_a_configuration_error(
    tmp_path: Path,
    value: str,
    error: str,
    included: bool,  # noqa: FBT001
) -> None:
    """With the file's name (https://github.com/ottogroup/koality/issues/796)."""
    config_path = _write(tmp_path, {"dqm/bundles/a.yaml": f"name: a\nday: {value}\n"})
    if not included:
        config_path.write_text(f"name: x\nday: {value}\ncheck_bundles: []\n")

    with pytest.raises(ConfigError) as raised:
        Config.from_yaml(config_path.read_text(), path=config_path)

    error = error.replace("'abc'", "'...'").replace("''", "'...'") if included else error
    assert error in str(raised.value)
    assert ("a.yaml" if included else "checks.yaml") in str(raised.value)
    for command in ("validate", "run"):
        result = CliRunner().invoke(cli, [command, "--config_path", str(config_path)])
        assert result.exit_code == EXIT_ERROR
        assert f"Configuration '{config_path}' is invalid" in result.output
        assert error in result.output
        assert "Traceback" not in result.output
