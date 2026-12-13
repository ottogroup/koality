# Copyright (c) 2026 koality maintainers
"""Bundles in files of their own, which a configuration's `include` adds (https://github.com/ottogroup/koality/issues/541)."""

from pathlib import Path

import pytest
from click.testing import CliRunner

from koality.cli import EXIT_ERROR, cli
from koality.models import Config, config_json_schema, include_bundles, load_yaml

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
    assert "check_bundles.1.checks\n  Field required" in result.output
