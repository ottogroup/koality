# Copyright (c) 2026 koality maintainers
"""The docs' configurations are valid, check pages show their SQL, the Actions recipe pins as the workflows do."""

import re
import shlex
import textwrap
from pathlib import Path

import pytest
from click.testing import CliRunner

from koality.cli import cli
from koality.executor import create_checks
from koality.models import Config, config_json_schema, load_yaml
from koality.utils import format_sql

pytestmark = pytest.mark.unit

DOCS = Path(__file__).parents[2] / "docs"
_YAML = re.compile(r"^```ya?ml\n(.*?)^```", re.MULTILINE | re.DOTALL)
_SQL = re.compile(r"^```sql\n(.*?)^```", re.MULTILINE | re.DOTALL)
# A fragment may leave out the keys a whole configuration needs; they're filled in to check the rest
_FRAGMENT_DEFAULTS = {"name": "docs-example", "database_setup": "", "database_accessor": "", "defaults": {}}
# The first line of a block that only shows the keys and their types
_OVERVIEW = "not a working configuration"


# The check of a fragment without check bundles (e.g. only `defaults`), whose rules apply per check
_STAND_IN_CHECK = {"check_type": "CountCheck", "table": "orders", "check_column": "*", "lower_threshold": 1}


def _as_config(data: object) -> dict | None:
    """Return the configuration a YAML block shows, with what a fragment leaves out filled in; None if it isn't one.

    A block is a whole configuration, its top-level keys without check bundles (e.g. only `defaults`, see
    https://github.com/ottogroup/koality/issues/750), a bundle (`checks`), or a check's `filters`.
    """
    if not isinstance(data, dict):
        return None
    if "check_bundles" in data:
        return {**_FRAGMENT_DEFAULTS, **data}
    if set(data) == {"filters"}:
        return {**_FRAGMENT_DEFAULTS, "check_bundles": [{"name": "b", "checks": [{**_STAND_IN_CHECK, **data}]}]}
    if "checks" in data and set(data) <= {"name", "defaults", "checks"}:
        return {**_FRAGMENT_DEFAULTS, "check_bundles": [{"name": "b", **data}]}
    if set(data) <= set(Config.model_fields):
        return {**_FRAGMENT_DEFAULTS, **data, "check_bundles": [{"name": "b", "checks": [_STAND_IN_CHECK]}]}
    return None


def _configs() -> list[tuple[str, dict]]:
    """Return each YAML block in the docs that shows a configuration or a part of one (see `_as_config`)."""
    configs = []
    for page in sorted(DOCS.rglob("*.md")):
        text = page.read_text()
        for match in _YAML.finditer(text):
            block = match.group(1)
            if _OVERVIEW in block.partition("\n")[0]:
                continue
            config = _as_config(load_yaml(block))
            if config is not None:
                line = text[: match.start()].count("\n") + 1
                configs.append((f"{page.relative_to(DOCS)}:{line}", config))
    return configs


CONFIGS = _configs()


def test_the_docs_have_configurations() -> None:
    """The examples are found (guards against the pattern silently matching nothing)."""
    assert len(CONFIGS) > 5


@pytest.mark.parametrize("config", [config for _, config in CONFIGS], ids=[where for where, _ in CONFIGS])
def test_a_configuration_in_the_docs_is_valid(config: dict) -> None:
    """Koality accepts the configuration and creates its checks."""
    create_checks(Config.model_validate(config))


@pytest.mark.parametrize("config", [config for _, config in CONFIGS], ids=[where for where, _ in CONFIGS])
def test_a_configuration_in_the_docs_passes_the_schema(config: dict) -> None:
    """Editors using the JSON Schema accept it too."""
    jsonschema = pytest.importorskip("jsonschema")
    errors = [error.message for error in jsonschema.Draft202012Validator(config_json_schema()).iter_errors(config)]
    assert not errors


# The pages whose `koality ... --config_path checks.yaml` commands are of the page's configuration of this name (the
# one with check bundles)
_COMMAND_PAGES = {"getting-started.md": "my_dqm_checks", "configuration.md": "ecommerce_dqm"}
_COMMAND = re.compile(r"^koality (run|validate|explain|print) --config_path checks\.yaml(.*)$", re.MULTILINE)
# The options of `koality explain` taking a value: of a `run`, it shows what that run would do, without reading data
_EXPLAIN_OPTIONS = frozenset(
    (
        "-o",
        "--overwrites",
        "-dsv",
        "--database_setup_variable",
        "--var",
        "--bundle",
        "--check-type",
        "--tag",
        "--exclude-tag",
    ),
)
# The other commands' options it leaves out (of the output, of reading data, of a run's days), with a value or not
_OTHER_OPTIONS = frozenset(("--format", "--output", "--from", "--to", "--indent", "--price-per-tib"))
_OTHER_FLAGS = frozenset(("--no-alerts", "-v", "--verbose", "--exit-zero", "--progress", "--no-progress"))
_OTHER_FLAGS |= {"--show-secrets", "--compare-aggregate-at-source"}


def _commands() -> list[tuple[str, str, list[str]]]:
    """Return each page's commands of its configuration as `koality explain` arguments, but those reading data."""
    commands = []
    for name, config_name in _COMMAND_PAGES.items():
        text = (DOCS / name).read_text()
        (config,) = (
            block for match in _YAML.finditer(text) if _name(load_yaml(block := match.group(1))) == config_name
        )
        for match in _COMMAND.finditer(text):
            # `--bundle=orders` as `--bundle orders`
            args = [part for arg in shlex.split(match.group(2)) for part in _split_option(arg)]
            if "--connect" in args:
                continue
            kept = []
            options = iter(args)
            for option in options:
                if option in _OTHER_FLAGS:
                    continue
                assert option in _EXPLAIN_OPTIONS | _OTHER_OPTIONS, (
                    f"{name}: an option this test doesn't know: {option}"
                )
                value = next(options)
                if option in _EXPLAIN_OPTIONS:
                    kept += [option, value]
            if match.group(1) == "explain" and "--format" in args:
                kept += ["--format", args[args.index("--format") + 1]]
            line = text[: match.start()].count("\n") + 1
            commands.append((f"{name}:{line}", config, kept))
    return commands


def _split_option(arg: str) -> list[str]:
    """Return a long option with its value after `=` as the two, anything else as it is."""
    return arg.split("=", 1) if arg.startswith("--") and "=" in arg else [arg]


def _name(data: object) -> object:
    """Return the `name` of a configuration with check bundles, None of anything else."""
    return data.get("name") if isinstance(data, dict) and "check_bundles" in data else None


COMMANDS = _commands()


@pytest.mark.parametrize(("config", "args"), [command[1:] for command in COMMANDS], ids=[c[0] for c in COMMANDS])
def test_a_command_in_the_docs_works_on_the_pages_configuration(config: str, args: list[str], tmp_path: Path) -> None:
    """Its options and overwrites fit the configuration next to it (https://github.com/ottogroup/koality/issues/742)."""
    path = tmp_path / "checks.yaml"
    path.write_text(config)

    result = CliRunner().invoke(cli, ["explain", "--config_path", str(path), *args])

    assert result.exit_code == 0, result.output


CHECK_PAGES = sorted((DOCS / "checks").glob("*.md"))


@pytest.mark.parametrize("page", [page for page in CHECK_PAGES if _SQL.search(page.read_text())], ids=lambda p: p.stem)
def test_a_check_page_shows_the_sql_its_example_generates(page: Path) -> None:
    """The SQL on a check's page is the query koality generates for the page's example (its first check)."""
    text = page.read_text()
    config = Config.model_validate({**_FRAGMENT_DEFAULTS, **load_yaml(_YAML.search(text).group(1))})
    shown = _SQL.search(text).group(1)

    assert " ".join(shown.split()) == " ".join(format_sql(create_checks(config)[0].query).split())


_USES = re.compile(r"uses: ([\w./-]+)@(\S+)(?: # (\S+))?")


def test_the_github_actions_recipe_pins_its_actions_as_the_workflows_do() -> None:
    """The recipe pins each action by commit SHA, an action the workflows use at their SHA and version.

    Dependabot updates only the workflows' pins, so its pull request bumping such an action fails here until the
    recipe is updated alike (https://github.com/ottogroup/koality/issues/489). An action only the recipe uses is only
    checked to be pinned.
    """
    recipe = _USES.findall((DOCS / "recipes" / "github-actions.md").read_text())
    workflows: dict[str, set[tuple[str, str]]] = {}
    for path in sorted((DOCS.parent / ".github" / "workflows").glob("*.y*ml")):
        for action, ref, version in _USES.findall(path.read_text()):
            workflows.setdefault(action, set()).add((ref, version))

    assert recipe, "no `uses:` found in the recipe"
    for action, ref, version in recipe:
        assert re.fullmatch(r"[0-9a-f]{40}", ref), f"{action}@{ref}: pin it by commit SHA"
        assert re.fullmatch(r"v\d+\.\d+\.\d+", version), f"{action}@{ref}: no # vX.Y.Z comment"
        if action in workflows:
            assert workflows[action] == {(ref, version)}, (
                f"{action}: pin it in docs/recipes/github-actions.md as .github/workflows do"
            )


# A YAML block, also one indented in a list item
_INDENTED_YAML = re.compile(r"^( *)```ya?ml\n(.*?)^\1```", re.MULTILINE | re.DOTALL)


def test_the_github_actions_recipe_validates_pull_requests_without_secrets(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Its pull-request job validates a configuration with the variables its run job passes from secrets.

    https://github.com/ottogroup/koality/issues/884
    """
    recipe = (DOCS / "recipes" / "github-actions.md").read_text()
    blocks = [load_yaml(textwrap.dedent(body)) for _, body in _INDENTED_YAML.findall(recipe)]
    steps = [
        step
        for block in blocks
        if isinstance(block, dict) and "jobs" in block
        for job in block["jobs"].values()
        for step in job["steps"]
    ]
    secrets = [
        name
        for step in steps
        for name in re.findall(r"(\w+)=\$\{\{ secrets\.", step.get("env", {}).get("DATABASE_SETUP_VARIABLES", ""))
    ]
    (validate,) = [step["run"] for step in steps if "koality validate" in step.get("run", "")]
    setup = " ".join(f"SET VARIABLE v{i} = '${{{name}}}';" for i, name in enumerate(secrets))
    (tmp_path / "checks.yaml").write_text(
        f"name: recipe\ndatabase_setup: \"{setup}\"\ndatabase_accessor: ''\ncheck_bundles:\n"
        "  - {name: b, checks: [{check_type: CountCheck, table: t, check_column: '*', lower_threshold: 1}]}\n",
    )
    monkeypatch.delenv("DATABASE_SETUP_VARIABLES", raising=False)
    monkeypatch.chdir(tmp_path)

    assert secrets, "no secret variables in the recipe's run job"
    assert shlex.split(validate)[:2] == ["uvx", "koality"]
    result = CliRunner().invoke(cli, shlex.split(validate)[2:])
    assert result.exit_code == 0, result.output


def test_the_github_actions_recipe_restores_no_cache() -> None:
    """Its job holds the warehouse's credentials (https://github.com/ottogroup/koality/issues/497)."""
    recipe = (DOCS / "recipes" / "github-actions.md").read_text()

    assert "enable-cache: false" in recipe
    assert "actions/cache" not in recipe
