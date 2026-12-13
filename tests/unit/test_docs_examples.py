# Copyright (c) 2026 koality maintainers
"""The docs' configurations are valid, check pages show their SQL, the Actions recipe pins as the workflows do."""

import re
from pathlib import Path

import pytest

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


def _configs() -> list[tuple[str, dict]]:
    """Return each YAML block in the docs that has check bundles, with the keys a fragment leaves out filled in."""
    configs = []
    for page in sorted(DOCS.rglob("*.md")):
        text = page.read_text()
        for match in _YAML.finditer(text):
            block = match.group(1)
            if _OVERVIEW in block.partition("\n")[0]:
                continue
            data = load_yaml(block)
            if isinstance(data, dict) and "check_bundles" in data:
                line = text[: match.start()].count("\n") + 1
                configs.append((f"{page.relative_to(DOCS)}:{line}", {**_FRAGMENT_DEFAULTS, **data}))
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


def test_the_github_actions_recipe_restores_no_cache() -> None:
    """Its job holds the warehouse's credentials (https://github.com/ottogroup/koality/issues/497)."""
    recipe = (DOCS / "recipes" / "github-actions.md").read_text()

    assert "enable-cache: false" in recipe
    assert "actions/cache" not in recipe
