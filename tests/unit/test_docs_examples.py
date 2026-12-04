# Copyright (c) 2026 koality maintainers
"""The configurations in the docs are valid, and each check page shows the SQL its example generates."""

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
