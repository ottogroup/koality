# Copyright (c) 2026 koality maintainers
"""Run, lint and type-check the Python code block examples in koality's docstrings.

An example with a renamed, removed or wrongly typed argument fails. ruff only formats docstring examples and ty doesn't
read docstrings, so the examples are written to files that both check like any other code. The `>>>` examples run as
doctests instead.
"""

import importlib
import inspect
import pkgutil
import re
import shutil
import subprocess
import sys
import textwrap
from collections import Counter
from pathlib import Path
from types import ModuleType

import pytest

import koality

pytestmark = pytest.mark.unit

PYPROJECT = Path(__file__).parents[2] / "pyproject.toml"

# The Markdown fences ruff formats as Python: ``` or ~~~ with no language or one of these
# (a backtick fence's line has no other backtick, else it starts an inline code span like ```` ```python ````)
_FENCE = re.compile(r"[ \t]*(`{3,}(?=[^`]*$)|~{3,})[ \t]*([^\s`]*)")
_PYTHON_LANGUAGES = {"", "python", "py", "python3", "py3"}


def _python_blocks(text: str) -> list[str]:
    """Return the dedented Python code blocks in `text`.

    A block ends at a fence of its character, at least as long, or at the end of `text` (Markdown's unclosed fence).
    """
    blocks: list[str] = []
    fence, is_python, lines = "", False, []
    for line in text.splitlines():
        if not fence:
            if match := _FENCE.match(line):
                fence, is_python, lines = match[1], match[2] in _PYTHON_LANGUAGES, []
        elif line.strip().startswith(fence) and set(line.strip()) == {fence[0]}:
            if is_python:
                blocks.append(textwrap.dedent("\n".join(lines)))
            fence = ""
        else:
            lines.append(line)
    if fence and is_python:
        blocks.append(textwrap.dedent("\n".join(lines)))
    return blocks


def _function(member: object) -> object:
    """Return the function behind a method, classmethod, staticmethod or property."""
    return getattr(member, "__func__", None) or getattr(member, "fget", None) or member


def _documented(module: ModuleType) -> list[tuple[str, object]]:
    """Return the module and the classes, functions, methods and properties it defines, with their qualified names."""
    found: list[tuple[str, object]] = [(module.__name__, module)]
    for name, obj in vars(module).items():
        if not (inspect.isclass(obj) or inspect.isfunction(obj)) or obj.__module__ != module.__name__:
            continue
        found.append((f"{module.__name__}.{name}", obj))
        if inspect.isclass(obj):
            found += [
                (f"{module.__name__}.{name}.{attribute}", _function(member))
                for attribute, member in vars(obj).items()
                if inspect.isfunction(_function(member)) and _function(member).__module__ == module.__name__
            ]
    return found


MODULES = [
    koality,
    *(importlib.import_module(info.name) for info in pkgutil.walk_packages(koality.__path__, f"{koality.__name__}.")),
]


def _examples() -> list[tuple[str, ModuleType, str]]:
    examples = []
    for module in MODULES:
        for name, obj in _documented(module):
            # Only the object's own docstring: getdoc would also return one inherited from a (third-party) base
            for number, block in enumerate(_python_blocks(inspect.cleandoc(obj.__doc__ or "")), start=1):
                examples.append((f"{name}[{number}]", module, block))
    return examples


EXAMPLES = _examples()


def test_examples_are_found() -> None:
    """The docstrings' examples are collected (guards against the pattern silently matching nothing)."""
    assert "koality.checks.NullRatioCheck[1]" in {name for name, _, _ in EXAMPLES}


def test_every_example_is_collected() -> None:
    """Every Python block in a module's source is collected, none in a docstring `_documented` doesn't reach."""
    in_source = Counter({module.__name__: len(_python_blocks(inspect.getsource(module))) for module in MODULES})
    assert Counter(module.__name__ for _, module, _ in EXAMPLES) == +in_source


@pytest.mark.parametrize(
    ("name", "code"),
    [(name, code) for name, _, code in EXAMPLES],
    ids=[name for name, _, _ in EXAMPLES],
)
def test_docstring_example_runs(name: str, code: str) -> None:
    """The example runs on its own, so it imports what it uses (readers can copy it as is)."""
    exec(compile(code, f"<example {name}>", "exec"), {})  # noqa: S102


@pytest.fixture(scope="module")
def example_files(tmp_path_factory: pytest.TempPathFactory) -> list[Path]:
    """Write each example to a file of its own, named after it."""
    # Without files, ruff and ty would check the whole project instead
    assert EXAMPLES, "no docstring examples found"
    directory = tmp_path_factory.mktemp("examples")
    files = []
    for number, (name, _, code) in enumerate(EXAMPLES):
        # The number keeps names apart that differ only in case (on a case-insensitive file system)
        path = directory / f"{re.sub(r'\W+', '_', name).strip('_')}_{number}.py"
        path.write_text(f"{code.rstrip()}\n")
        files.append(path)
    return files


def _tool(name: str) -> str:
    """Return the path of the environment's `name` executable; skip where it isn't installed (e.g. lowest deps CI)."""
    path = shutil.which(name, path=Path(sys.executable).parent)
    if path is None:
        pytest.skip(f"{name} isn't installed in this environment")
    return path


def test_examples_pass_ruff(example_files: list[Path]) -> None:
    """The examples pass the project's ruff rules, except those for a module (docstring, copyright, package).

    The files are passed by name: ruff skips a directory outside the configured `include` paths.
    """
    command = [_tool("ruff"), "check", "--config", str(PYPROJECT), "--extend-ignore", "CPY001,D100,INP001"]
    result = subprocess.run(  # noqa: S603
        [*command, *map(str, example_files)],
        capture_output=True,
        text=True,
        check=False,
        cwd=PYPROJECT.parent,
    )
    assert result.returncode == 0, result.stdout + result.stderr


def test_examples_pass_ty(example_files: list[Path]) -> None:
    """The examples type-check with ty, against this project's koality (run from its root, so ty reads its config)."""
    command = [_tool("ty"), "check", "--python", sys.prefix, "--error-on-warning"]
    result = subprocess.run(  # noqa: S603
        [*command, *map(str, example_files)],
        capture_output=True,
        text=True,
        check=False,
        cwd=PYPROJECT.parent,
    )
    assert result.returncode == 0, result.stdout + result.stderr
