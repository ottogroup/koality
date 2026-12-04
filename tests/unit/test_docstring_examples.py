# Copyright (c) 2026 koality maintainers
"""Run the Python code block examples in koality's docstrings, so an example with a renamed or removed argument fails.

ruff only formats these examples and ty doesn't read docstrings; the `>>>` examples run as doctests instead.
"""

import importlib
import inspect
import pkgutil
import re
import textwrap
from collections import Counter
from types import ModuleType

import pytest

import koality

pytestmark = pytest.mark.unit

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


@pytest.mark.parametrize(("name", "module", "code"), EXAMPLES, ids=[name for name, _, _ in EXAMPLES])
def test_docstring_example_runs(name: str, module: ModuleType, code: str) -> None:
    """The example runs in the namespace of the module that documents it."""
    exec(compile(code, f"<example {name}>", "exec"), dict(vars(module)))  # noqa: S102
