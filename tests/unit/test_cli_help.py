# Copyright (c) 2026 koality maintainers
"""The commands' --help at a narrow terminal: example commands stay whole, and wrapped text has no inner gaps."""

import inspect
import re

import click
import pytest
from click.testing import CliRunner

from koality.cli import _Command, _format_help, cli

pytestmark = pytest.mark.unit

COMMANDS = sorted(cli.commands)


def _help(command: str, width: int = 60) -> str:
    result = CliRunner().invoke(cli, [command, "--help"], terminal_width=width)
    assert result.exit_code == 0, result.output
    return result.output


def _examples(command: str) -> list[str]:
    """Return the example commands under the "Usage examples:" heading of the command's docstring."""
    doc = inspect.getdoc(cli.commands[command].callback) or ""
    _, _, after = doc.partition("Usage examples:")
    examples = []
    for line in after.splitlines():
        if line.strip() and not line.startswith(" "):
            break  # the next heading, e.g. "Exit codes:"
        if line.strip():
            examples.append(line.strip())
    return examples


@pytest.mark.parametrize("command", COMMANDS)
def test_example_commands_are_not_wrapped(command: str) -> None:
    """Each example command is shown on one line, even when it's wider than the terminal, so it can be copied."""
    examples = _examples(command)
    output_lines = [line.strip() for line in _help(command).splitlines()]

    assert examples, f"{command} documents no usage examples"
    for example in examples:
        assert example in output_lines


@pytest.mark.parametrize("command", COMMANDS)
def test_option_examples_are_not_wrapped(command: str) -> None:
    """An option's "Example: ..." is shown on one line too, so it can be copied."""
    output_lines = [line.strip() for line in _help(command).splitlines()]
    for param in cli.commands[command].params:
        _, found, example = (getattr(param, "help", None) or "").partition("Example: ")
        if found:
            assert f"Example: {example.strip()}" in output_lines


@pytest.mark.parametrize("command", COMMANDS)
def test_wrapped_text_has_no_inner_gaps(command: str) -> None:
    """Indented paragraphs (e.g. exit codes) are re-wrapped without a continuation line's indentation inside them."""
    # Option rows align their help text in a column, so only the help text above "Options:" is checked
    text, _, _ = _help(command).partition("\nOptions:\n")
    for line in text.splitlines():
        assert not re.search(r"\S {3,}\S", line.strip()), line


def test_the_docstrings_stay_without_clicks_marker() -> None:
    """Only the help Click shows is prepared; the docstrings, which the API reference renders, are unchanged."""
    for command in COMMANDS:
        assert "\b" not in (cli.commands[command].callback.__doc__ or "")


def test_examples_directly_under_their_heading_are_kept() -> None:
    """Examples that follow their heading without a blank line are kept as written too."""
    help_text = _format_help("Run.\n\nUsage examples:\n    koality run --config_path checks.yaml -dsv A=b\n")

    assert "\b\n    koality run --config_path checks.yaml -dsv A=b" in help_text


@pytest.mark.parametrize(
    ("option", "settings", "extra"),
    [
        (click.Option(["-r"], required=True, help="Required. Example: -r a=b"), {}, "[required]"),
        (click.Option(["-d"], default="x", show_default=True, help="Default. Example: -d a=b"), {}, "[default: x]"),
        # Defaults shown for the whole command, and the range Click shows for a number range
        (click.Option(["-d"], default="x", help="Default. Example: -d a=b"), {"show_default": True}, "[default: x]"),
        (click.Option(["-n"], type=click.IntRange(1, 9), help="Number. Example: -n 3"), {}, "1<=x<=9"),
        # Brackets in a default, and an example ending in brackets, which isn't one of Click's extras
        (click.Option(["-d"], default="[x]", show_default=True, help="Default. Example: -d a=b"), {}, "[default: [x]]"),
        (click.Option(["-l"], help="List. Example: -l [a]"), {}, "List."),
    ],
)
def test_clicks_extras_dont_join_an_option_example(option: click.Option, settings: dict, extra: str) -> None:
    """Click's extras (e.g. [default: x]) go before the example, which stays on a line of its own.

    The option's own help isn't changed.
    """
    help_before = option.help
    command = _Command(name="c", params=[option], context_settings=settings)

    output = CliRunner().invoke(command, ["--help"], terminal_width=60).output
    lines = [line.strip() for line in output.splitlines()]

    example = (help_before or "").partition("Example: ")[2]
    assert f"Example: {example}" in lines
    assert extra in output.split("Example: ")[0]
    assert option.help == help_before


@pytest.mark.parametrize("command", COMMANDS)
def test_help_has_no_lines_of_only_spaces(command: str) -> None:
    """Click pads an empty line in the options list (e.g. before an option's example) with spaces, which go."""
    assert not [line for line in _help(command).splitlines() if line and not line.strip()]


def test_text_after_a_form_feed_stays_hidden() -> None:
    """Click hides a docstring's text after a form feed from --help, which stays so."""
    command = _Command(name="c", help="Run.\n\nUsage examples:\n\n    koality run\n\n\f\n:param a: internals\n")

    output = CliRunner().invoke(command, ["--help"]).output

    assert "koality run" in output
    assert "internals" not in output


def test_paragraphs_already_marked_are_kept() -> None:
    """A paragraph that already has Click's marker is kept as written, not joined into one line."""
    help_text = _format_help("Run.\n\n\b\n    a  b\n    c  d\n")

    assert "\b\n    a  b\n    c  d" in help_text


@pytest.mark.parametrize("command", ["install", "list"])
def test_extensions_subcommands_example_commands_are_not_wrapped(command: str) -> None:
    """The `koality extensions` subcommands' example commands are shown on one line too."""
    doc = inspect.getdoc(cli.commands["extensions"].commands[command].callback) or ""  # ty:ignore[unresolved-attribute]
    examples = [line.strip() for line in doc.partition("Usage examples:")[2].splitlines() if line.strip()]
    result = CliRunner().invoke(cli, ["extensions", command, "--help"], terminal_width=60)
    output_lines = [line.strip() for line in result.output.splitlines()]

    assert result.exit_code == 0, result.output
    assert examples
    for example in examples:
        assert example in output_lines
