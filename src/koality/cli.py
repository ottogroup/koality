# Copyright (c) 2026 koality maintainers
"""Command-line interface for Koality.

This module provides the CLI for running, validating, and inspecting
Koality data quality check configurations.

Example:
    ```console
    $ koality run --config_path checks.yaml
    $ koality validate --config_path checks.yaml
    $ koality explain --config_path checks.yaml
    $ koality setup --config_path checks.yaml
    $ koality extensions install bigquery@community httpfs
    $ koality print --config_path checks.yaml --format json
    ```

Commands:
    - run: Execute data quality checks from a configuration file.
    - validate: Validate a configuration file without executing checks (--connect: check tables and columns).
    - schema: Print the configuration's JSON Schema, for editors' completion and validation.
    - init: Generate a starter configuration, from a table's data or as a commented template.
    - explain: Show the resolved checks, their filters and thresholds, and the SQL a run executes.
    - setup: Install the DuckDB extensions a configuration declares, without executing checks.
    - extensions: Install DuckDB extensions by name (install) and list the installed ones (list), without a config.
    - print: Print the resolved configuration in various formats.

"""

import codecs
import contextlib
import copy
import datetime as dt
import inspect
import json
import logging
import math
import os
import re
import shlex
import signal
import sys
import threading
import uuid
from collections.abc import Callable, Iterable
from pathlib import Path
from types import UnionType
from typing import Annotated, Any, Literal, NoReturn, Union, cast, get_args, get_origin

import click
import duckdb
import yaml
from pydantic import ValidationError
from yaml.nodes import ScalarNode, SequenceNode

from koality.alerts import url_warnings
from koality.checks import validate_table_name
from koality.exceptions import DatabaseError, KoalityError
from koality.executor import (
    CHECK_MAP,
    CheckExecutor,
    Selection,
    _is_interruption,
    _log_path_problem,
    _write_run_error,
    create_checks,
    day_configs,
)
from koality.explain import explain as explain_config
from koality.explain import failed_plans, to_json, to_text
from koality.extensions import SETUP_INSTALL_HINT, ExtensionError, connect, interrupt_connections, load_extensions
from koality.init import (
    TEMPLATE,
    combine_configs,
    default_schema,
    matching_tables,
    propose_config,
    same_tables_once,
    stored_name,
)
from koality.models import (
    _BOOL,
    _CHECK_FIELDS,
    CHECK,
    SCHEMA_URL,
    VARIABLE_PATTERN,
    Config,
    DiagnosticsConfig,
    ExtensionConfig,
    OverwrittenFilterValue,
    _did_you_mean,
    _GlobalDefaults,
    _names,
    _YamlLoader,
    bundle_json_schema,
    config_json_schema,
    include_bundles,
    included_bundles_note,
    load_yaml,
    set_variables,
    yaml_list_of_scalars,
)
from koality.report import REPORT_FORMATS, ReportFormat, render
from koality.utils import (
    EscapingFormatter,
    escape_control,
    escaped_error,
    escaped_traceback,
    fixed_time_zone,
    mask_values,
    parse_date,
    sorted_values,
    substitute_variables,
    warning_of_created_databases,
)

DATABASE_SETUP_VARIABLES_ENV = "DATABASE_SETUP_VARIABLES"

# Exit codes of `koality run`
EXIT_OK = 0
EXIT_CHECKS_FAILED = 1
EXIT_ERROR = 2
# An alert with `required: true` couldn't be sent (https://github.com/ottogroup/koality/issues/869)
EXIT_ALERT_FAILED = 3
EXIT_INTERRUPTED = 130
# A run stopped by SIGTERM (128 + 15), e.g. by `docker stop`, a Kubernetes pod's termination or a task's timeout
EXIT_TERMINATED = 143

# Whether SIGTERM stopped the command (see `_stop_on_signals`)
_terminated = False


class RunError(click.ClickException):
    """A configuration, connection or execution error of a koality command; exits with 2."""

    exit_code = EXIT_ERROR


def _indented(line: str) -> bool:
    return line.startswith((" ", "\t"))


def _format_help(text: str) -> str:
    r"""Prepare a command's help so that Click shows its indented paragraphs properly.

    Click re-wraps help paragraphs to the terminal width. That splits a long example command (mid-word, so a copied
    command breaks), so the paragraphs under a heading ending in "example(s):" get Click's marker that keeps them as
    written (a line holding only "\b"). Other indented paragraphs (e.g. exit codes) are joined into one line first,
    as Click would keep a continuation line's indentation inside the text. The docstrings, which the API reference
    also renders, stay as they are.
    """
    # Click hides the text after a form feed from --help; it's kept as written
    text, form_feed, hidden = inspect.cleandoc(text).partition("\f")
    paragraphs, verbatim = [], False
    for paragraph in filter(None, (part.strip("\n") for part in text.split("\n\n"))):
        lines = paragraph.split("\n")
        if lines[0].strip() == "\b":  # Already marked to be kept as written
            paragraphs.append(paragraph)
            continue
        # A heading may be followed by its indented lines without a blank line in between
        split = next((index for index, line in enumerate(lines) if _indented(line)), len(lines))
        if not all(_indented(line) for line in lines[split:]):
            split = len(lines)  # Prose with an indented line inside: not a heading and its block
        heading, block = lines[:split], lines[split:]
        if heading:
            # A heading such as "Usage examples:" decides how its indented paragraphs are shown
            verbatim = heading[-1].rstrip().lower().endswith(("example:", "examples:"))
            paragraphs.append("\n".join(heading))
        if block and verbatim:
            paragraphs.append("\b\n" + "\n".join(block))
        elif block:
            indent = block[0][: len(block[0]) - len(block[0].lstrip())]
            paragraphs.append(indent + " ".join(line.strip() for line in block))
    return "\n\n".join(paragraphs) + (f"\n\n{form_feed}{hidden}" if form_feed else "")


def _keep_example(help_text: str, own_help: str) -> str:
    r"""Put an option's "Example: ..." into a paragraph of its own that Click keeps as written (marked with "\b").

    Click appends its extras (e.g. "[default: x]") to the option's own help, so they move before the example, which
    stays a command that can be copied.
    """
    extras = help_text[len(own_help) :] if own_help and help_text.startswith(own_help) else ""
    text, found, example = own_help.partition("Example: ") if extras else help_text.partition("Example: ")
    if not found or "\b" in help_text:
        return help_text
    return f"{text.rstrip()}{extras}\n\n\b\nExample: {example.strip()}"


class _HelpFormatter(click.HelpFormatter):
    """Click's help formatter, without the trailing spaces it writes when indenting an empty line of a list."""

    def write_dl(self, rows: Iterable[tuple[str, str]], col_max: int = 30, col_spacing: int = 2) -> None:
        """Write the definition list (e.g. the options), then strip trailing spaces from its lines."""
        start = len(self.buffer)
        super().write_dl(rows, col_max, col_spacing)
        written = "".join(self.buffer[start:])
        self.buffer[start:] = ["\n".join(line.rstrip() for line in written.split("\n"))]


class _Context(click.Context):
    formatter_class = _HelpFormatter


class _Command(click.Command):
    """A koality command, whose --help shows example commands as written (see `_format_help`, `_keep_example`)."""

    context_class = _Context

    def __init__(self, *args: Any, **kwargs: Any) -> None:  # noqa: ANN401
        """Create the command, preparing its help for Click's wrapping."""
        super().__init__(*args, **kwargs)
        if self.help:
            self.help = _format_help(self.help)

    def format_options(self, ctx: click.Context, formatter: click.HelpFormatter) -> None:
        """Write the options as Click does, with each option's example kept whole (see `_keep_example`).

        Done here rather than on the options' help, so it sees the extras Click adds for this context (e.g. defaults
        shown through `context_settings`) and doesn't change the options themselves.
        """
        rows = []
        for param in self.get_params(ctx):
            record = param.get_help_record(ctx)
            if record is not None and not isinstance(param, click.Argument):
                rows.append((record[0], _keep_example(record[1], getattr(param, "help", None) or "")))
        if rows:
            with formatter.section("Options"):
                formatter.write_dl(rows)


class _Group(click.Group):
    """A koality command group, whose commands are `_Command`s and groups `_Group`s, with its help as theirs."""

    command_class = _Command
    group_class = type

    def __init__(self, *args: Any, **kwargs: Any) -> None:  # noqa: ANN401
        """Create the group, preparing its help for Click's wrapping (see `_Command`)."""
        super().__init__(*args, **kwargs)
        if self.help:
            self.help = _format_help(self.help)

    def invoke(self, ctx: click.Context) -> Any:  # noqa: ANN401
        """Invoke the command; an interruption a command doesn't handle itself exits with 130, or 143 for SIGTERM.

        Not with Click's "Aborted!" and 1, which `koality run` exits with for failed checks.
        """
        try:
            return super().invoke(ctx)
        except KeyboardInterrupt:
            _exit_interrupted()


@click.group(cls=_Group)
@click.version_option(
    package_name="koality",
    message=f"koality %(version)s (DuckDB {duckdb.__version__})",
    help="Show koality's version and the DuckDB version it runs on, and exit.",
)
@click.pass_context
def cli(ctx: click.Context) -> None:
    """Koality - Data quality monitoring CLI.

    Koality provides commands to run, validate, and inspect data quality
    check configurations. Use --help on any command for more details.
    """
    # Here, not when koality is imported, which mustn't change an application's logging
    # (https://github.com/ottogroup/koality/issues/555)
    # Its handler escapes control characters, e.g. of a traceback quoting the data
    # (https://github.com/ottogroup/koality/issues/739)
    handler = logging.StreamHandler()
    handler.setFormatter(EscapingFormatter(logging.BASIC_FORMAT))
    logging.basicConfig(level=logging.INFO, handlers=[handler])
    _stop_on_signals(ctx)


def _stop_on_signals(ctx: click.Context) -> None:
    """Make SIGTERM stop the command as SIGINT does, until `ctx` closes; `_exit_interrupted` then exits with 143.

    SIGTERM is what stops a run in production (`docker stop`, a Kubernetes pod's termination, an orchestrator's
    timeout): raised as KeyboardInterrupt, the running query is interrupted and `log_path` says INTERRUPTED, instead
    of the process dying with an earlier run's log file (https://github.com/ottogroup/koality/issues/563). Both signals
    also interrupt the connections' queries, as DuckDB may lose the KeyboardInterrupt. Not a signal that is ignored
    (e.g. SIGINT of a background job), and only in the main thread, the only one Python lets handle signals.
    """
    global _terminated  # noqa: PLW0603
    _terminated = False
    if threading.current_thread() is not threading.main_thread():
        return

    def stop(signum: int, _frame: object) -> None:
        global _terminated  # noqa: PLW0603
        _terminated = signum == signal.SIGTERM
        interrupt_connections()
        raise KeyboardInterrupt

    for signum, default in ((signal.SIGTERM, signal.SIG_DFL), (signal.SIGINT, signal.default_int_handler)):
        previous = signal.getsignal(signum)
        if previous != default:
            continue
        signal.signal(signum, stop)
        ctx.call_on_close(lambda signum=signum, previous=previous: signal.signal(signum, previous))


#: Lets a configuration include files outside its directory (https://github.com/ottogroup/koality/issues/777)
_include_outside_option = click.option(
    "--include-outside",
    is_flag=True,
    default=False,
    help="Read included files outside the configuration's directory too (an absolute path, .. or a symlink out of "
    "it). Only for a configuration you trust: by default, include reads only the configuration's own tree.",
)


def _variable_option(function: Callable[..., Any]) -> Callable[..., Any]:
    """Add --var, which sets a variable of the configuration's `variables` (https://github.com/ottogroup/koality/issues/628)."""
    return click.option(
        "--var",
        "config_variables",
        multiple=True,
        help="Set a variable of the configuration's `variables`, replacing its default. Format: NAME=value. Its "
        "${NAME} placeholders in tables, accessors, result_table, keys_table, log_path, a check's SQL, filter values "
        "and database_setup take the value, which isn't secret (printed and written as substituted). Can be used "
        "multiple times. Example: --var SCHEMA=analytics",
    )(function)


def _selection_options(verb: str) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """Return the options that select checks (`executor.Selection`): --bundle, --check-type, --tag, --exclude-tag."""
    options = [
        click.option(
            "--bundle",
            "bundles",
            multiple=True,
            help=f"Only {verb} the checks of this bundle. Can be used multiple times.",
        ),
        click.option(
            "--check-type",
            "check_types",
            multiple=True,
            type=click.Choice(sorted(CHECK_MAP)),
            help=f"Only {verb} checks of this type. Can be used multiple times.",
        ),
        click.option(
            "--tag",
            "tags",
            multiple=True,
            help=f"Only {verb} checks with this tag (a check's `tags`). Can be used multiple times: any of them.",
        ),
        click.option(
            "--exclude-tag",
            "exclude_tags",
            multiple=True,
            help=f"Don't {verb} checks with this tag. Can be used multiple times.",
        ),
    ]

    def decorate(function: Callable[..., Any]) -> Callable[..., Any]:
        for option in reversed(options):
            function = option(function)
        return function

    return decorate


@cli.command()
@click.option(
    "--config_path",
    required=True,
    type=click.Path(exists=True, dir_okay=False),
    help="Path to the YAML configuration file.",
)
@click.option(
    "--overwrites",
    "-o",
    multiple=True,
    help="Override filter values in defaults. Format: filter_name=value. "
    "Overwrites propagate to all checks. Can be used multiple times. "
    "Also the configuration's name, database_setup, database_accessor, extension_directory and time_zone. "
    "Example: -o partition_date=2023-01-01 -o shop_id=SHOP02",
)
@click.option(
    "--database_setup_variable",
    "-dsv",
    multiple=True,
    help="Set variables for database_setup substitution. Format: VAR_NAME=value. "
    "Variables are substituted in database_setup using ${VAR_NAME} syntax. "
    "Can be used multiple times. Also reads from DATABASE_SETUP_VARIABLES env var "
    "(format: VAR1=value1,VAR2=value2). CLI options override env vars. "
    "Example: -dsv PROJECT_ID=my-gcp-project",
)
@click.option(
    "--verbose",
    "-v",
    is_flag=True,
    default=None,
    help="Enable verbose output, printing each check's SQL query before execution.",
)
@click.option(
    "--exit-zero",
    is_flag=True,
    default=False,
    help="Exit with code 0 even if checks fail or error. Configuration, database setup and data loading errors "
    "still exit with 2, and an alert with required: true that couldn't be sent with 3.",
)
@click.option(
    "--format",
    "report_format",
    type=click.Choice(REPORT_FORMATS),
    help="Write a report of the results: json (for tools), junit (JUnit XML, for CI systems) or markdown (for "
    "people, e.g. $GITHUB_STEP_SUMMARY). To standard output, unless --output is given.",
)
@click.option(
    "--output",
    type=click.Path(dir_okay=False, path_type=Path),
    help="Write the --format report to this file (replaced if it exists) instead of standard output.",
)
@click.option(
    "--no-alerts",
    is_flag=True,
    default=False,
    help="Don't send the configuration's alerts, e.g. for a trial run.",
)
@click.option(
    "--progress/--no-progress",
    default=None,
    help="Show a progress bar of the checks on stderr, or not; by default only if stderr is a terminal.",
)
@_selection_options("run")
@click.option(
    "--from",
    "first_day",
    help="Run the checks once per day from this day to --to's, oldest first, with the date filter on that day, e.g. "
    "2024-01-01 or today-30 (see the description).",
)
@click.option("--to", "last_day", help="The last day of --from's range, e.g. 2024-01-31 or yesterday.")
@_include_outside_option
@_variable_option
def run(
    config_path: Path,
    overwrites: tuple[str, ...],
    database_setup_variable: tuple[str, ...],
    config_variables: tuple[str, ...],
    verbose: bool | None,  # noqa: FBT001
    exit_zero: bool,  # noqa: FBT001
    report_format: ReportFormat | None,
    output: Path | None,
    no_alerts: bool,  # noqa: FBT001
    progress: bool | None,  # noqa: FBT001
    bundles: tuple[str, ...],
    check_types: tuple[str, ...],
    tags: tuple[str, ...],
    exclude_tags: tuple[str, ...],
    first_day: str | None,
    last_day: str | None,
    include_outside: bool,  # noqa: FBT001
) -> None:
    """Run koality checks from a configuration file.

    Executes all data quality checks defined in the configuration file.
    Filter values can be overridden using --overwrites (-o) options.
    Overwrites are applied to defaults before validation, so they
    propagate to all checks automatically.

    Database setup variables can be provided using --database_setup_variable (-dsv)
    to substitute ${VAR_NAME} placeholders in the database_setup SQL. Variables
    can also be set via the DATABASE_SETUP_VARIABLES environment variable using
    comma-separated VAR=value pairs.

    --var NAME=value sets one of the configuration's `variables`, whose ${NAME} placeholders in tables, accessors,
    result_table, keys_table, log_path, a check's SQL and filter values (and database_setup) take its value, e.g. the
    schema of an environment. Unlike -dsv's, these values aren't secret: they're shown and written as substituted.

    Usage examples:

        koality run --config_path checks.yaml

        koality run --config_path checks.yaml --var SCHEMA=analytics

        koality run --config_path checks.yaml -o partition_date=2023-01-01

        koality run --config_path checks.yaml -dsv PROJECT_ID=my-gcp-project

        koality run --config_path checks.yaml -dsv PROJECT_ID=prod -dsv DATASET=analytics

        DATABASE_SETUP_VARIABLES="PROJECT_ID=my-project,DATASET=prod" koality run --config_path checks.yaml

        koality run --config_path checks.yaml --format junit --output koality.xml

        koality run --config_path checks.yaml --format markdown >> "$GITHUB_STEP_SUMMARY"

        koality run --config_path checks.yaml --no-alerts

        koality run --config_path checks.yaml --bundle orders --check-type FreshnessCheck

        koality run --config_path checks.yaml --tag nightly

        koality run --config_path checks.yaml --from 2024-01-01 --to 2024-01-31 --no-alerts

    --bundle, --check-type, --tag and --exclude-tag select the checks to run (each option: any of its values; all of
    the options: a check has to match each): only those are fetched for, run, written to result_table, reported and
    alerted. A bundle, check type or tag the configuration doesn't have, or a selection without checks, is an error.

    --from and --to run the checks once per day of a range (e.g. a backfill, or to fill adaptive_thresholds' history),
    oldest first, in one call: one database_setup, one report, one alert and one log_path block of all days, and the
    exit code of the worst day. Each day moves the run by the days between it and the checks' date filter (which all
    selected checks need, on one day): the date filters' values move to it, and relative dates (e.g. today-7) by as
    many days. A day's results are written to result_table before the next day's checks run, so that their
    adaptive_thresholds read them. A day that stops with an error stops the run (exit code 2): the earlier days'
    results are written, and the report, the alerts and log_path have them.

    The configuration's alerts (defaults.alerts) are sent after the checks ran and their results were written,
    unless --no-alerts is given.

    A report (--format) has every check's result, value, thresholds and, for a failed check, its message and
    diagnostics. It's written after the checks ran, also when they failed, or when the run stopped with an error or
    was interrupted after them: before their results were written, it says so; while the alerts were sent, after
    them, it's that of a run that went through. Not if the run stopped before (exit code 2 from the configuration,
    database setup or data loading), and then a file at --output from an earlier run is removed.

    Exit codes:

        0: All checks passed (monitor-only checks and warnings don't fail because of their thresholds).

        1: At least one check failed, or its data is missing.

        2: At least one check errored, the configuration or database setup is invalid, or a table is missing.

        3: An alert with `required: true` couldn't be sent, also with --exit-zero (not over 2).

        130: The run was interrupted (Ctrl-C, SIGINT).

        143: The run was stopped by SIGTERM (e.g. docker stop, a Kubernetes pod's termination).

    """
    if output is not None and report_format is None:
        msg = "--output needs --format: the report's format (json, junit or markdown)"
        raise click.UsageError(msg)
    days = _days(first_day, last_day)
    _remove_earlier_report(output, config_path)
    # Error messages may repeat database_setup (e.g. a DuckDB syntax error), so variable values are masked
    variables: dict[str, str] = {}
    try:
        variables = _get_variables_with_env(database_setup_variable)
        config = _read_config(
            config_path,
            overwrites,
            variables,
            config_variables,
            database_setup_variable,
            include_outside=include_outside,
        )
        # Relative days (e.g. today-30) of the config's time zone (https://github.com/ottogroup/koality/issues/687)
        days = _days(first_day, last_day, config.time_zone)
        selection = Selection(bundles, check_types, tags, exclude_tags)
        _check_run(config, selection, days)
        check_executor = CheckExecutor(
            config=config,
            selection=selection,
            verbose=verbose,
            send_alerts=not no_alerts,
            masked_values=variables.values(),
            progress=progress,
        )
        # Closed after the run, also when it stopped: its connection and the files its database_setup attached, which a
        # caller running koality in its own process (e.g. CliRunner) may attach again
        # (https://github.com/ottogroup/koality/issues/736)
        with check_executor:
            _run_and_report(check_executor, report_format, output, days)
    except click.UsageError:
        raise
    except click.ClickException as e:
        raise RunError(_mask_variables(e.format_message(), variables)) from e
    except (ValidationError, yaml.YAMLError, KoalityError, duckdb.Error) as e:
        # DuckDB's interruption, also as loading data wraps it, as the log_path file says it
        if _is_interruption(e):
            _exit_interrupted()
        raise RunError(_mask_variables(_with_causes(e), variables)) from e
    except Exception as e:
        # DuckDB turns SIGINT during a query into RuntimeError("Query interrupted") instead of KeyboardInterrupt
        if isinstance(e, RuntimeError) and str(e) == "Query interrupted":
            _exit_interrupted()
        # Keep the traceback, but don't exit with 1, which means "checks failed"
        click.echo(_mask_variables(escaped_traceback(e), variables), err=True)
        raise SystemExit(EXIT_ERROR) from e
    except KeyboardInterrupt:
        _exit_interrupted()

    exit_code = _exit_code(check_executor, exit_zero=exit_zero)
    if exit_code != EXIT_OK:
        raise SystemExit(exit_code)


def _check_run(config: Config, selection: Selection, days: list[dt.date]) -> None:
    """Raise KoalityError if `selection` names what `config` doesn't have or selects no check, or `days` don't fit.

    Before database_setup runs, so a mistyped --bundle doesn't wait for (or change) the database; `log_path` says the
    run failed, so that an earlier run's file doesn't read as this run's.
    """
    try:
        selection.check(config)
        if days and _checks_can_be_created(config):
            day_configs(config, days, selection)
    except KoalityError as e:
        if config.defaults.log_path:
            _write_run_error(config, config.defaults.log_path, e)
        raise


def _checks_can_be_created(config: Config) -> bool:
    """Return whether `config`'s checks can be created; if not, the run reports it, alerting it as any run's error."""
    try:
        create_checks(config)
    except KoalityError:
        return False
    return True


def _days(first_day: str | None, last_day: str | None, time_zone: str | None = None) -> list[dt.date]:
    """Return the days from `first_day` to `last_day` (--from, --to; relative ones in `time_zone`), none without."""
    if first_day is None and last_day is None:
        return []
    if first_day is None or last_day is None:
        msg = "--from and --to go together: the first and the last day of the range"
        raise click.UsageError(msg)
    try:
        with fixed_time_zone(time_zone):
            first, last = (dt.date.fromisoformat(parse_date(day)) for day in (first_day, last_day))
    except ValueError as e:
        msg = f"--from and --to take a date, e.g. 2024-01-31 or yesterday-7: {e}"
        raise click.UsageError(msg) from None
    if first > last:
        msg = f"--from ({first}) is after --to ({last})"
        raise click.UsageError(msg)
    return [first + dt.timedelta(days=offset) for offset in range((last - first).days + 1)]


def _remove_earlier_report(output: Path | None, config_path: Path | str) -> None:
    """Remove the file at `output`, so that an earlier run's report doesn't pass for this run's.

    A run that stops before its checks writes no report (https://github.com/ottogroup/koality/issues/442). A file that
    can't be removed is kept, and replaced if the run writes its report.
    """
    if output is None:
        return
    # Only a regular file: not e.g. /dev/stdout, /dev/null or a named pipe, nor what a link points to, nor the config
    # (also by another spelling, e.g. in another case on macOS); is_file() raises e.g. a PermissionError before 3.14
    with contextlib.suppress(OSError):
        if output.is_file() and not output.is_symlink() and not _same_file(output, config_path):
            output.unlink()


def _same_file(path: Path, other: Path | str) -> bool:
    try:
        return path.samefile(other)
    except OSError:
        return False


def _run_and_report(
    check_executor: CheckExecutor,
    report_format: ReportFormat | None,
    output: Path | None,
    days: list[dt.date],
) -> None:
    """Run the checks, of `days` if any, then write the report if `report_format` is given."""
    executor_log = logging.getLogger("koality.executor")
    level = executor_log.level
    if check_executor.verbose:
        # It logs its queries at DEBUG level (https://github.com/ottogroup/koality/issues/555)
        executor_log.setLevel(logging.DEBUG)
    try:
        # Without days as before, e.g. for a subclass's run() without them
        check_executor.run(days) if days else check_executor.run()
    except (Exception, KeyboardInterrupt):
        # The checks (or some days') ran, but the run stopped after them, e.g. persisting their results failed or an
        # alert was interrupted: still report them (https://github.com/ottogroup/koality/issues/647)
        if report_format is not None and check_executor.result_dicts:
            with contextlib.suppress(Exception):
                _write_report(check_executor, report_format, output)
        raise
    finally:
        executor_log.setLevel(level)
    if report_format is not None:
        _write_report(check_executor, report_format, output)


def _says_its_cause(error: BaseException) -> bool:
    """Return whether `error`'s message already is or ends with its cause's, e.g. a DatabaseSetupError's."""
    return str(error) == str(error.__cause__) or str(error).endswith(f": {error.__cause__}")


def _with_causes(error: BaseException) -> str:
    """Return `error`'s message with its cause's, and theirs while a cause is a KoalityError with one too.

    E.g. a backend's DatabaseError, with DuckDB's error as its cause, that the run wraps as "Failed to load data for
    table ..." (https://github.com/ottogroup/koality/issues/595). An ExtensionError's message already repeats its cause.
    """
    text = _error_text(error)
    top = error
    seen = {id(error)}
    while isinstance(error, KoalityError) and error.__cause__ and not isinstance(error, ExtensionError):
        error = error.__cause__
        if id(error) in seen:
            break
        seen.add(id(error))
        # Not a cause the message already ends with, e.g. that of the error naming a check's bundle, which ends with
        # the check's own error (https://github.com/ottogroup/koality/issues/639), or is, e.g. a DatabaseSetupError's
        if text != _error_text(error) and not text.endswith(f": {_error_text(error)}"):
            text += f": {_error_text(error)}"
    # E.g. the attached databases of a missing table's (https://github.com/ottogroup/koality/issues/659)
    return "\n".join([text, *getattr(top, "__notes__", [])])


def _error_text(error: BaseException) -> str:
    """Return `error`'s text with its control characters escaped, as it may quote the data's values.

    A configuration's validation or YAML error as it is, whose lines are pydantic's or PyYAML's, and an extension's,
    which escapes DuckDB's (https://github.com/ottogroup/koality/issues/739).
    """
    own = ValidationError | yaml.YAMLError | ExtensionError
    return str(error) if isinstance(error, own) else escaped_error(error)


def _echo_warnings(config: Config) -> None:
    """Write what's valid but likely not meant in `config` (`Config.warnings`) to standard error."""
    for warning in config.warnings():
        # It names e.g. a bundle of a configuration that may be someone else's
        click.echo(f"Warning: {escape_control(warning)}", err=True)


def _write_report(check_executor: CheckExecutor, report_format: ReportFormat, output: Path | None) -> None:
    """Write the run's report to `output`, or to standard output."""
    text = render(check_executor, report_format)
    if output is None:
        # As UTF-8 bytes: a redirected standard output may be e.g. cp1252 (Windows), which has no ✅
        click.echo(text.encode("utf-8"), nl=False)
        return
    try:
        output.write_text(text, encoding="utf-8")
    except OSError as e:
        msg = f"Could not write the report to '{output}': {e}"
        raise RunError(msg) from e


def _mask_variables(text: str, variables: dict[str, str]) -> str:
    """Replace database_setup variable values in `text` with *** (`mask_values`)."""
    return mask_values(text, variables.values())


def _exit_interrupted() -> NoReturn:
    """Exit with the conventional code for SIGINT, or SIGTERM's; Click's default (1) would read as "checks failed"."""
    click.echo("Terminated." if _terminated else "Interrupted.", err=True)
    raise SystemExit(EXIT_TERMINATED if _terminated else EXIT_INTERRUPTED) from None


def _exit_code(check_executor: CheckExecutor, *, exit_zero: bool = False) -> int:
    """Return the exit code for the executed checks: errors over a required alert not sent over failures.

    With `exit_zero`, only a required alert not sent counts (https://github.com/ottogroup/koality/issues/869).
    """
    if check_executor.check_errored and not exit_zero:
        return EXIT_ERROR
    if check_executor.alert_failed:
        return EXIT_ALERT_FAILED
    if check_executor.check_failed and not exit_zero:
        return EXIT_CHECKS_FAILED
    return EXIT_OK


def _parse_overwrites(overwrites: tuple[str, ...]) -> list[tuple[str, str]]:
    """Parse overwrite arguments into a list of (path, value) tuples.

    Args:
        overwrites: Tuple of "path=value" strings.

    Returns:
        List of (path, value) tuples preserving order.

    Raises:
        click.BadParameter: If an overwrite is not in path=value format.

    """
    result = []
    for overwrite in overwrites:
        if "=" not in overwrite:
            msg = f"Invalid overwrite format: '{overwrite}'. Expected format: path=value"
            raise click.BadParameter(msg)
        path, value = overwrite.split("=", 1)
        result.append((path.strip(), value.strip()))
    return result


def _parse_variables(variables: tuple[str, ...] | list[str]) -> dict[str, str]:
    """Parse variable arguments into a dict.

    Args:
        variables: Tuple or list of "VAR_NAME=value" strings.

    Returns:
        Dict of variable name -> value mappings.

    Raises:
        click.BadParameter: If a variable is not in VAR_NAME=value format.

    """
    result = {}
    for var in variables:
        if "=" not in var:
            # Not repeated: it may be a secret given without its name, as in DATABASE_SETUP_VARIABLES
            msg = "Invalid variable format: one has no '='. Expected format: VAR_NAME=value"
            raise click.BadParameter(msg)
        name, value = var.split("=", 1)
        result[name.strip()] = value.strip()
    return result


def _parse_env_variables(env_value: str) -> dict[str, str]:
    """Parse DATABASE_SETUP_VARIABLES environment variable.

    Args:
        env_value: Comma-separated "VAR_NAME=value" pairs.

    Returns:
        Dict of variable name -> value mappings.

    Raises:
        click.ClickException: If a variable is not in VAR_NAME=value format.

    """
    if not env_value.strip():
        return {}

    result = {}
    for var in env_value.split(","):
        var_stripped = var.strip()
        if not var_stripped:
            continue
        if "=" not in var_stripped:
            # The entry isn't echoed: it may be part of a value that contains a comma, e.g. a token
            msg = (
                f"Invalid variable format in {DATABASE_SETUP_VARIABLES_ENV}: an entry has no '='. "
                f"Expected format: VAR1=value1,VAR2=value2 (values can't contain commas)"
            )
            raise click.ClickException(msg)
        name, value = var_stripped.split("=", 1)
        result[name.strip()] = value.strip()
    return result


def _get_variables_with_env(cli_variables: tuple[str, ...]) -> dict[str, str]:
    """Get variables from both environment and CLI, with CLI taking precedence.

    Args:
        cli_variables: Tuple of "VAR_NAME=value" strings from CLI.

    Returns:
        Dict of variable name -> value mappings, with CLI overriding env vars.

    """
    # Start with environment variables
    env_value = os.environ.get(DATABASE_SETUP_VARIABLES_ENV, "")
    variables = _parse_env_variables(env_value)

    # CLI variables override environment variables
    cli_vars = _parse_variables(cli_variables)
    variables.update(cli_vars)

    return variables


def _apply_overwrites_to_dict(config_dict: dict[str, Any], overwrites: list[tuple[str, str]]) -> None:
    """Apply overwrite values to the raw config dict before validation.

    Supports flexible path-based overwrites:
    - Simple field: identifier_format=filter_name -> defaults.identifier_format
    - Filter value: filters.partition_date=2023-01-01 -> defaults.filters.partition_date.value
    - Explicit defaults: defaults.identifier_format=column_name -> defaults.identifier_format
    - Bundle default: check_bundles.bundle_name.monitor_only=true -> bundle.defaults.monitor_only
    - Bundle filter: check_bundles.bundle_name.filters.date=x (or check_bundles.bundle_name.date=x) ->
      bundle.defaults.filters.date.value; of a filter neither defaults have (or the bundle drops), each of the
      bundle's checks' filters.date.value
    - Check field: check_bundles.bundle_name.0.table=x -> bundle.checks[0].table
    - Check filter: check_bundles.bundle_name.0.filters.date=x -> bundle.checks[0].filters.date.value

    Args:
        config_dict: The raw configuration dictionary (parsed from YAML).
        overwrites: List of (path, value) tuples.

    """
    # Build a lookup for bundle names to their indices; what isn't a list of mappings is left for the config's
    # validation to report, rather than crashing here (https://github.com/ottogroup/koality/issues/342)
    bundles = config_dict.get("check_bundles")
    bundle_lookup = {}
    for idx, bundle in enumerate(bundles if isinstance(bundles, list) else []):
        bundle_name = bundle.get("name") if isinstance(bundle, dict) else None
        if isinstance(bundle_name, str) and bundle_name:
            bundle_lookup[bundle_name] = idx

    # By level, global ones first, then bundles', then checks' (in their order within a level): a bundle- or
    # check-level one into a mapping copies the mapping it inherits (`_inherit_mapping`), which a global one on it
    # given later would no longer reach (https://github.com/ottogroup/koality/issues/493)
    split = [(path.split("."), value) for path, value in overwrites]
    for parts, value in sorted(split, key=lambda overwrite: _overwrite_level(config_dict, overwrite[0], bundle_lookup)):
        _apply_single_overwrite(config_dict, parts, value, bundle_lookup)


def _overwrite_level(config_dict: dict[str, Any], parts: list[str], bundle_lookup: dict[str, int]) -> int:
    """Return the level an overwrite's path sets: 0 for the global defaults, 1 for a bundle's, 2 for a check."""
    if parts[0] != "check_bundles" or len(parts) < 2:  # noqa: PLR2004 - check_bundles.<bundle_name>
        return 0
    end = _bundle_end(config_dict, parts, bundle_lookup, ".".join(parts))
    return 2 if end is not None and parts[end:] and parts[end].isdecimal() else 1


def _apply_single_overwrite(  # noqa: C901 - a branch per level
    config_dict: dict[str, Any],
    parts: list[str],
    value: str,
    bundle_lookup: dict[str, int],
) -> None:
    """Apply a single overwrite to the config dict.

    Args:
        config_dict: The raw configuration dictionary.
        parts: Path components (e.g., ["filters", "partition_date"]).
        value: The value to set.
        bundle_lookup: Mapping of bundle names to their indices.

    """
    min_bundle_path_len = 2  # check_bundles.<bundle_name>
    path = ".".join(parts)

    # Handle explicit check_bundles prefix
    if parts[0] == "check_bundles" and len(parts) >= min_bundle_path_len:
        # The longest bundle name the path starts with, as a name may contain dots
        # (https://github.com/ottogroup/koality/issues/441)
        end = _bundle_end(config_dict, parts, bundle_lookup, path)
        if end is None:
            available = ", ".join(bundle_lookup.keys()) if bundle_lookup else "none"
            # The name as typed: up to a check's index or a field
            typed = next(
                (parts[1:i] for i in range(2, len(parts)) if parts[i].isdecimal() or parts[i] in _KNOWN_CHECK_FIELDS),
                parts[1:-1] or parts[1:],
            )
            msg = f"Bundle '{'.'.join(typed)}' not found. Available bundles: {available}"
            raise click.BadParameter(msg)

        bundle_name = ".".join(parts[1:end])
        _own_copy(config_dict, "check_bundles")
        bundle = _own_copy(config_dict["check_bundles"], bundle_lookup[bundle_name])
        remaining = parts[end:]

        # Check if next part is a check index
        if remaining and remaining[0].isdecimal():
            check_idx = int(remaining[0])
            if not isinstance(bundle.get("checks"), list):
                # Left for the config's validation to report
                return
            checks = _own_copy(bundle, "checks")
            num_checks = len(checks)
            if check_idx >= num_checks:
                msg = f"Check index {check_idx} out of range for bundle '{bundle_name}' (has {num_checks} checks)"
                raise click.BadParameter(msg)
            check = _own_copy(checks, check_idx)
            _inherit_mapping(check, remaining[1:], bundle, config_dict)
            _set_value_at_path(check, remaining[1:], value, is_check_level=True, path=path)
        elif not _set_bundle_filter(config_dict, bundle, remaining, value, path):
            # Bundle-level defaults
            if bundle.get("defaults") is None:
                bundle["defaults"] = {}
            defaults = _own_copy(bundle, "defaults")
            if (
                len(remaining) == 1
                and remaining[0] not in _KNOWN_CHECK_FIELDS
                and _defaults_filter(config_dict, "filters", remaining[0])
            ):
                # As its path, filters.<name>: the bundle's value of it
                # (https://github.com/ottogroup/koality/issues/805)
                remaining = ["filters", *remaining]
            # As for a check, from the global defaults (https://github.com/ottogroup/koality/issues/469)
            _inherit_mapping(defaults, remaining, config_dict)
            _set_value_at_path(defaults, remaining, value, is_check_level=False, path=path)
        return

    # Handle explicit defaults prefix (optional but supported)
    if parts[0] == "defaults":
        # Also an empty `defaults:` (https://github.com/ottogroup/koality/issues/550)
        if config_dict.get("defaults") is None:
            config_dict["defaults"] = {}
        _reject_unknown_name(config_dict, parts[1:], path)
        _set_value_at_path(_own_copy(config_dict, "defaults"), parts[1:], value, is_check_level=False, path=path)
        return

    name = parts[0]
    if (
        len(parts) == 1
        and name in _CONFIG_SETTINGS
        and not (_is_default_filter(config_dict, name) or _filter_paths(config_dict, name))
    ):
        # The configuration's own, e.g. the source database per environment
        # (https://github.com/ottogroup/koality/issues/700)
        config_dict[name] = value
        return

    # Default: apply to global defaults (implicit)
    if config_dict.get("defaults") is None:
        config_dict["defaults"] = {}
    _reject_unknown_name(config_dict, parts, path)
    _set_value_at_path(_own_copy(config_dict, "defaults"), parts, value, is_check_level=False, path=path)


def _own_copy(parent: Any, key: str | int) -> Any:  # noqa: ANN401 - a level of the raw config
    """Replace the mapping or list at `key` of `parent` by a copy of its own, and return it (another value as it is).

    Each level an overwrite goes into is copied so before it's set: a YAML alias (`*name`) or merge (`<<: *name`)
    shares it with other bundles or checks, which keep their value
    (https://github.com/ottogroup/koality/issues/797).
    """
    if isinstance(parent[key], dict | list):
        parent[key] = copy.copy(parent[key])
    return parent[key]


def _drops(level: object, name: str) -> bool:
    """Return whether the `drop_filters` of `level` (a bundle's defaults or a check) name the filter `name`."""
    dropped = _names(level.get("drop_filters")) if isinstance(level, dict) else None
    return isinstance(dropped, list) and name in dropped


def _set_bundle_filter(
    config_dict: dict[str, Any],
    bundle: dict[str, Any],
    parts: list[str],
    value: str,
    path: str,
) -> bool:
    """Set a filter only the bundle's checks have; return whether it did (else the bundle's defaults take `parts`).

    `parts` follow the bundle's name: a filter's name (`shop`), or its path (`filters.shop`, `filters.shop.column`).
    A filter neither the bundle's nor the global defaults have (or that the bundle drops), but some of the bundle's
    checks do: each of those checks gets the value, as `-o check_bundles.<bundle>.<index>.<name>` would set it. So
    does a check that takes a filter its bundle drops from the global defaults again (by a `drop_filters` of its own)
    (https://github.com/ottogroup/koality/issues/786, https://github.com/ottogroup/koality/issues/805).
    """
    if parts and parts[0] in ("filters", "filters_left", "filters_right") and len(parts) >= 2:  # noqa: PLR2004
        key, name, field = parts[0], parts[1], parts[2:]
    elif len(parts) == 1 and parts[0] not in _KNOWN_CHECK_FIELDS:
        key, name, field = "filters", parts[0], []
    else:
        return False
    global_filter = _defaults_filter(config_dict, key, name)
    # drop_filters is of `filters` alone
    dropped = key == "filters" and _drops(bundle.get("defaults"), name)
    if _defaults_filter(bundle, key, name) or (global_filter and not dropped):
        return False
    if not isinstance(bundle.get("checks"), list):
        return False
    checks = _own_copy(bundle, "checks")
    found = False
    for index, check in enumerate(checks):
        if not isinstance(check, dict):
            continue
        filters = check.get(key)
        takes_again = global_filter and "drop_filters" in check and not _drops(check, name)
        if not takes_again and not (isinstance(filters, dict) and name in filters):
            continue
        _set_value_at_path(_own_copy(checks, index), [key, name, *field], value, is_check_level=True, path=path)
        found = True
    return found


def _defaults_filter(level: dict[str, Any], key: str, name: str) -> bool:
    """Return whether the `defaults` of `level` (the config or a bundle) have the filter `name` in `key`."""
    defaults = level.get("defaults")
    filters = defaults.get(key) if isinstance(defaults, dict) else None
    return isinstance(filters, dict) and name in filters


# The configuration's settings -o sets (as text); not its defaults, bundles, extensions or included files
_CONFIG_SETTINGS = frozenset({"name", "database_setup", "database_accessor", "extension_directory", "time_zone"})


def _is_default_filter(config_dict: dict[str, Any], name: str) -> bool:
    """Return whether `name` is a filter of the global defaults, which `-o <name>=...` sets."""
    defaults = config_dict.get("defaults")
    filters = defaults.get("filters") if isinstance(defaults, dict) else None
    return isinstance(filters, dict) and name in filters


def _reject_unknown_name(config_dict: dict[str, Any], parts: list[str], path: str) -> None:
    """Raise BadParameter if `parts` name neither a filter of the global defaults nor a setting.

    Naming the closest name, rather than the defaults' "Unknown key(s)" (https://github.com/ottogroup/koality/issues/654).
    """
    defaults = config_dict.get("defaults")
    filters = defaults.get("filters", {}) if isinstance(defaults, dict) else None
    if not isinstance(filters, dict) or len(parts) != 1 or parts[0] in filters or parts[0] in _KNOWN_CHECK_FIELDS:
        # Left for the validation to report, resp. set
        return
    name = parts[0]
    if paths := _filter_paths(config_dict, name):
        msg = f"Can't set {path}: {name!r} is a filter of a bundle or check: set {' or '.join(paths)}"
        raise click.BadParameter(msg)
    if name in _CONFIG_SETTINGS:
        msg = f"Can't set {path}: {name} is the configuration's, not the defaults': set it with -o {name}=..."
        raise click.BadParameter(msg)
    if name in Config.model_fields:
        msg = (
            f"Can't set {path}: -o sets the defaults' settings and filters and the configuration's "
            f"{', '.join(sorted(_CONFIG_SETTINGS))}, not its {name}"
        )
        raise click.BadParameter(msg)
    names = [str(filter_name) for filter_name in filters]
    msg = (
        f"Can't set {path}: no filter or setting named {name!r} "
        f"(the defaults' filters: {', '.join(repr(filter_name) for filter_name in names) or 'none'})."
        f"{_did_you_mean(name, [*names, *_KNOWN_CHECK_FIELDS])}"
    )
    raise click.BadParameter(msg)


def _filter_paths(config_dict: dict[str, Any], name: str) -> list[str]:
    """Return the `-o` paths of the bundles' and checks' filters named `name`, e.g. check_bundles.b.0.shop."""
    paths = []
    bundles = config_dict.get("check_bundles")
    for bundle in bundles if isinstance(bundles, list) else []:
        if not isinstance(bundle, dict):
            continue
        defaults, checks = bundle.get("defaults"), bundle.get("checks")
        owners = [("", defaults), *((f".{index}", check) for index, check in enumerate(checks or []))]
        paths += [
            f"check_bundles.{bundle.get('name')}{where}.{name}"
            for where, owner in owners
            if isinstance(owner, dict) and isinstance(owner.get("filters"), dict) and name in owner["filters"]
        ]
    return paths


def _inherit_mapping(target: object, parts: list[str], *levels: dict[str, Any]) -> None:
    """Give `target` its own copy of the mapping it inherits that `parts` set a key of (e.g. diagnostics.sample_size).

    `target` is a check, inheriting from the `defaults` of its bundle and the config, or a bundle's defaults,
    inheriting from the config's (`levels`, the nearest first). The defaults merge such a mapping (e.g. filters_left,
    diagnostics) whole, not key by key: a check's or bundle's own one replaces it, so setting one of its keys there
    would drop the others.
    """
    if not isinstance(target, dict) or len(parts) < 2:  # noqa: PLR2004 - the mapping and its key
        return
    key = parts[0]
    if key not in _MAPPING_FIELDS or key == "filters" or key in target:
        return
    # The first level that sets it, also to something else (e.g. a bundle's `diagnostics: false`) than a mapping
    for level in levels:
        defaults = level.get("defaults")
        if isinstance(defaults, dict) and key in defaults:
            inherited = defaults[key]
            if isinstance(inherited, dict):
                target[key] = copy.deepcopy(inherited)
            elif key == "diagnostics" and _reads_as_false(inherited):
                # The shorthand of diagnostics turned off, which a mapping of its own would turn on again
                target[key] = {"enabled": False}
            return


def _reads_as_false(value: object) -> bool:
    """Return whether the config reads `value` as false, also as an overwrite leaves it (e.g. "false", "off", 0).

    https://github.com/ottogroup/koality/issues/516
    """
    try:
        return _BOOL.validate_python(value) is False
    except ValidationError:
        return False


def _bundle_end(config_dict: dict[str, Any], parts: list[str], bundle_lookup: dict[str, int], path: str) -> int | None:
    """Return where the bundle's name ends in `parts` (check_bundles.<name>...), as a name may contain dots.

    Of the bundle names the path starts with, the one followed by what it can set: a check's index or a field
    (https://github.com/ottogroup/koality/issues/441). Two such names (bundles v1 and v1.2: check_bundles.v1.2.x is
    v1's check 2 or v1.2's defaults) are an error.
    """
    ends = [end for end in range(len(parts), 1, -1) if ".".join(parts[1:end]) in bundle_lookup]

    def settable(end: int) -> bool:
        bundle = config_dict["check_bundles"][bundle_lookup[".".join(parts[1:end])]]
        remaining = parts[end:]
        if not remaining or not isinstance(bundle, dict):
            return False
        if remaining[0].isdecimal():
            # A check's index, followed by its field
            checks = bundle.get("checks")
            in_range = isinstance(checks, list) and int(remaining[0]) < len(checks)
            return in_range and len(remaining) > 1 and not remaining[1].isdecimal()
        # A field, followed by more parts only if it's a mapping; or the name of a filter of the bundle's defaults,
        # which sets its value
        if remaining[0] in _KNOWN_CHECK_FIELDS:
            return len(remaining) == 1 or remaining[0] in _MAPPING_FIELDS
        return len(remaining) == 1 and remaining[0] in _filter_names(bundle) | {
            name
            for check in (bundle.get("checks") if isinstance(bundle.get("checks"), list) else [])
            if isinstance(check, dict) and isinstance(check.get("filters"), dict)
            for name in check["filters"]
        }

    candidates = [end for end in ends if settable(end)]
    if len(candidates) > 1:
        names = " and ".join(repr(".".join(parts[1:end])) for end in candidates)
        msg = f"Can't set {path}: it can be read with the bundles {names}; rename one of them"
        raise click.BadParameter(msg)
    if candidates:
        return candidates[0]
    # None settable: the longest name that leaves something to set, which reports what's wrong with it
    return next((end for end in ends if end < len(parts)), ends[0] if ends else None)


def _filter_names(level: object) -> set[str]:
    """Return the names of the filters in `level`'s defaults."""
    defaults = level.get("defaults") if isinstance(level, dict) else None
    filters = defaults.get("filters") if isinstance(defaults, dict) else None
    return set(filters) if isinstance(filters, dict) else set()


def _set_value_at_path(
    target: dict[str, Any],
    parts: list[str],
    value: str,
    *,
    is_check_level: bool,
    path: str,
    of_model: bool = True,
) -> None:
    """Set a value at a path within a target dict.

    A target that isn't a mapping (e.g. `defaults: x`, a check written as text) is left as it is: the config's
    validation reports it.

    Args:
        target: The target dictionary (defaults or check).
        parts: Remaining path components.
        value: The value to set.
        is_check_level: Whether we're setting at check level (affects filter handling).
        path: The overwrite's whole path, for its error.
        of_model: Whether `target`'s keys are a model's fields, not e.g. the columns of a `cast` or a SchemaCheck's
            `expected`, which may be named like a list of names' field (e.g. `tags`).

    Raises:
        click.BadParameter: If the path names no field, leads into a value that isn't a mapping, or goes past a
            filter's field.

    """
    if not isinstance(target, dict):
        return
    if not parts:
        # E.g. -o check_bundles.orders.0=x, dropped without a word (https://github.com/ottogroup/koality/issues/344)
        msg = f"Can't set {path}: it names no field"
        raise click.BadParameter(msg)

    min_filter_path_len = 2

    # Handle explicit filters path (e.g., filters.partition_date or filters.partition_date.column), also a
    # MatchRateCheck's table filters (filters_left.shop)
    if parts[0] in ("filters", "filters_left", "filters_right") and len(parts) >= min_filter_path_len:
        if len(parts) > min_filter_path_len + 1:
            # It would set the field and drop the rest (https://github.com/ottogroup/koality/issues/344)
            msg = f"Can't set {path}: a filter's field ({'.'.join(parts[:3])}) has no parts"
            raise click.BadParameter(msg)
        filter_name = parts[1]
        # Determine which field to set (default to "value" if not specified)
        field_name = parts[2] if len(parts) > min_filter_path_len else "value"
        _set_filter_field(target, filter_name, field_name, value, key=parts[0])
        return

    if len(parts) == 1:
        _set_single_field(target, parts[0], value, is_check_level=is_check_level, of_model=of_model)
        return

    # Nested path - navigate/create intermediate dicts
    if parts[0] not in target:
        target[parts[0]] = {}
    if not isinstance(target[parts[0]], dict):
        # It was dropped without a word (https://github.com/ottogroup/koality/issues/344)
        # Its type, not its value: that may be a secret, e.g. an alert's URL
        msg = f"Can't set {path}: {parts[0]} is a {type(target[parts[0]]).__name__}, not a mapping"
        raise click.BadParameter(msg)
    # Inside a check's mapping (e.g. diagnostics), an unknown field isn't a filter's name
    # (https://github.com/ottogroup/koality/issues/438)
    _set_value_at_path(
        _own_copy(target, parts[0]),
        parts[1:],
        value,
        is_check_level=False,
        path=path,
        of_model=of_model and parts[0] in _MODEL_MAPPING_FIELDS,
    )


def _set_filter_field(
    target: dict[str, Any],
    filter_name: str,
    field_name: str,
    value: str,
    *,
    key: str = "filters",
) -> None:
    """Set a specific field on a filter within the target dict.

    Args:
        target: The target dictionary containing filters.
        filter_name: Name of the filter to update.
        field_name: Name of the field to set (e.g., "value", "column", "operator").
        value: The new value for the field.
        key: The target's filters: `filters`, or a MatchRateCheck's `filters_left` or `filters_right`.

    """
    if key not in target:
        target[key] = {}
    filters = _own_copy(target, key)
    if not isinstance(filters, dict):
        # Left for the config's validation to report
        return

    if field_name == "value":
        # Read as a list where the check's filter, merged from the defaults, takes one (`OverwrittenFilterValue`)
        value = OverwrittenFilterValue(value)
    if filter_name not in filters:
        # Filter doesn't exist - create it with the specified field
        # This handles cases where the filter is inherited from defaults
        # and we need to override it at check/bundle level
        filters[filter_name] = {field_name: value}
        return

    filter_config = _own_copy(filters, filter_name)
    if isinstance(filter_config, dict):
        filter_config[field_name] = value
    elif field_name == "value":
        # Shorthand filter - replace directly (only for value field)
        filters[filter_name] = value
    else:
        # Shorthand filter but trying to set non-value field - convert to dict
        filters[filter_name] = {"value": filter_config, field_name: value}


def _set_single_field(
    target: dict[str, Any],
    field_name: str,
    value: str,
    *,
    is_check_level: bool,
    of_model: bool = True,
) -> None:
    """Set a single field value, checking for filter name backward compatibility.

    Args:
        target: The target dictionary.
        field_name: Name of the field to set.
        value: The value to set.
        is_check_level: Whether we're setting at check level.
        of_model: Whether `target`'s keys are a model's fields (see `_set_value_at_path`).

    """
    # Check if this is a filter name (backward compatibility)
    filters = target.get("filters")
    if isinstance(filters, dict) and field_name in filters:
        _set_filter_field(target, field_name, "value", value)
    elif (
        is_check_level
        and field_name not in _KNOWN_CHECK_FIELDS
        # The check's own key, e.g. `sql` of a CustomSqlCheck whose check_type comes from the defaults
        and field_name not in target
        and field_name not in _FIELDS_BY_CHECK_TYPE.get(target.get("check_type"), frozenset())
    ):
        # At check level, assume unknown fields are filter names
        # (the filter is likely inherited from defaults)
        _set_filter_field(target, field_name, "value", value)
    else:
        # Direct field assignment (e.g., identifier_format, monitor_only, table)
        target[field_name] = _convert_value(field_name, value, of_model=of_model)
        if field_name == "result_table":
            # persist_results (e.g. in `koality print` output) is derived from result_table, so it must follow it
            target.pop("persist_results", None)


# Known fields that should be set directly, not treated as filters; run-level settings are included so that
# setting one on a check is reported as an unknown key rather than as a filter without a column
_KNOWN_CHECK_FIELDS = (
    _CHECK_FIELDS
    | frozenset(_GlobalDefaults.model_fields)
    | frozenset(_GlobalDefaults.model_computed_fields)
    # A check's own, never from the defaults
    | {"metric_name"}
)
# Fields whose value is a mapping, which a path may go into
_MAPPING_FIELDS = frozenset({"filters", "filters_left", "filters_right", "diagnostics", "adaptive_thresholds"})
# Those of a model's mapping (of its fields, not e.g. of a `cast`'s columns)
_MODEL_MAPPING_FIELDS = _MAPPING_FIELDS - {"filters", "filters_left", "filters_right"}
# Each check type's own fields, also those it doesn't take from the defaults (e.g. a CustomSqlCheck's `sql`)
_FIELDS_BY_CHECK_TYPE = {
    get_args(model.model_fields["check_type"].annotation)[0]: frozenset(model.model_fields)
    for model in get_args(CHECK.__value__)
}

# Fields typed as strings, which are not converted to numbers (e.g. date_info=2024 or identifier_placeholder=0)
_STRING_FIELDS = frozenset(
    name
    for model in (*get_args(CHECK.__value__), _GlobalDefaults)
    for name, field in model.model_fields.items()
    if field.annotation in (str, str | None)
)


def _is_text_list(annotation: object) -> bool:
    """Return whether a field's type (`annotation`) is a list of text, e.g. `list[str] | None` (of `tags`)."""
    for option in get_args(annotation) if get_origin(annotation) in (Union, UnionType) else (annotation,):
        if get_origin(option) is Annotated:
            option = get_args(option)[0]  # noqa: PLW2901
        if get_origin(option) is list:
            (item,) = get_args(option)
            if get_origin(item) is Annotated:
                item = get_args(item)[0]
            return item is str or (get_origin(item) is Literal and all(isinstance(arg, str) for arg in get_args(item)))
    return False


# Fields of names (e.g. tags, check_columns, drop_filters), which an overwrite gives separated by commas
# (https://github.com/ottogroup/koality/issues/636)
_LIST_FIELDS = frozenset(
    name
    for model in (*get_args(CHECK.__value__), _GlobalDefaults, DiagnosticsConfig)
    for name, field in model.model_fields.items()
    if _is_text_list(field.annotation)
)


def _list_of_names(value: str) -> list[str] | str:
    """Return the names of `value` separated by commas, or written as YAML's list (`["a", b]`), each as its text.

    E.g. a tag 2024; none for an empty value. A value in brackets that isn't YAML's list of names is returned as it
    is, for the validation to report.
    """
    if not ((text := value.strip()).startswith("[") and text.endswith("]")):
        # Text's names are a list of text
        return cast("list[str]", _names(value))
    listed = yaml_list_of_scalars(text)
    return value if listed is None else listed


def _convert_value(field_name: str, value: str, *, of_model: bool = True) -> str | int | float | list[str]:
    """Convert string value to appropriate type based on field name.

    Args:
        field_name: The name of the field being set.
        value: The string value to convert.
        of_model: Whether `field_name` is a model's field, not e.g. a column of a `cast` (see `_set_value_at_path`).

    Returns:
        Converted value (int, float, the list of a list of names' field, or the original string).

    """
    if of_model and field_name in _LIST_FIELDS:
        return _list_of_names(value)
    # Booleans (e.g. monitor_only=on) are left to the config's validation, which rejects a typo instead of taking it
    # for false (https://github.com/ottogroup/koality/issues/437)
    if field_name in _STRING_FIELDS:
        return value

    # Try numeric conversion; ASCII digits only, as int() rejects e.g. "²", which isdigit() accepts
    # (https://github.com/ottogroup/koality/issues/435)
    if value.isascii() and value.isdigit():
        return int(value)
    try:
        return float(value)
    except ValueError:
        pass

    return value


def _read_config(
    config_path: Path,
    overwrites: tuple[str, ...],
    variables: dict[str, str],
    config_variables: tuple[str, ...] = (),
    database_setup_variables: tuple[str, ...] = (),
    *,
    include_outside: bool = False,
) -> Config:
    """Return the config as `_load_config_with_overwrites` does, reporting what the other commands do as a RunError.

    That is a file it can't read or decode, or a value such as a YAML date that doesn't exist (2023-02-30)
    (https://github.com/ottogroup/koality/issues/435).
    """
    try:
        return _load_config_with_overwrites(
            config_path,
            overwrites,
            variables,
            config_variables=config_variables,
            database_setup_variables=database_setup_variables,
            include_outside=include_outside,
        )
    except (OSError, UnicodeDecodeError) as e:
        msg = f"Configuration '{config_path}' could not be read: {e}"
        raise RunError(msg) from e
    except (ValidationError, yaml.YAMLError) as e:
        # Naming the file, as the other commands do (https://github.com/ottogroup/koality/issues/661)
        msg = f"Configuration '{config_path}' is invalid:\n{e}"
        raise RunError(msg) from e
    except ValueError as e:
        msg = f"Configuration '{config_path}' is invalid: {e}"
        raise RunError(msg) from e


def _load_config_with_overwrites(
    config_path: Path,
    overwrites: tuple[str, ...],
    variables: dict[str, str] | None = None,
    *,
    substitute: bool = True,
    config_variables: tuple[str, ...] = (),
    database_setup_variables: tuple[str, ...] = (),
    include_outside: bool = False,
    require_variables: bool = True,
) -> Config:
    """Load and parse config file, applying overwrites before validation and variables after it.

    Args:
        config_path: Path to the YAML configuration file.
        overwrites: Tuple of "key=value" overwrite strings.
        variables: Dict of variable name -> value for ${VAR} substitution
            in database_setup.
        substitute: Whether to return database_setup with variables substituted. If False, undefined
            variables are still reported, but database_setup keeps its ${VAR} placeholders.
        config_variables: Tuple of "NAME=value" strings (--var) setting the configuration's `variables`, which the
            validation substitutes (https://github.com/ottogroup/koality/issues/628).
        database_setup_variables: The -dsv strings `variables` came from (with the environment's): a declared
            variable's name is an error there, and is removed from `variables` (see `_set_config_variables`).
        include_outside: Whether `include` may read files outside the configuration's directory (see
            `include_bundles`).
        require_variables: Whether an undefined variable of database_setup is an error. If False, database_setup is
            returned with its ${VAR} placeholders.

    Returns:
        Parsed and validated Config object with overwrites and variables applied.

    """
    config_dict = load_yaml(Path(config_path).read_text(encoding="utf-8"), config_path) or {}
    if not isinstance(config_dict, dict):
        msg = f"Configuration '{config_path}' must be a mapping, got {type(config_dict).__name__}."
        raise click.ClickException(msg)

    # Before the overwrites, which reach the included bundles as the others (https://github.com/ottogroup/koality/issues/541)
    try:
        sources = include_bundles(config_dict, config_path, include_outside=include_outside)
    except ValueError as e:
        msg = f"Configuration '{config_path}' is invalid: {e}"
        raise click.ClickException(msg) from e

    if overwrites:
        overwrite_dict = _parse_overwrites(overwrites)
        declared = config_dict.get("variables")
        declared = declared if isinstance(declared, dict) else {}
        if any(key.startswith("variables.") and key.partition(".")[2] in declared for key, _ in overwrite_dict):
            msg = "-o can't set a variable of `variables`: set it with --var NAME=value"
            raise click.ClickException(msg)
        _apply_overwrites_to_dict(config_dict, overwrite_dict)
    if variables is None:
        variables = {}
    _set_config_variables(config_dict, _parse_variables(config_variables), variables, database_setup_variables)

    # database_setup's secret variables are substituted after validation, so validation errors never contain their
    # values (the configuration's `variables` aren't secret: the validation substitutes them)
    try:
        config = Config.model_validate(config_dict)
    except ValidationError as e:
        if note := included_bundles_note(e, config_dict, sources):
            msg = f"Configuration '{config_path}' is invalid:\n{e}\n{note}"
            raise click.ClickException(msg) from e
        raise
    if not require_variables:
        return config
    try:
        database_setup = substitute_variables(config.database_setup, variables or {})
    except ValueError as e:
        raise click.ClickException(str(e)) from None
    return config.model_copy(update={"database_setup": database_setup}) if substitute else config


def _set_config_variables(
    config_dict: dict[str, Any],
    values: dict[str, str],
    secrets: dict[str, str],
    given_secrets: tuple[str, ...],
) -> None:
    """Set the configuration's `variables` to `values` (--var), which it must declare, before validation.

    `secrets` are database_setup's variables (-dsv, `given_secrets`, and DATABASE_SETUP_VARIABLES): one of a declared
    name is left out of them (removed), which the environment variable may set for other configurations, but not
    masked: the declared variable's value is used, which isn't secret.

    Raises:
        click.ClickException: If the configuration doesn't declare a variable of `values`, or -dsv sets a declared one,
            whose value would be printed and written.

    """
    try:
        set_variables(config_dict, values)
    except ValueError as e:
        msg = f"--var: {e}"
        raise click.ClickException(msg) from e
    declared = config_dict.get("variables")
    if not isinstance(declared, dict):
        return
    if both := [name for name in _parse_variables(given_secrets) if name in declared]:
        msg = (
            f"{both[0]} is one of the configuration's `variables`, which aren't secret (they're printed and written as "
            f"substituted): set it with --var {both[0]}=<value>, not -dsv"
        )
        raise click.ClickException(msg)
    if ignored := [name for name in declared if name in secrets]:
        click.echo(
            f"Warning: {DATABASE_SETUP_VARIABLES_ENV} sets {', '.join(ignored)}, which the configuration declares "
            "under `variables`: its value there isn't used; set it with --var NAME=value",
            err=True,
        )
    for name in ignored:
        del secrets[name]


def _undefined_variables(database_setup: str, variables: dict[str, str]) -> list[str]:
    """Return the names of database_setup's ${VAR} placeholders that `variables` don't define, each once.

    >>> _undefined_variables("SET a='${A}'; SET b='${B}'; SET c='${A}'", {"B": "x"})
    ['A']
    """
    return list(dict.fromkeys(name for name in VARIABLE_PATTERN.findall(database_setup) if name not in variables))


def _warn_of_undefined_variables(database_setup: str, variables: dict[str, str], needed_by: str) -> None:
    """Warn of database_setup's ${VAR} placeholders that `variables` don't define, which `needed_by` needs."""
    if undefined := _undefined_variables(database_setup, variables):
        names = ", ".join(f"${{{name}}}" for name in undefined)
        isnt, it = ("isn't", "it") if len(undefined) == 1 else ("aren't", "them")
        click.echo(
            f"Warning: database_setup's {names} {isnt} given (-dsv or DATABASE_SETUP_VARIABLES): "
            f"{needed_by} need {it}.",
            err=True,
        )


@cli.command()
@click.option(
    "--config_path",
    required=True,
    type=click.Path(exists=True, dir_okay=False),
    help="Path to the YAML configuration file.",
)
@click.option(
    "--overwrites",
    "-o",
    multiple=True,
    help="Override filter values in defaults, as for `koality run`. Format: filter_name=value. "
    "Can be used multiple times. Example: -o partition_date=2023-01-01 -o shop_id=SHOP02",
)
@click.option(
    "--database_setup_variable",
    "-dsv",
    multiple=True,
    help="Set variables for database_setup substitution, as for `koality run`. Format: VAR_NAME=value. "
    "Can be used multiple times. Also reads from DATABASE_SETUP_VARIABLES env var "
    "(format: VAR1=value1,VAR2=value2). CLI options override env vars.",
)
@click.option(
    "--connect",
    "connect_database",
    is_flag=True,
    default=False,
    help="Also run database_setup and bind the queries a run sends, at the source and in DuckDB, without reading data.",
)
@_include_outside_option
@_variable_option
def validate(  # noqa: C901, PLR0912, PLR0915
    config_path: Path,
    overwrites: tuple[str, ...],
    database_setup_variable: tuple[str, ...],
    config_variables: tuple[str, ...],
    connect_database: bool,  # noqa: FBT001
    include_outside: bool,  # noqa: FBT001
) -> None:
    """Validate a koality configuration file without executing checks.

    The configuration is loaded as `koality run` loads it: overwrites (-o) and --var values of its `variables` are
    applied before validation. A ${VAR_NAME} in database_setup that isn't defined through its `variables`, -dsv or the
    DATABASE_SETUP_VARIABLES environment variable is a warning, as database_setup doesn't run, so that a job without
    secrets can validate the configuration; with --connect, it's an error.

    With --connect, database_setup runs (as for `koality run`, including `extensions`), and the queries a run
    sends are bound without reading data: at the source each fetch, aggregate, source and remote side's query
    (DuckDB's binder, BigQuery's dry run, Snowflake's and Redshift's EXPLAIN), then each check's own queries in
    DuckDB, on empty tables with the columns and types those return. All errors are reported at once, naming the
    bundle, the check (its index in the bundle) and the error, with a result_table, keys_table or log_path that
    can't be written. A source that can't bind a query has its tables and columns looked up by name.

    Exit codes:

        0: Configuration is valid (and, with --connect, its queries bind).

        2: Configuration is invalid, or (with --connect) a variable of database_setup is undefined, database_setup
        fails or a query doesn't bind (e.g. a table or column is missing).

        130: Validation was interrupted (143: by SIGTERM).

    Usage examples:

        koality validate --config_path checks.yaml

        koality validate --config_path checks.yaml -o partition_date=2023-01-01

        koality validate --config_path checks.yaml --connect -dsv PROJECT_ID=my-gcp-project

    """
    variables: dict[str, str] = {}
    try:
        variables = _get_variables_with_env(database_setup_variable)
        config = _load_config_with_overwrites(
            config_path,
            overwrites,
            variables,
            config_variables=config_variables,
            database_setup_variables=database_setup_variable,
            include_outside=include_outside,
            require_variables=connect_database,
        )
        # Settings that don't work together (or values such as an unparsable date) are only found when the
        # checks are created, and result_table and keys_table when the executor is
        create_checks(config)
        for name in ("result_table", "keys_table", "schema_table"):
            if (table := getattr(config.defaults, name)) is not None:
                validate_table_name(table, name)
    except click.UsageError:
        raise
    except click.ClickException as e:
        raise RunError(_mask_variables(e.format_message(), variables)) from e
    except (ValidationError, yaml.YAMLError) as e:
        msg = f"Configuration '{config_path}' is invalid:\n{e}"
        raise RunError(msg) from e
    except (OSError, UnicodeDecodeError) as e:
        msg = f"Configuration '{config_path}' could not be read: {e}"
        raise RunError(msg) from e
    except (KoalityError, ValueError) as e:
        msg = f"Configuration '{config_path}' is invalid: {e}"
        raise RunError(msg) from e
    except KeyboardInterrupt:
        _exit_interrupted()
    except Exception as e:
        # Keep the traceback, but exit with 2 like `koality run` instead of Click's 1
        click.echo(_mask_variables(escaped_traceback(e), variables), err=True)
        raise SystemExit(EXIT_ERROR) from e
    # A valid configuration that uses e.g. a deprecated check type (https://github.com/ottogroup/koality/issues/452)
    for deprecation in config.deprecations():
        click.echo(f"Deprecated: {escape_control(deprecation)}", err=True)
    _echo_warnings(config)
    for warning in url_warnings(config):
        click.echo(f"Warning: {escape_control(warning)}", err=True)
    if not connect_database:
        # A secret's value isn't needed to validate, e.g. in a pull request's job without secrets
        # (https://github.com/ottogroup/koality/issues/884)
        _warn_of_undefined_variables(config.database_setup, variables, "koality run and validate --connect")
    if not any(bundle.checks for bundle in config.check_bundles):
        # Valid, but its run checks nothing (https://github.com/ottogroup/koality/issues/635)
        click.echo("Warning: The configuration has no checks, so its run checks nothing.", err=True)
    if not connect_database:
        _echo_escaped(f"Configuration '{config_path}' is valid.")
        return

    try:
        problems = _find_missing_columns(config, variables)
    except (KoalityError, duckdb.Error) as e:
        # DuckDB's interruption, e.g. of the connections a stop signal interrupts (`_stop_on_signals`)
        if _is_interruption(e):
            _exit_interrupted()
        cause = f": {e.__cause__}" if isinstance(e, DatabaseError) and e.__cause__ and not _says_its_cause(e) else ""
        msg = f"Could not check the queries of '{config_path}' on its database: {_error_text(e)}{escaped_error(cause)}"
        raise RunError(_mask_variables(msg, variables)) from e
    except KeyboardInterrupt:
        _exit_interrupted()
    except Exception as e:
        # DuckDB turns SIGINT during a query into RuntimeError("Query interrupted") instead of KeyboardInterrupt
        if isinstance(e, RuntimeError) and str(e) == "Query interrupted":
            _exit_interrupted()
        # Keep the traceback, but exit with 2 like `koality run` instead of Click's 1
        click.echo(_mask_variables(escaped_traceback(e), variables), err=True)
        raise SystemExit(EXIT_ERROR) from e
    if problems:
        listed = "\n".join(f"- {problem}" for problem in problems)
        msg = f"Configuration '{config_path}' would fail when run:\n{listed}"
        raise RunError(_mask_variables(msg, variables))
    _echo_escaped(f"Configuration '{config_path}' is valid, and its queries bind on its database.")


def _find_missing_columns(config: Config, variables: dict[str, str]) -> list[str]:
    """Run the config's setup and return what its run would fail on there (`CheckExecutor.find_missing_columns`).

    Also a log_path that can't be written.

    The executor masks the `variables`' values in what it logs, as `koality run`'s
    (https://github.com/ottogroup/koality/issues/469).
    """
    # Closed at the end; a failure to close is logged (https://github.com/ottogroup/koality/issues/736)
    with CheckExecutor(config=config, writes_log=False, masked_values=variables.values()) as executor:
        problems = executor.find_missing_columns()
    # Checked here, where the run's database is, not by validate without --connect, which may run elsewhere (e.g. in
    # CI) (https://github.com/ottogroup/koality/issues/556)
    if config.defaults.log_path and (problem := _log_path_problem(config.defaults.log_path, config.defaults.log_mode)):
        problems.append(problem)
    return problems


@cli.command()
@click.option(
    "--config_path",
    required=True,
    type=click.Path(exists=True, dir_okay=False),
    help="Path to the YAML configuration file.",
)
@click.option(
    "--overwrites",
    "-o",
    multiple=True,
    help="Override filter values in defaults, as for `koality run`. Format: filter_name=value. "
    "Can be used multiple times. Example: -o partition_date=2023-01-01 -o shop_id=SHOP02",
)
@click.option(
    "--database_setup_variable",
    "-dsv",
    multiple=True,
    help="Set variables for database_setup substitution, as for `koality run`. Format: VAR_NAME=value. "
    "Can be used multiple times. Also reads from DATABASE_SETUP_VARIABLES env var "
    "(format: VAR1=value1,VAR2=value2). CLI options override env vars.",
)
@_selection_options("explain")
@click.option(
    "--format",
    "output_format",
    type=click.Choice(["text", "json"]),
    default="text",
    help="Output format: 'text' (default) or 'json'.",
)
@click.option(
    "--connect",
    "connect_database",
    is_flag=True,
    default=False,
    help="Also run database_setup, write the SQL for the attached database's backend, and add DuckDB's plan "
    "(EXPLAIN, which doesn't run the query) of each fetch query (or, without a database_accessor, each check's query); "
    "for Snowflake and Redshift, their EXPLAIN; for BigQuery, a dry run with the bytes it would process, and their "
    "total.",
)
@click.option(
    "--price-per-tib",
    type=click.FloatRange(min=0),
    default=None,
    help="With --connect, estimate the run's cost from the bytes its BigQuery dry runs would bill, at this price per "
    "TiB (e.g. 6.25; see your region's on-demand price).",
)
@click.option(
    "--compare-aggregate-at-source",
    is_flag=True,
    default=False,
    help="With --connect, also estimate the bytes (and cost) with defaults.aggregate_at_source the other way.",
)
@_include_outside_option
@_variable_option
def explain(  # noqa: C901, PLR0912
    config_path: Path,
    overwrites: tuple[str, ...],
    database_setup_variable: tuple[str, ...],
    config_variables: tuple[str, ...],
    bundles: tuple[str, ...],
    check_types: tuple[str, ...],
    tags: tuple[str, ...],
    exclude_tags: tuple[str, ...],
    output_format: str,
    connect_database: bool,  # noqa: FBT001
    price_per_tib: float | None,
    compare_aggregate_at_source: bool,  # noqa: FBT001
    include_outside: bool,  # noqa: FBT001
) -> None:
    """Show what `koality run` would do, without reading data.

    For each check: its bundle, type and name, the tables it reads, its thresholds, its filters after defaults
    and overwrites (-o), the query that checks its data exists, and the query that computes its result. With a
    database_accessor, a run first fetches each source table's rows into an in-memory staging catalog, once for
    all checks (or a part each for days of checks reading other columns), and the checks read them there; those
    fetch queries follow the checks.

    Without --connect, no database is contacted, and the SQL is written for DuckDB; a source with its own
    backend (e.g. BigQuery) gets its own SQL in a run. With --connect, database_setup runs (as for `koality run`),
    the SQL is written by the attached database's backend, and each fetch query (or, without a database_accessor,
    each check's query) gets DuckDB's plan where DuckDB reads the source itself, and BigQuery's dry run (free, the
    bytes the query would process) for BigQuery, followed by the run's total (of the selected checks): the bytes
    processed and billed (at least 10 MiB per query that processes any), with --price-per-tib their cost, and with
    --compare-aggregate-at-source the same with defaults.aggregate_at_source the other way. It's an estimate of the
    queries' processing only: the transfer of fetched rows, the rows a failing check fetches for its diagnostics,
    and a run's metadata and result_table queries aren't included.

    Exit codes:

        0: The configuration was explained.

        2: The configuration is invalid, a variable is undefined (of database_setup: only with --connect, a warning
        without), a bundle or tag doesn't exist, or (with --connect) database_setup fails or a query can't be planned
        (the explanation is still printed, with the error).

        130: Interrupted (143: by SIGTERM).

    Usage examples:

        koality explain --config_path checks.yaml

        koality explain --config_path checks.yaml --bundle orders --check-type NullRatioCheck

        koality explain --config_path checks.yaml -o partition_date=2023-01-01 --format json

        koality explain --config_path checks.yaml --connect -dsv PROJECT_ID=my-gcp-project
        koality explain --config_path checks.yaml --connect --price-per-tib 6.25 --compare-aggregate-at-source

    """
    if (price_per_tib is not None or compare_aggregate_at_source) and not connect_database:
        msg = "--price-per-tib and --compare-aggregate-at-source need --connect: the estimate comes from dry runs"
        raise click.UsageError(msg)
    # FloatRange lets nan and inf through, which would be NaN or Infinity in the JSON
    if price_per_tib is not None and not math.isfinite(price_per_tib):
        msg = f"--price-per-tib must be a finite number, not {price_per_tib}"
        raise click.UsageError(msg)
    variables: dict[str, str] = {}
    try:
        variables = _get_variables_with_env(database_setup_variable)
        config = _load_config_with_overwrites(
            config_path,
            overwrites,
            variables,
            config_variables=config_variables,
            database_setup_variables=database_setup_variable,
            include_outside=include_outside,
            # database_setup runs only with --connect (https://github.com/ottogroup/koality/issues/916)
            require_variables=connect_database,
        )
        if not connect_database:
            _warn_of_undefined_variables(config.database_setup, variables, "koality run and explain --connect")
        # Before database_setup runs, so a mistyped --bundle doesn't wait for (or change) the database
        Selection(bundles, check_types, tags, exclude_tags).check(config, allow_empty=True)
        # Masking the variables' values in what it logs (https://github.com/ottogroup/koality/issues/469)
        executor = (
            CheckExecutor(config=config, writes_log=False, masked_values=variables.values())
            if connect_database
            else None
        )
        # Closed at the end; a failure to close is logged (https://github.com/ottogroup/koality/issues/736)
        with executor or contextlib.nullcontext():
            explanation = explain_config(
                config,
                executor,
                bundles=bundles,
                check_types=check_types,
                tags=tags,
                exclude_tags=exclude_tags,
                price_per_tib=price_per_tib,
                compare_aggregate_at_source=compare_aggregate_at_source,
            )
    except click.UsageError:
        raise
    except click.ClickException as e:
        raise RunError(_mask_variables(e.format_message(), variables)) from e
    except (ValidationError, yaml.YAMLError) as e:
        msg = f"Configuration '{config_path}' is invalid:\n{e}"
        raise RunError(msg) from e
    except (OSError, UnicodeDecodeError) as e:
        msg = f"Configuration '{config_path}' could not be read: {e}"
        raise RunError(msg) from e
    except duckdb.InterruptException:
        _exit_interrupted()
    except (KoalityError, ValueError, duckdb.Error) as e:
        cause = f": {e.__cause__}" if isinstance(e, DatabaseError) and e.__cause__ and not _says_its_cause(e) else ""
        msg = f"Could not explain '{config_path}': {_error_text(e)}{escaped_error(cause)}"
        raise RunError(_mask_variables(msg, variables)) from e
    except KeyboardInterrupt:
        _exit_interrupted()
    except Exception as e:
        # DuckDB turns SIGINT during a query into RuntimeError("Query interrupted") instead of KeyboardInterrupt
        if isinstance(e, RuntimeError) and str(e) == "Query interrupted":
            _exit_interrupted()
        # Keep the traceback, but exit with 2 like `koality run` instead of Click's 1
        click.echo(_mask_variables(escaped_traceback(e), variables), err=True)
        raise SystemExit(EXIT_ERROR) from e
    _echo_warnings(config)
    _echo_escaped(to_json(explanation) if output_format == "json" else to_text(explanation))
    if (price_per_tib is not None or compare_aggregate_at_source) and explanation["cost"] is None:
        entries = [*explanation["checks"], *explanation["fetch_queries"]]
        reason = (
            f"the {explanation['backend']} backend's plans don't say the bytes a query processes "
            "(BigQuery's dry runs do)"
            if any("plan" in entry and "plan_error" not in entry for entry in entries)
            else "no query of the selected checks could be planned"
        )
        click.echo(f"No cost estimate: {reason}", err=True)
    if failed := failed_plans(explanation):
        msg = (
            f"{failed} quer{'y' if failed == 1 else 'ies'} of '{config_path}' could not be planned (see 'Plan failed')"
        )
        raise RunError(_mask_variables(msg, variables))


@cli.command()
@click.option("--indent", default=2, type=int, help="Indentation of the JSON.")
@click.option(
    "--included",
    is_flag=True,
    default=False,
    help="The schema of a file that include reads (a bundle or a list of bundles), not of a configuration.",
)
def schema(indent: int, *, included: bool) -> None:
    """Print the JSON Schema of a koality configuration, or with --included of a file of bundles that include reads.

    Editors use it for completion and inline validation of a configuration file (VS Code's YAML extension, JetBrains
    IDEs and other editors using the YAML language server), with this first line in a YAML file, for example:

        # yaml-language-server: $schema=https://ottogroup.github.io/koality/schema.json

    and in an included file:

        # yaml-language-server: $schema=https://ottogroup.github.io/koality/bundle-schema.json

    The docs publish the schemas at those URLs, for the latest release; print them to use the installed version's.

    Usage examples:

        koality schema > koality.schema.json

        koality schema --included > koality.bundle-schema.json

    """
    click.echo(json.dumps(bundle_json_schema() if included else config_json_schema(), indent=indent, allow_nan=False))


@cli.command()
@click.option("--template", is_flag=True, default=False, help="Write a commented example configuration.")
@click.option(
    "--table",
    "table_names",
    multiple=True,
    help="Propose checks from this table's data (see the description). Can be used multiple times: a bundle each.",
)
@click.option(
    "--tables",
    "table_patterns",
    multiple=True,
    help="Propose checks for each table of the database matching this glob pattern of `schema.table`, unquoted and "
    "in any case, e.g. 'sales.*' (all tables of the schema sales; not views). Can be used multiple times, and with "
    "--table.",
)
@click.option(
    "--exclude",
    "excluded",
    multiple=True,
    help="Leave out the tables of --tables matching this glob pattern, e.g. 'sales.tmp_*'. Can be used multiple times.",
)
@click.option(
    "--database_setup",
    default="",
    help="SQL to run first, e.g. to attach the database the table is in; written into the configuration as it is.",
)
@click.option("--database_accessor", default="", help="The attached database the table is in (default: DuckDB's).")
@click.option(
    "--extension",
    "extension_specs",
    multiple=True,
    help="A DuckDB extension to install (if missing) and load first, as `name` or `name:repository` "
    "(e.g. bigquery:community); written into the configuration's extensions. Can be used multiple times.",
)
@click.option(
    "--date_column",
    help="The table's date column; by default its first DATE, DATETIME or TIMESTAMP column with a date, if any.",
)
@click.option(
    "--no_date_column",
    is_flag=True,
    default=False,
    help="Profile all rows, without a date column, e.g. of a dimension table whose created_at doesn't select them.",
)
@click.option(
    "--database_setup_variable",
    "-dsv",
    multiple=True,
    help="Set variables for database_setup substitution, as for `koality run`. Format: VAR_NAME=value. "
    "Can be used multiple times. Also reads from DATABASE_SETUP_VARIABLES env var.",
)
@click.option(
    "--output",
    type=click.Path(dir_okay=False, path_type=Path),
    help="Write the configuration to this file (which must not exist yet) instead of printing it.",
)
def init(  # noqa: C901, PLR0912, PLR0915
    template: bool,  # noqa: FBT001
    table_names: tuple[str, ...],
    table_patterns: tuple[str, ...],
    excluded: tuple[str, ...],
    database_setup: str,
    database_accessor: str,
    extension_specs: tuple[str, ...],
    date_column: str | None,
    no_date_column: bool,  # noqa: FBT001
    database_setup_variable: tuple[str, ...],
    output: Path | None,
) -> None:
    """Generate a starter configuration: from a table's data, or as a commented template.

    With --table, database_setup runs (with -dsv variables) and the table's data is profiled: with a date column, the
    rows of its latest date (not one far ahead, e.g. 9999-12-31), which the configuration's date filter then selects;
    otherwise (or with --no_date_column) all rows. koality proposes a CountCheck, a RelCountChangeCheck (with a date
    column), a NullRatioCheck per column, a ValueSetCheck per text column with few values and a DuplicateCheck per
    unique key-like column, runs them on those rows and sets each threshold around its result, so the configuration
    validates and passes on the data it was generated from. A check whose thresholds couldn't fail (e.g. a
    NullRatioCheck of a column that's always NULL) isn't proposed, and a RelCountChangeCheck of a day whose count fell
    by more than 99% gets no lower threshold; the header names them. A column whose name isn't letters, digits and _
    is named quoted, e.g. '"my col"'. Review the checks and thresholds, and set the date filter's value to e.g.
    `yesterday` for daily runs.

    With several tables (--table more than once, or --tables), the configuration has a bundle per table, named as
    the table (with its schema if two tables share a name, e.g. sales_orders), each with its own date filter in the
    bundle's defaults (or none). --tables takes the tables of the database (database_accessor's, DuckDB's without)
    from DuckDB's catalog, or BigQuery's, Snowflake's or Redshift's own; a pattern for BigQuery names its dataset, in
    its case (e.g. 'sales.*' or 'my-project.sales.*'). A table that can't be profiled is left out, named in the
    configuration's header and on stderr, and doesn't stop the others.

    With --template, a commented example configuration is written, without connecting to a database.

    Exit codes:

        0: The configuration was written.

        2: Neither or both of --template and --table (or --tables) were given (or --template with --table's options,
        or both --date_column and --no_date_column, or --exclude without --tables), an --extension is invalid,
        --output exists, or (with --table) database_setup fails, no table matches --tables, or no table can be read
        and has rows (and a date in --date_column).

    Usage examples:

        koality init --template --output checks.yaml

        koality init --table orders --database_setup "ATTACH 'shop.duckdb' AS shop (READ_ONLY)" --database_accessor shop

        koality init --table ds.orders --extension bigquery:community --database_setup "$SETUP" --database_accessor bq

        koality init --table users --database_setup "ATTACH 'postgres:${DSN}' AS pg" --database_accessor pg -dsv DSN=...

        koality init --table orders --table customers --database_setup "$SETUP" --database_accessor shop

        koality init --tables "sales.*" --exclude "sales.tmp_*" --database_setup "$SETUP" --database_accessor shop

    """
    if template == bool(table_names or table_patterns):
        msg = "Give either --template or --table (or --tables)"
        raise click.UsageError(msg)
    if excluded and not table_patterns:
        msg = "--exclude leaves out tables of --tables: give --tables"
        raise click.UsageError(msg)
    if template and (
        database_setup
        or database_accessor
        or extension_specs
        or date_column
        or no_date_column
        or database_setup_variable
    ):
        msg = "--template writes a fixed example; the other options need --table"
        raise click.UsageError(msg)
    if date_column is not None and no_date_column:
        msg = "Give either --date_column or --no_date_column"
        raise click.UsageError(msg)
    if output is not None and output.exists():
        msg = f"'{output}' exists; koality init doesn't overwrite files"
        raise RunError(msg)
    if template:
        text = TEMPLATE
    else:
        try:
            extensions = [
                ExtensionConfig(name=name, repository=repository or None)
                for name, _, repository in (spec.partition(":") for spec in extension_specs)
            ]
        except ValidationError as e:
            msg = f"Expected `name` or `name:repository`: {e}"
            raise click.BadParameter(msg, param_hint="--extension") from e
        variables: dict[str, str] = {}
        duckdb_client = None
        tables: list[str] | None = None
        try:
            variables = _get_variables_with_env(database_setup_variable)
            duckdb_client = connect(None)
            load_extensions(duckdb_client, extensions)
            setup = substitute_variables(database_setup, variables)
            with warning_of_created_databases(setup, variables.values()):
                duckdb_client.execute(setup)
                # A last SELECT to its end, also its error (https://github.com/ottogroup/koality/issues/728)
                duckdb_client.complete()
            names = list(table_names)
            if table_patterns:
                names += _matching_tables(duckdb_client, database_accessor, table_patterns, excluded)
            # Each once, in the order given (https://github.com/ottogroup/koality/issues/632)
            tables = same_tables_once(
                names,
                database_accessor,
                default_schema(duckdb_client, database_accessor),
                stored_name(duckdb_client, database_accessor),
            )
            notes: list[str] = []

            def propose(table: str, notes: list[str]) -> tuple[dict[str, Any], str | None]:
                return propose_config(
                    duckdb_client,
                    table=table,
                    database_setup=database_setup,
                    database_accessor=database_accessor,
                    date_column=date_column,
                    no_date_column=no_date_column,
                    extensions=extensions,
                    masked_values=variables.values(),
                    notes=notes,
                )

            if len(tables) == 1:
                config, day = propose(tables[0], notes)
            else:
                config, days, failures = _propose_several(tables, propose, notes, variables)
        except click.UsageError:
            raise
        except click.ClickException as e:
            raise RunError(_mask_variables(e.format_message(), variables)) from e
        except (KoalityError, ValueError, duckdb.Error) as e:
            # DuckDB's interruption, e.g. of the connections a stop signal interrupts (`_stop_on_signals`)
            if _is_interruption(e):
                _exit_interrupted()
            cause = f": {e.__cause__}" if isinstance(e, DatabaseError) and e.__cause__ else ""
            one = tables if tables is not None else list(table_names) if not table_patterns else []
            source = repr(one[0]) if len(one) == 1 else "the tables"
            msg = f"Could not generate a configuration from {source}: {_error_text(e)}{escaped_error(cause)}"
            raise RunError(_mask_variables(msg, variables)) from e
        except RuntimeError as e:
            # DuckDB turns SIGINT during a query into RuntimeError("Query interrupted") instead of KeyboardInterrupt
            if str(e) == "Query interrupted":
                _exit_interrupted()
            raise
        except KeyboardInterrupt:
            _exit_interrupted()
        finally:
            if duckdb_client is not None:
                duckdb_client.close()
        command = "koality init " + " ".join(
            [f"--table {shlex.quote(name)}" for name in table_names]
            + [f"--tables {shlex.quote(pattern)}" for pattern in table_patterns]
            + [f"--exclude {shlex.quote(pattern)}" for pattern in excluded]
            + ([f"--date_column {shlex.quote(date_column)}"] if date_column is not None else [])
            + (["--no_date_column"] if no_date_column else []),
        )
        if len(tables) == 1:
            rows = f"the rows of {day}" if day else "all rows"
            header = (
                f"# Generated by `{_printable(command)}` from {rows}, with thresholds around their results.\n"
                "# Review the checks and thresholds"
                + (", and set the date filter's value to e.g. `yesterday` for daily runs." if day else ".")
                + "\n"
            )
        else:
            header = (
                f"# Generated by `{_printable(command)}`,\n"
                "# with thresholds around their results on the rows of each table's latest date, or all its rows:\n"
                + "".join(
                    f"# - {_printable(name)}: {f'the rows of {day}' if day else 'all rows'}\n"
                    for name, day in days.items()
                )
                + "".join(f"# Not profiled: {_printable(f'{name}: {error}')}\n" for name, error in failures.items())
                + "# Review the checks and thresholds"
                + (
                    ", and set the date filters' values to e.g. `yesterday` for daily runs."
                    if any(days.values())
                    else "."
                )
                + "\n"
            )
        text = (
            f"# yaml-language-server: $schema={SCHEMA_URL}\n"
            + header
            # The checks left out, as their thresholds couldn't fail (https://github.com/ottogroup/koality/issues/657)
            + "".join(f"# {_printable(note)}\n" for note in notes)
            + _dump_yaml(config, allow_unicode=output is not None or _stdout_takes_unicode())
        )
    if output is None:
        # Its YAML is escaped already, not the table in its header (https://github.com/ottogroup/koality/issues/598)
        _echo_escaped(text, nl=False)
    else:
        try:
            # "x" so a file created since the check above isn't overwritten either
            with output.open("x", encoding="utf-8") as file:
                file.write(text)
        except OSError as e:
            msg = f"Could not write '{output}': {e}"
            raise RunError(msg) from e
        _echo_escaped(f"Wrote '{output}'.")


def _printable(text: str) -> str:
    """Return `text` (e.g. a column's or table's name) as YAML can read it in a comment: without a line break."""
    return "".join(c if c.isprintable() else repr(c)[1:-1] for c in text)


def _matching_tables(
    duckdb_client: duckdb.DuckDBPyConnection,
    database_accessor: str,
    patterns: tuple[str, ...],
    excluded: tuple[str, ...],
) -> list[str]:
    """Return the tables of `koality init --tables` (`init.matching_tables`), raising a KoalityError for none."""
    try:
        tables = matching_tables(duckdb_client, database_accessor, patterns, excluded)
    except NotImplementedError as e:
        msg = f"--tables can't list the database's tables: {e}"
        raise KoalityError(msg) from e
    if not tables:
        database = f"database {database_accessor!r}" if database_accessor else "DuckDB's database"
        msg = f"No table of {database} matches --tables {' '.join(patterns)}" + (
            f" without --exclude {' '.join(excluded)}" if excluded else ""
        )
        raise KoalityError(msg)
    return tables


def _propose_several(
    tables: list[str],
    propose: Callable[[str, list[str]], tuple[dict[str, Any], str | None]],
    notes: list[str],
    variables: dict[str, str],
) -> tuple[dict[str, Any], dict[str, str | None], dict[str, str]]:
    """Return the configuration of a bundle per table of `tables`, each table's day, and the errors of those left out.

    A table that can't be profiled is left out, and logged, rather than stopping the others; its notes are prefixed
    with its name (https://github.com/ottogroup/koality/issues/632).

    Raises:
        KoalityError: If no table could be profiled, with the first table's error.

    """
    configs = []
    days: dict[str, str | None] = {}
    failures: dict[str, str] = {}
    first_error: Exception | None = None
    for table in tables:
        own_notes: list[str] = []
        # Its warnings (e.g. of an incomplete day) name the day or a column, not the table
        logging.getLogger(__name__).info("Profiling table %r", table)
        try:
            config, days[table] = propose(table, own_notes)
        except (KoalityError, ValueError, duckdb.Error) as e:
            if _is_interruption(e):
                raise
            first_error = first_error or e
            cause = f": {e.__cause__}" if isinstance(e, DatabaseError) and e.__cause__ else ""
            # On one line, which the configuration's header has
            failures[table] = " ".join(_mask_variables(f"{_error_text(e)}{escaped_error(cause)}", variables).split())
            logging.getLogger(__name__).warning(
                "Table %r was left out, it couldn't be profiled: %s",
                table,
                failures[table],
            )
            continue
        configs.append(config)
        notes.extend(f"{table}: {note}" for note in own_notes)
    if not configs:
        msg = f"none of the tables could be profiled, e.g. {tables[0]!r}: {failures[tables[0]]}"
        raise KoalityError(msg) from first_error
    accessor = configs[0]["database_accessor"]
    return combine_configs(configs, f"{accessor or 'koality'}-checks"), days, failures


@cli.command()
@click.option(
    "--config_path",
    required=True,
    type=click.Path(exists=True, dir_okay=False),
    help="Path to the YAML configuration file.",
)
@click.option(
    "--force",
    is_flag=True,
    default=False,
    help="Reinstall extensions that are already installed, e.g. one installed for another DuckDB version.",
)
@_include_outside_option
@_variable_option
def setup(config_path: Path, force: bool, config_variables: tuple[str, ...], include_outside: bool) -> None:  # noqa: FBT001
    """Install the DuckDB extensions a configuration declares, without running checks.

    Installs each extension in `extensions` that isn't installed yet into `extension_directory` (DuckDB's
    default if not set), or is installed from another repository than its `repository`, and loads it to check that it
    works with this DuckDB version. Run it while building
    a Docker image or in a cached CI step: `koality run` then loads the extensions without network access.

    Exit codes:

        0: All extensions are installed and load.

        2: The configuration is invalid, or an extension could not be installed or loaded.

    Usage examples:

        koality setup --config_path checks.yaml

        koality setup --config_path checks.yaml --force

    """
    try:
        text = Path(config_path).read_text(encoding="utf-8")
        values = _parse_variables(config_variables)
        if any(name not in values for name in _unset_variables(text)):
            # Its extensions only, which don't read its included files
            config = _extensions_only(text, config_path, values)
        else:
            config = Config.from_yaml(text, config_path, values, include_outside=include_outside)
    except (ValidationError, yaml.YAMLError) as e:
        msg = f"Configuration '{config_path}' is invalid:\n{e}"
        raise RunError(msg) from e
    except (OSError, UnicodeDecodeError) as e:
        msg = f"Configuration '{config_path}' could not be read: {e}"
        raise RunError(msg) from e
    except ValueError as e:
        # e.g. a date that doesn't exist (2023-02-30), which the YAML reader raises as it builds the value
        msg = f"Configuration '{config_path}' is invalid: {e}"
        raise RunError(msg) from e
    if not config.extensions:
        _echo_escaped(f"Configuration '{config_path}' declares no extensions.")
        return
    _install_extensions(config.extensions, config.extension_directory, force=force)


def _unset_variables(text: str) -> list[str]:
    """Return the variables the configuration `text` declares without a value (null), none if it can't be read."""
    with contextlib.suppress(yaml.YAMLError, ValueError):
        data = load_yaml(text)
        if isinstance(data, dict) and isinstance(variables := data.get("variables"), dict):
            return [name for name, value in variables.items() if value is None]
    return []


def _extensions_only(text: str, config_path: Path, values: dict[str, str]) -> Config:
    """Return the configuration `text` with only its extensions, for `koality setup` without the variables' values.

    The checks need them, the extensions don't: e.g. while building an image, when the environment's values aren't
    known yet (https://github.com/ottogroup/koality/issues/628). `values` (--var) must be declared still.
    """
    data = load_yaml(text, config_path)
    set_variables(data, values)
    keys = ("name", "extensions", "extension_directory")
    return Config.model_validate({**{key: data[key] for key in keys if key in data}, "check_bundles": []})


def _install_extensions(
    extensions: list[ExtensionConfig],
    extension_directory: str | None,
    *,
    force: bool,
) -> None:
    """Install `extensions` (if missing, or all with `force`) into `extension_directory` and load each, reporting it."""
    try:
        duckdb_client = connect(extension_directory)
        try:
            statuses = load_extensions(
                duckdb_client,
                extensions,
                force_install=force,
                install_hint=SETUP_INSTALL_HINT,
                reinstall_required=True,
            )
        finally:
            duckdb_client.close()
    except (ExtensionError, duckdb.Error) as e:
        # DuckDB's interruption, e.g. of the connections a stop signal interrupts (`_stop_on_signals`)
        if _is_interruption(e):
            _exit_interrupted()
        raise RunError(str(e)) from e
    except RuntimeError as e:
        # DuckDB turns SIGINT during a query into RuntimeError("Query interrupted") instead of KeyboardInterrupt
        if str(e) == "Query interrupted":
            _exit_interrupted()
        raise
    except KeyboardInterrupt:
        _exit_interrupted()
    for status in statuses:
        source = f" from {status.extension.repository}" if status.extension.repository else ""
        action = f"Installed{source}" if status.installed else "Already installed"
        _echo_escaped(f"{status.extension.name}: {action}, loads with DuckDB {duckdb.__version__}")


@cli.group(name="extensions")
def extensions_group() -> None:
    """Install and list DuckDB extensions without a configuration, e.g. while building a Docker image.

    Unlike `koality setup`, which installs the extensions a configuration declares, these commands take the
    extensions by name, so an image that runs many configurations can install them once. Each configuration still
    declares the extensions it needs (`extensions`), which `koality run` then only loads.

    Usage examples:

        koality extensions install bigquery@community httpfs

        koality extensions list

    """


_EXTENSION_DIRECTORY_HELP = (
    "Where DuckDB installs extensions, as a configuration's extension_directory (DuckDB's default if not set)."
)


def _extension(spec: str) -> ExtensionConfig:
    """Return the extension `spec` names: `NAME` or `NAME@REPOSITORY` (core, community, a host, or a URL or path)."""
    name, at, repository = spec.partition("@")
    msg = f"{spec!r} isn't an extension: write NAME or NAME@REPOSITORY (e.g. bigquery@community)"
    if at and not repository:
        raise click.BadParameter(msg)
    try:
        return ExtensionConfig(name=name, repository=repository or None)
    except ValidationError as e:
        raise click.BadParameter(msg) from e


@extensions_group.command(name="install")
@click.argument("names", nargs=-1, required=True, metavar="NAME[@REPOSITORY]...")
@click.option(
    "--extension_directory",
    type=click.Path(file_okay=False),
    default=None,
    help=_EXTENSION_DIRECTORY_HELP,
)
@click.option(
    "--force",
    is_flag=True,
    default=False,
    help="Reinstall extensions that are already installed, e.g. one installed for another DuckDB version.",
)
def extensions_install(names: tuple[str, ...], extension_directory: str | None, force: bool) -> None:  # noqa: FBT001
    """Install DuckDB extensions by name, without a configuration.

    Installs each extension that isn't installed yet, or is installed from another repository than the one after its
    `@`, from that repository (`core` by default, `community`, a repository host such as `aws.amazon.com`, or a URL or
    path), and loads it to check that it works
    with this DuckDB version, as `koality setup` does for a configuration's extensions. Run it while building a Docker
    image that runs many configurations: `koality run` then loads the extensions without network access
    (https://github.com/ottogroup/koality/issues/384).

    Exit codes:

        0: All extensions are installed and load.

        2: A name is malformed, or an extension could not be installed or loaded.

    Usage examples:

        koality extensions install bigquery@community

        koality extensions install httpfs postgres --extension_directory /opt/duckdb/extensions

    """
    _install_extensions([_extension(name) for name in names], extension_directory, force=force)


@extensions_group.command(name="list")
@click.option(
    "--extension_directory",
    type=click.Path(exists=True, file_okay=False),
    default=None,
    help=_EXTENSION_DIRECTORY_HELP,
)
def extensions_list(extension_directory: str | None) -> None:
    """List the installed DuckDB extensions, with their version and where they were installed from.

    Built-in extensions (e.g. parquet) are marked as such. Use it to check what an image has installed.

    Usage examples:

        koality extensions list

        koality extensions list --extension_directory /opt/duckdb/extensions

    """
    try:
        duckdb_client = connect(extension_directory)
        try:
            rows = duckdb_client.execute(
                "SELECT extension_name, extension_version, installed_from, install_mode FROM duckdb_extensions() "
                "WHERE installed ORDER BY extension_name",
            ).fetchall()
        finally:
            duckdb_client.close()
    except duckdb.Error as e:
        # DuckDB's interruption, e.g. of the connections a stop signal interrupts (`_stop_on_signals`)
        if _is_interruption(e):
            _exit_interrupted()
        raise RunError(str(e)) from e
    for name, version, source, mode in rows:
        if mode == "STATICALLY_LINKED":
            origin = "built in"
        else:
            origin = source or ("core" if mode == "REPOSITORY" else "unknown source")
        _echo_escaped(f"{name}: {version or 'unknown version'}, {origin}")


@cli.command(name="print")
@click.option(
    "--config_path",
    required=True,
    type=click.Path(exists=True, dir_okay=False),
    help="Path to the YAML configuration file.",
)
@click.option(
    "--format",
    "output_format",
    type=click.Choice(["model", "yaml", "json"]),
    default="yaml",
    help="Output format: 'model' (Pydantic repr), 'yaml', or 'json'.",
)
@click.option(
    "--indent",
    default=2,
    type=int,
    help="Indentation level for yaml/json output.",
)
@click.option(
    "--overwrites",
    "-o",
    multiple=True,
    help="Override filter values in defaults. Format: filter_name=value. "
    "Overwrites propagate to all checks. Can be used multiple times. "
    "Also the configuration's name, database_setup, database_accessor, extension_directory and time_zone. "
    "Example: -o partition_date=2023-01-01 -o shop_id=SHOP02",
)
@click.option(
    "--database_setup_variable",
    "-dsv",
    multiple=True,
    help="Set variables for database_setup substitution. Format: VAR_NAME=value. "
    "Variables are substituted in database_setup using ${VAR_NAME} syntax. "
    "Can be used multiple times. Also reads from DATABASE_SETUP_VARIABLES env var "
    "(format: VAR1=value1,VAR2=value2). CLI options override env vars. "
    "Example: -dsv PROJECT_ID=my-gcp-project",
)
@click.option(
    "--show-secrets",
    is_flag=True,
    default=False,
    help="Print database_setup with variables substituted. By default it is printed as written, "
    "with ${VAR_NAME} placeholders, so values passed as variables (e.g. tokens) don't end up in logs.",
)
@_include_outside_option
@_variable_option
def print_config(
    config_path: Path,
    output_format: str,
    indent: int,
    overwrites: tuple[str, ...],
    database_setup_variable: tuple[str, ...],
    config_variables: tuple[str, ...],
    show_secrets: bool,  # noqa: FBT001
    include_outside: bool,  # noqa: FBT001
) -> None:
    """Print the resolved koality configuration.

    Displays the fully resolved configuration after default propagation.
    This shows the effective configuration that would be used during execution.
    Filter values can be overridden using --overwrites (-o) options.
    Overwrites are applied to defaults before validation, so they
    propagate to all checks automatically.

    Database setup variables can be provided using --database_setup_variable (-dsv)
    or the DATABASE_SETUP_VARIABLES environment variable (comma-separated VAR=value
    pairs). They must all be defined, but database_setup is printed as written, with
    its ${VAR_NAME} placeholders, unless --show-secrets is given. The configuration's
    `variables` (--var NAME=value) aren't secret: they're printed substituted.

    Output formats:

        model: Pydantic model representation (Python repr).

        yaml: YAML formatted output (default).

        json: JSON formatted output.

    Exit codes:

        0: The configuration was printed.

        2: The configuration is invalid or can't be read, or a variable is undefined (of database_setup: only with
        --show-secrets, a warning without).

    Usage examples:

        koality print --config_path checks.yaml

        koality print --config_path checks.yaml --format json

        koality print --config_path checks.yaml --format yaml --indent 4

        koality print --config_path checks.yaml -o partition_date=2023-01-01

        koality print --config_path checks.yaml --var SCHEMA=analytics

        koality print --config_path checks.yaml -dsv PROJECT_ID=my-gcp-project --show-secrets

        DATABASE_SETUP_VARIABLES="PROJECT_ID=my-project" koality print --config_path checks.yaml

    """
    variables: dict[str, str] = {}
    # Reported as the other commands report them: a message, no traceback, and exit code 2
    try:
        variables = _get_variables_with_env(database_setup_variable)
        config = _load_config_with_overwrites(
            config_path,
            overwrites,
            variables,
            substitute=show_secrets,
            config_variables=config_variables,
            database_setup_variables=database_setup_variable,
            include_outside=include_outside,
            # Its placeholders shown without --show-secrets (https://github.com/ottogroup/koality/issues/916)
            require_variables=show_secrets,
        )
        if not show_secrets:
            _warn_of_undefined_variables(config.database_setup, variables, "koality run and print --show-secrets")
    except click.UsageError:
        raise
    except click.ClickException as e:
        raise RunError(_mask_variables(e.format_message(), variables)) from e
    except (ValidationError, yaml.YAMLError) as e:
        msg = f"Configuration '{config_path}' is invalid:\n{e}"
        raise RunError(msg) from e
    except (OSError, UnicodeDecodeError) as e:
        msg = f"Configuration '{config_path}' could not be read: {e}"
        raise RunError(msg) from e
    except ValueError as e:
        # e.g. a YAML date that doesn't exist (2023-02-30)
        msg = f"Configuration '{config_path}' is invalid: {e}"
        raise RunError(msg) from e
    except Exception as e:
        # Keep the traceback, but exit with 2 like the other commands instead of Click's 1
        click.echo(_mask_variables(escaped_traceback(e), variables), err=True)
        raise SystemExit(EXIT_ERROR) from e

    if output_format == "model":
        _echo_escaped(str(config))
    elif output_format == "json":
        click.echo(_config_json(config, indent, ensure_ascii=not _stdout_takes_unicode()))
    else:  # yaml
        click.echo(_dump_yaml(config.model_dump(), indent=indent, allow_unicode=_stdout_takes_unicode()))


def _config_json(config: Config, indent: int, *, ensure_ascii: bool = False) -> str:
    """Return `config` as JSON that koality reads back: an infinite number (an open threshold) as 1e999.

    Pydantic's JSON writes infinity as JavaScript's Infinity (an open threshold as the text "Infinity"), which strict
    JSON readers reject, and JSON has no literal for it; 1e999 overflows to
    infinity in readers that parse numbers as IEEE 754 doubles (Python's, JavaScript's, koality's YAML loader), while
    strict ones (e.g. Go's, serde_json) reject it (https://github.com/ottogroup/koality/issues/436). With
    `ensure_ascii`, non-ASCII text as escapes; a lone surrogate, which no encoding writes, always is
    (https://github.com/ottogroup/koality/issues/598).
    """
    marker = f"koality-infinity-{uuid.uuid4().hex}"

    def mark(python: object, dumped: object) -> object:
        if isinstance(python, float) and math.isnan(python):
            # Pydantic writes it as null, which a filter reads as IS NULL; JSON has no NaN
            msg = "The configuration has a NaN, which JSON can't write: print it with --format yaml"
            raise RunError(msg)
        if isinstance(python, float) and math.isinf(python):
            return f"{'-' if python < 0 else ''}{marker}"
        if isinstance(python, dict) and isinstance(dumped, dict):
            return {key: mark(python.get(key), value) for key, value in dumped.items()}
        if isinstance(python, list | tuple) and isinstance(dumped, list) and len(python) == len(dumped):
            return [mark(item, value) for item, value in zip(python, dumped, strict=True)]
        return dumped

    text = json.dumps(
        mark(config.model_dump(), config.model_dump(mode="json")),
        indent=indent,
        ensure_ascii=ensure_ascii,
    )
    # Only in a string, where JSON's escape of it reads back as it
    text = _LONE_SURROGATE.sub(lambda match: f"\\u{ord(match[0]):04x}", text)
    return text.replace(f'"-{marker}"', "-1e999").replace(f'"{marker}"', "1e999")


# A surrogate code point on its own, e.g. YAML's "\uDC80" (https://github.com/ottogroup/koality/issues/598)
_LONE_SURROGATE = re.compile("[\ud800-\udfff]")


class _LiteralBlockDumper(yaml.SafeDumper):
    """Custom YAML dumper that uses literal block style for multiline strings."""

    def ignore_aliases(self, data: object) -> bool:  # noqa: ARG002 (PyYAML's)
        """Write each value in full: no anchor and aliases (`&id001`, `*id001`) for one shared by checks.

        E.g. a date of the defaults' filter, one object in every check's merged filter
        (https://github.com/ottogroup/koality/issues/637).
        """
        return True


# Quotes text that YAML 1.1 or koality's YAML 1.2 reading (e.g. 1e5) would take for another type
_LiteralBlockDumper.yaml_implicit_resolvers = {
    first: [
        *yaml.SafeDumper.yaml_implicit_resolvers.get(first, []),
        *_YamlLoader.yaml_implicit_resolvers.get(first, []),
    ]
    for first in yaml.SafeDumper.yaml_implicit_resolvers.keys() | _YamlLoader.yaml_implicit_resolvers.keys()
}


def _literal_str_representer(dumper: yaml.Dumper, data: str) -> ScalarNode:
    """Represent multiline strings using literal block style (|).

    One with a Unicode line break (NEL, LS, PS), which YAML may read back as a newline or space, double-quoted, where
    it's escaped (https://github.com/ottogroup/koality/issues/577).
    """
    if any(char in data for char in "\x85\u2028\u2029"):
        return dumper.represent_scalar("tag:yaml.org,2002:str", data, style='"')
    if "\n" in data:
        return dumper.represent_scalar("tag:yaml.org,2002:str", data, style="|")
    return dumper.represent_scalar("tag:yaml.org,2002:str", data)


_LiteralBlockDumper.add_representer(str, _literal_str_representer)  # ty:ignore[invalid-argument-type]


def _sorted_list_representer(dumper: yaml.Dumper, data: set | frozenset) -> SequenceNode:
    """Represent a set (e.g. a `value_set`) as a sorted list.

    A `!!set` is in a different order each run, and the JSON Schema expects a list
    (https://github.com/ottogroup/koality/issues/204).
    """
    return dumper.represent_list(sorted_values(data))


_LiteralBlockDumper.add_representer(set, _sorted_list_representer)  # ty:ignore[invalid-argument-type]
_LiteralBlockDumper.add_representer(frozenset, _sorted_list_representer)  # ty:ignore[invalid-argument-type]


def _echo_escaped(text: str, *, nl: bool = True) -> None:
    r"""Echo `text` to standard output, with what its encoding can't write as escapes (e.g. `\u65e5` in cp1252).

    Also a lone surrogate, which no encoding writes (https://github.com/ottogroup/koality/issues/598), unless the
    output's error handler takes it (e.g. surrogateescape's of a path's byte, in a C locale).
    """
    encoding = getattr(sys.stdout, "encoding", None) or "utf-8"
    try:
        text.encode(encoding, getattr(sys.stdout, "errors", None) or "strict")
    except UnicodeEncodeError:
        text = text.encode(encoding, "backslashreplace").decode(encoding)
    except LookupError:
        text = text.encode("ascii", "backslashreplace").decode("ascii")
    click.echo(text, nl=nl)


def _stdout_takes_unicode() -> bool:
    """Return whether standard output takes any text: a UTF encoding's, or a text stream without one (a StringIO).

    Otherwise (e.g. cp1252, a redirected one's on Windows), YAML is written with ASCII escapes, which any encoding
    takes (https://github.com/ottogroup/koality/issues/577).
    """
    encoding = getattr(sys.stdout, "encoding", None)
    if encoding is None:
        return True
    try:
        return codecs.lookup(encoding).name.startswith("utf")
    except LookupError:
        # e.g. "" of a wrapper
        return False


def _dump_yaml(data: dict, *, indent: int = 2, allow_unicode: bool = True) -> str:
    r"""Dump data to YAML with proper multiline string handling; with `allow_unicode`, non-ASCII text as it is.

    Without it, as escapes (e.g. `"Gr\xF6\xDFe"`).
    """
    return yaml.dump(
        data,
        Dumper=_LiteralBlockDumper,
        default_flow_style=False,
        sort_keys=False,
        indent=indent,
        allow_unicode=allow_unicode,
    )
