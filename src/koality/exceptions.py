# Copyright (c) 2026 koality maintainers
"""Custom exceptions for koality.

Each is a `KoalityError`; one that replaces another library's error is that error's type too, so that code catching
it keeps working, and has it as its `__cause__` (https://github.com/ottogroup/koality/issues/693).
"""

import functools
from typing import cast

import duckdb
import pydantic
import yaml


class KoalityError(Exception):
    """Base exception class for Koality-related errors."""


class ConfigError(KoalityError, ValueError):
    """The configuration is invalid, e.g. an `include` matching no file; a `ValueError` too, as it was raised before."""


class ConfigSyntaxError(ConfigError, yaml.YAMLError):
    """The configuration isn't valid YAML (`Config.from_yaml`); also of PyYAML's error's type, which is its cause."""


class ConfigValidationError(pydantic.ValidationError, ConfigError):
    """The configuration doesn't validate (`Config.from_yaml`): pydantic's `ValidationError`, with the same errors."""


class DatabaseError(KoalityError):
    """Exception raised for errors in the database operations."""


class DatabaseSetupError(DatabaseError, duckdb.Error):
    """The configuration's `database_setup` failed; also of DuckDB's error's type, with its message, as its cause."""


def wrapped_error[E: BaseException](base: type[E], error: BaseException) -> E:
    """Return `error` as a `base` that is also of `error`'s own type, with its message and attributes.

    So code catching its type, e.g. `duckdb.IOException` or `yaml.MarkedYAMLError` (with its `problem_mark`), still
    catches it (https://github.com/ottogroup/koality/issues/693). Raise it `from error`.
    """
    if isinstance(error, pydantic.ValidationError):
        # Its errors are pydantic's own state: the same errors (without their input, hidden as Config hides it), and
        # its attributes, e.g. koality's messages of a misspelled key (`models._SuggestingValidationError`)
        validation_error = _both(base, type(error))
        details = pydantic.ValidationError.errors(error, include_url=False)
        wrapped = validation_error.from_exception_data(error.title, details, hide_input=True)
        wrapped.__dict__.update(error.__dict__)
        return cast("E", wrapped)
    return cast("E", _rebuilt(base, type(error), error.args, error.__dict__))


@functools.cache
def _both[E: BaseException](base: type[E], own: type[BaseException]) -> type[E]:
    """Return the class that is both `base` and `own`, named as `base`."""
    if issubclass(base, own):
        return base

    def __reduce__(self: BaseException) -> tuple:  # noqa: N807 - the method, defined for the class
        # Pickled by its two types: its own name is `base`'s, a class pickle would find to be another
        return _rebuilt, (base, own, self.args, self.__dict__)

    namespace: dict[str, object] = {"__module__": base.__module__, "__qualname__": base.__qualname__}
    if not issubclass(own, pydantic.ValidationError):
        # Whose state isn't its args
        namespace["__reduce__"] = __reduce__
    return cast("type[E]", type(base.__name__, (base, own), namespace))


def _rebuilt(
    base: type[BaseException],
    own: type[BaseException],
    args: tuple,
    attributes: dict[str, object],
) -> BaseException:
    """Return what `wrapped_error(base, error)` returns for an `error` of type `own` with `args` and `attributes`."""
    wrapper = _both(base, own)
    error = wrapper.__new__(wrapper)
    error.__dict__.update(attributes)
    error.args = args
    return error


def detached[T](error: T) -> T:
    """Return `error`, an exception kept after it was handled (else as it is), without its and its causes' tracebacks.

    Their frames, and those they were called from, would keep their locals alive, e.g. the executor and its DuckDB
    connection's threads, in a reference cycle with `error` that only a full garbage collection frees
    (https://github.com/ottogroup/koality/issues/943). The error each was raised while handling (its `__context__`,
    unless that's its cause) is unlinked, not cleared: a handler may still have it, with its traceback to log. Their
    types, texts and causes stay: call it after logging its traceback, and not on an error that is raised on.
    """
    current: object = error
    seen: set[int] = set()
    while isinstance(current, BaseException) and id(current) not in seen:
        seen.add(id(current))
        current.__traceback__ = None
        if current.__context__ is not current.__cause__:
            current.__context__ = None
        current = current.__cause__
    return error


class CheckError(KoalityError):
    """A check's own error, not its query's (e.g. its value isn't a number), raised from its `_check`.

    The check is then an `ERROR` whose message says the check errored, not that its query did.
    """
