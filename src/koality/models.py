# Copyright (c) 2026 koality maintainers
"""Pydantic models for koality configuration validation."""

import contextlib
import difflib
import glob
import json
import math
import os
import re
from collections.abc import Callable, Collection, Hashable, Iterable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from logging import getLogger
from pathlib import Path
from types import UnionType
from typing import Annotated, Any, ClassVar, Literal, NoReturn, Self, TypeAliasType, Union, get_args, get_origin

import duckdb
import yaml
from pydantic import (
    AfterValidator,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    PlainSerializer,
    TypeAdapter,
    ValidationError,
    ValidationInfo,
    computed_field,
    field_serializer,
    field_validator,
    model_validator,
)

from koality.exceptions import ConfigError, ConfigSyntaxError, ConfigValidationError, wrapped_error

log = getLogger(__name__)


class _YamlLoader(yaml.SafeLoader):
    """PyYAML's safe loader, with YAML 1.2's booleans and numbers.

    PyYAML follows YAML 1.1, which reads an unquoted yes/no/on/off (any case, e.g. the country code NO) as a boolean,
    12:30 as the base-60 number 750 and 010 as the octal number 8, so a filter value silently changes. In YAML 1.2,
    only true/false are booleans, 12:30 stays text and 010 is 10. Dates are still read as dates; a timestamp stays its
    text (see `_construct_timestamp`).

    A key written twice in a mapping is an error, as YAML 1.2 requires (PyYAML keeps the last one, which e.g. silently
    drops a bundle's first `checks`: https://github.com/ottogroup/koality/issues/634). A key of a merge (`<<: *base`)
    can still be written again, which overrides the merged one.
    """

    def __init__(self, stream: str) -> None:
        """Read `stream`, as PyYAML's loader does."""
        super().__init__(stream)
        # The mappings whose keys were checked, by their node's id
        self._checked_mappings: set[int] = set()
        # The nodes read to their end, by their id
        self._composed: set[int] = set()

    def compose_node(self, parent: yaml.Node | None, index: int) -> yaml.Node | None:
        """Return the next node, after checking that an alias isn't inside the node it names.

        Such a node has no end, so no configuration holds one, and reading it recursively doesn't end
        (https://github.com/ottogroup/koality/issues/814).
        """
        event = self.peek_event()
        node = super().compose_node(parent, index)
        if isinstance(event, yaml.AliasEvent) and id(node) not in self._composed:
            msg = f"found the alias {event.anchor!r} inside what it names"
            raise yaml.MarkedYAMLError(problem=msg, problem_mark=event.start_mark)
        self._composed.add(id(node))
        return node

    def flatten_mapping(self, node: yaml.MappingNode) -> None:
        """Merge the mappings of `node`'s merge keys into it, after checking that no key of its own is written twice.

        Here, as this is the first that changes a mapping's node: its merged keys come before its own, and it's
        flattened in place, e.g. as a mapping merged into another one before its own construction.

        `node`'s own keys win, then the first mapping of a merge list that has the key. Not by PyYAML's
        `flatten_mapping`, whose versions leave the merged keys in different orders
        (https://github.com/ottogroup/koality/issues/880).
        """
        if id(node) not in self._checked_mappings:
            self._checked_mappings.add(id(node))
            seen: set = set()
            for key_node, _ in node.value:
                if key_node.tag == "tag:yaml.org,2002:merge":
                    # Not a merged key, but `<<` itself can't be written twice either (`<<: [*a, *b]` merges both)
                    key_node = yaml.ScalarNode("tag:yaml.org,2002:str", "<<", key_node.start_mark)  # noqa: PLW2901
                elif key_node.tag == "tag:yaml.org,2002:value":
                    # A key `=`, which PyYAML's flattening reads as text
                    key_node.tag = "tag:yaml.org,2002:str"
                # Also keys that are equal in Python (true, 1 and 1.0), which its dict keeps one of
                key = self.construct_object(key_node, deep=True)
                try:
                    duplicate = key in seen
                except TypeError:
                    # An unhashable key, which PyYAML reports
                    continue
                if duplicate:
                    context, msg = "while constructing a mapping", f"found duplicate key {key!r}"
                    raise yaml.constructor.ConstructorError(context, node.start_mark, msg, key_node.start_mark)
                seen.add(key)
        merge = next((value for key_node, value in node.value if key_node.tag == "tag:yaml.org,2002:merge"), None)
        if merge is not None:
            own = [pair for pair in node.value if pair[0].tag != "tag:yaml.org,2002:merge"]
            node.value = self._merged([*reversed(self._mappings_to_merge(node, merge)), own])

    def _mappings_to_merge(self, node: yaml.MappingNode, merge: yaml.Node) -> list[list[tuple[yaml.Node, yaml.Node]]]:
        """Return the keys and values of each mapping that `node`'s merge key names, their own merges resolved."""
        mappings: list[Any] = merge.value if isinstance(merge, yaml.SequenceNode) else [merge]
        for mapping in mappings:
            if not isinstance(mapping, yaml.MappingNode):
                context, msg = "while constructing a mapping", f"expected a mapping for merging, but found {mapping.id}"
                raise yaml.constructor.ConstructorError(context, node.start_mark, msg, mapping.start_mark)
            self.flatten_mapping(mapping)
        return [mapping.value for mapping in mappings]

    def _merged(self, mappings: list[list[tuple[yaml.Node, yaml.Node]]]) -> list[tuple[yaml.Node, yaml.Node]]:
        """Return each key of `mappings` once, where it's first and with its last value, as a dict does.

        Kept twice, the keys of merges of merges (`<<: [*a, *a]`) would double with each level
        (https://github.com/ottogroup/koality/issues/814).
        """
        kept: dict[object, tuple[yaml.Node, yaml.Node]] = {}
        for key_node, value_node in (pair for mapping in mappings for pair in mapping):
            key: object = self.construct_object(key_node, deep=True)
            if not isinstance(key, Hashable):
                # Which PyYAML reports
                key = (id(key_node),)
            kept[key] = (kept[key][0] if key in kept else key_node, value_node)
        return list(kept.values())


_YAML_12_INT = re.compile(r"^(?:[-+]?[0-9]+|0o[0-7]+|0x[0-9a-fA-F]+)$")


def _construct_int(loader: _YamlLoader, node: yaml.ScalarNode) -> int:
    value = loader.construct_scalar(node)
    if not _YAML_12_INT.match(value):
        # Only an explicit !!int gets here (e.g. !!int 0b101): read it as YAML 1.1 did
        try:
            return loader.construct_yaml_int(node)
        except (ValueError, IndexError) as e:
            msg = f"expected an integer, found {value!r}"
            raise yaml.constructor.ConstructorError(None, None, msg, node.start_mark) from e
    if value.startswith(("0o", "0x")):
        return int(value[2:], 8 if value[1] == "o" else 16)
    return int(value)


def _construct_float(loader: _YamlLoader, node: yaml.ScalarNode) -> float:
    # Only an explicit !!float can be no number (e.g. !!float ''), which PyYAML fails with an IndexError or ValueError
    try:
        return loader.construct_yaml_float(node)
    except (ValueError, IndexError) as e:
        msg = f"expected a number, found {loader.construct_scalar(node)!r}"
        raise yaml.constructor.ConstructorError(None, None, msg, node.start_mark) from e


def _construct_bool(loader: _YamlLoader, node: yaml.ScalarNode) -> bool:
    # Only an explicit !!bool can be no boolean (e.g. !!bool maybe), which PyYAML fails with a KeyError
    try:
        return loader.construct_yaml_bool(node)
    except KeyError as e:
        msg = f"expected a boolean, found {loader.construct_scalar(node)!r}"
        raise yaml.constructor.ConstructorError(None, None, msg, node.start_mark) from e


# A timestamp as ISO 8601 writes it (and DuckDB reads it), e.g. 2024-03-20T12:00:00Z or 2024-03-20 12:00:00.5+01:00
_ISO_TIMESTAMP = re.compile(r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(\.\d+)?(Z|[+-]\d{2}(:?\d{2})?)?$")


def _construct_timestamp(loader: _YamlLoader, node: yaml.ScalarNode) -> date | str:
    """Return a YAML date as a date, an ISO timestamp as its text (e.g. 2024-03-20T12:00:00Z, not a datetime).

    A datetime's text in SQL would be Python's (`2024-03-20 12:00:00+00:00`), which a text column holding the value as
    written doesn't match (https://github.com/ottogroup/koality/issues/682). A timestamp YAML reads but ISO doesn't
    (e.g. `2024-3-5 1:00:00` or `2024-03-20 12:00:00 +01:00`) is still Python's text, which DuckDB reads.
    """
    value = loader.construct_scalar(node)
    if _ISO_TIMESTAMP.match(value):
        return value
    if not loader.timestamp_regexp.match(value):
        # Only an explicit !!timestamp can be none (e.g. !!timestamp abc), which PyYAML fails with an AttributeError
        # (https://github.com/ottogroup/koality/issues/796)
        msg = f"expected a date or timestamp, found {value!r}"
        raise yaml.constructor.ConstructorError(None, None, msg, node.start_mark)
    return loader.construct_yaml_timestamp(node)


_YAML_11_TAGS = frozenset({"tag:yaml.org,2002:bool", "tag:yaml.org,2002:int", "tag:yaml.org,2002:float"})
_YamlLoader.yaml_implicit_resolvers = {
    first: [(tag, regexp) for tag, regexp in resolvers if tag not in _YAML_11_TAGS]
    for first, resolvers in yaml.SafeLoader.yaml_implicit_resolvers.items()
}
_YamlLoader.add_implicit_resolver(
    "tag:yaml.org,2002:bool",
    re.compile(r"^(?:true|True|TRUE|false|False|FALSE)$"),
    list("tTfF"),
)
_YamlLoader.add_implicit_resolver(
    "tag:yaml.org,2002:int",
    _YAML_12_INT,
    list("-+0123456789"),
)
_YamlLoader.add_implicit_resolver(
    "tag:yaml.org,2002:float",
    re.compile(
        r"^(?:[-+]?(?:\.[0-9]+|[0-9]+(?:\.[0-9]*)?)(?:[eE][-+]?[0-9]+)?|[-+]?\.(?:inf|Inf|INF)|\.(?:nan|NaN|NAN))$",
    ),
    list("-+.0123456789"),
)
_YamlLoader.add_constructor("tag:yaml.org,2002:int", _construct_int)
_YamlLoader.add_constructor("tag:yaml.org,2002:float", _construct_float)
_YamlLoader.add_constructor("tag:yaml.org,2002:bool", _construct_bool)
_YamlLoader.add_constructor("tag:yaml.org,2002:timestamp", _construct_timestamp)


def yaml_list_of_scalars(text: str) -> list[str] | None:
    """Return the text of each item of `text` if it's YAML's list of scalars (e.g. `[a, "b, c"]`), None otherwise.

    Examples:
        >>> yaml_list_of_scalars('[a, "b, c", 1]')
        ['a', 'b, c', '1']
        >>> yaml_list_of_scalars("[a, [b]]") is None
        True

    """
    try:
        node = yaml.compose(text, Loader=_YamlLoader)
    except (yaml.YAMLError, RecursionError):
        return None
    if isinstance(node, yaml.SequenceNode) and all(isinstance(item, yaml.ScalarNode) for item in node.value):
        return [item.value for item in node.value]
    return None


def load_yaml(text: str, path: Path | str | None = None) -> Any:  # noqa: ANN401
    r"""Parse YAML text as koality reads configurations: safely, with YAML 1.2's booleans and numbers.

    Only true/false are booleans; an unquoted yes/no/on/off (e.g. the country code NO) stays text, as does 12:30, and
    010 is the number 10 (see `_YamlLoader`). A syntax error is located in `path`, the file the text was read from,
    rather than in "<unicode string>" (https://github.com/ottogroup/koality/issues/661).

    Examples:
        >>> load_yaml("country: NO\nflag: true\ntime: 12:30\ncode: 010")
        {'country': 'NO', 'flag': True, 'time': '12:30', 'code': 10}
        >>> load_yaml("day: 2024-03-20\nat: 2024-03-20T12:00:00Z")
        {'day': datetime.date(2024, 3, 20), 'at': '2024-03-20T12:00:00Z'}

    """
    try:
        # Its Reader rejects a control character at once
        loader = _YamlLoader(text)
    except yaml.reader.ReaderError as e:
        if path is not None:
            e.name = str(path)
        raise
    if path is not None:
        loader.name = str(path)
    try:
        return loader.get_single_data()
    except yaml.MarkedYAMLError as e:
        if e.context == "while scanning an alias":
            # E.g. a CountCheck's check_column: * without its quotes
            e.note = 'Hint: YAML reads an unquoted * as an alias (*name); quote it, e.g. check_column: "*"'
        raise
    except RecursionError:
        # PyYAML reads nested YAML recursively (https://github.com/ottogroup/koality/issues/796)
        raise yaml.MarkedYAMLError(problem="it's nested too deeply", problem_mark=loader.get_mark()) from None
    finally:
        loader.dispose()


def include_bundles(data: object, path: Path | str | None = None, *, include_outside: bool = False) -> dict[int, Path]:
    """Append the bundles of the files a configuration's `include` names to its `check_bundles`, and remove `include`.

    `data` is the configuration read from the file at `path` (see `load_yaml`). `include` is a path or glob pattern
    (`**` for any subdirectories), or a list of them, relative to `path`'s directory (the current directory without
    `path`). Each pattern's files are taken in sorted order, after the configuration's own bundles; a file matched
    twice, or the configuration's own file, is read once, resp. not at all. An included file holds a bundle (a
    mapping, as an item of `check_bundles`) or a list of bundles; it can't include files itself. The included
    bundles take the configuration's defaults as its own bundles do, and are validated with them: their names must
    differ from all others (https://github.com/ottogroup/koality/issues/541).

    An included file must be in that directory or a subdirectory of it, also once symlinks are resolved, unless
    `include_outside` (`--include-outside`): a path elsewhere is an error, a glob's match through a symlink out of it
    left out, whether or not its file exists. So validating a configuration someone else wrote (e.g. a pull request's)
    reads only its own tree, not a file such as a credential the runner can read; and an error of an included file
    that isn't YAML or doesn't look like bundles (see `_no_bundle`) doesn't quote its text, which may be such a file's
    in that tree, e.g. `.git/config` (https://github.com/ottogroup/koality/issues/777).

    Returns:
        The file of each included bundle, by its index in `check_bundles`.

    Raises:
        ConfigError: If `include` isn't a path or a list of them, a pattern matches no file or one outside the
            directory (without `include_outside`), or an included file isn't YAML or holds no bundle; a `ValueError`
            too, as it was raised before (https://github.com/ottogroup/koality/issues/693).
        OSError: If an included file can't be read.

    """
    if not isinstance(data, dict) or "include" not in data:
        return {}
    files = _included_files(data.pop("include"), path, include_outside=include_outside)
    if not files and data.get("check_bundles") is None:
        # Reported as missing, rather than a configuration without checks
        return {}
    bundles = data.get("check_bundles")
    bundles = list(bundles) if isinstance(bundles, list) else [] if bundles is None else bundles
    if not isinstance(bundles, list):
        # Left for the validation to report
        return {}
    sources: dict[int, Path] = {}
    for file in files:
        try:
            content = load_yaml(file.read_text(encoding="utf-8"), file)
        except (yaml.YAMLError, ValueError) as e:
            msg = f"Included file '{file}' is invalid: {_yaml_problem(e)}"
            # Not chained to PyYAML's error, which quotes the file's line (e.g. in a traceback)
            raise ConfigError(msg) from None
        if not (isinstance(content, dict) and content) and not (isinstance(content, list) and content):
            msg = f"Included file '{file}' holds no bundle: expected a bundle (a mapping) or a list of bundles"
            raise ConfigError(msg)
        for index, bundle in enumerate(content if isinstance(content, list) else [content]):
            if problem := _no_bundle(bundle):
                item = f" {index}" if isinstance(content, list) else ""
                msg = (
                    f"Included file '{file}' holds no bundle{item}: {problem} (What the file says isn't quoted, as "
                    "it may be no file of koality's.)"
                )
                raise ConfigError(msg)
            sources[len(bundles)] = file
            bundles.append(bundle)
    data["check_bundles"] = bundles
    return sources


def _no_bundle(bundle: object) -> str | None:  # noqa: PLR0911 - a return per reason
    """Return why an included file's `bundle` isn't recognizably one, without quoting it; None if it is.

    It is with a bundle's keys alone, a name and a check of a known check_type, or else (its checks may take the
    global defaults' check_type, or it has none) with known options alone. The validation's errors quote a bundle's
    names and keys, which a file that isn't koality's (e.g. JSON credentials in the configuration's tree) mustn't get
    to (https://github.com/ottogroup/koality/issues/794).
    """
    if not isinstance(bundle, dict):
        return "expected a bundle (a mapping) or a list of bundles."
    if unknown := [str(key) for key in bundle if key not in _CheckBundle.model_fields]:
        return f"a bundle has only the keys name, defaults and checks.{_any_close(unknown, _CheckBundle.model_fields)}"
    if not isinstance(bundle.get("name"), str):
        return "its name is missing, or isn't text."
    checks, defaults = bundle.get("checks"), bundle.get("defaults")
    if not isinstance(checks, list):
        return "its checks are missing, or aren't a list."
    levels = [level for level in (defaults, *checks) if isinstance(level, dict)]
    types = [level["check_type"] for level in levels if level.get("check_type") is not None]
    if any(isinstance(check_type, str) and check_type in _CHECK_MODELS_BY_TYPE for check_type in types):
        return None
    if types:
        names = [name for name in _CHECK_MODELS_BY_TYPE if name not in DEPRECATED_CHECK_TYPES]
        close = _any_close([check_type for check_type in types if isinstance(check_type, str)], names)
        return f"none of its checks has a known check_type.{close} (All check types: {CHECKS_URL})"
    if len(levels) < len(checks) + (defaults is not None):
        return "its defaults or a check isn't a mapping."
    options = {"alerts"}.union(*(model.model_fields for model in _CHECK_MODELS_BY_TYPE.values()))
    if unknown := [str(key) for level in levels for key in level if key not in options]:
        return f"it has no check_type, and an option koality doesn't know.{_any_close(unknown, options)}"
    return None


def _any_close(names: list[str], valid: Iterable[str]) -> str:
    """Return " Did you mean '<valid name>'?" for the first of `names` close to a `valid` one, "" if none is."""
    return next((hint for name in names if (hint := _did_you_mean(name, valid))), "")


def _included_files(  # noqa: C901
    patterns: object,
    path: Path | str | None,
    *,
    include_outside: bool,
) -> list[Path]:
    """Return the files `include` (`patterns`) names, relative to the directory of `path`; see `include_bundles`."""
    patterns = [patterns] if isinstance(patterns, str) else patterns or []
    if not (
        isinstance(patterns, list)
        and all(isinstance(pattern, str) and pattern.strip() and "\0" not in pattern for pattern in patterns)
    ):
        msg = "include takes a file's path or a glob pattern, or a list of them, relative to the configuration's file"
        raise ConfigError(msg)
    directory = Path(path).parent if path is not None else Path()
    own = _file_identity(Path(path)) if path is not None else None
    seen: set[object] = set()
    files: list[Path] = []
    # With its symlinks resolved (https://github.com/ottogroup/koality/issues/777)
    root = Path(os.path.realpath(directory))
    absolute = Path(os.path.normpath(directory.absolute()))

    left_out: set[Path] = set()

    def inside(file: Path) -> bool:
        # Its resolved path (also of a symlink loop, which `Path.resolve` raises on), whether or not it exists
        return include_outside or Path(os.path.realpath(file)).is_relative_to(root)

    def matched_inside(file: Path) -> bool:
        # Of one a pattern matches by its name, or a symlink `**` finds: if outside, warned of
        if inside(file):
            return True
        if file not in left_out:
            left_out.add(file)
            # Its checks, if any, don't run (https://github.com/ottogroup/koality/issues/870); whether or not it exists
            log.warning(
                "include leaves out %r, a symlink out of the configuration's directory; --include-outside reads it, if "
                "you trust the configuration",
                str(file),
            )
        return False

    def is_file(file: Path) -> bool:
        # Not a file outside the directory a pattern matches through a symlink in it, as if it weren't there: an error
        # (e.g. without permission) would tell whether it exists
        return inside(file) and file.is_file()

    for pattern in patterns:
        literal = directory / pattern
        # A path (e.g. ../x.yaml, an absolute one, a symlink out of the directory) whether or not its file exists; a
        # pattern's part before its first wildcard likewise, and its rest mustn't go up (e.g. */../x.yaml, which may
        # list a directory outside), before the file system is read
        parts = Path(pattern).parts
        fixed = next((index for index, part in enumerate(parts) if glob.has_magic(part)), len(parts))
        if not include_outside and (
            not inside(directory.joinpath(*parts[:fixed]))
            or ".." in parts[fixed:]
            or _detours(directory, parts[:fixed], (absolute, root))
        ):
            _refuse_outside(pattern, directory)
        start = directory.joinpath(*parts[:fixed])
        found = _matches(start, parts[fixed:], inside, matched_inside) if fixed < len(parts) else []
        matched = [file for file in sorted(found, key=str) if matched_inside(file) and file.is_file()]
        if not matched and is_file(literal):
            # A path with glob's special characters, e.g. bundles/[eu].yaml
            matched = [literal]
        # Without the configuration's own file, which e.g. *.yaml matches
        matched = [file for file in matched if _file_identity(file) != own]
        if not matched:
            msg = f"include {pattern!r} matches no file in {str(directory)!r}"
            raise ConfigError(msg)
        for file in matched:
            if (identity := _file_identity(file)) not in seen:
                seen.add(identity)
                files.append(file)
    return files


def _matches(
    start: Path,
    parts: tuple[str, ...],
    inside: Callable[[Path], bool],
    matched_inside: Callable[[Path], bool],
) -> list[Path]:
    """Return what a glob pattern's `parts` match below the directory `start`, as `glob.glob(recursive=True)` does.

    But each directory once per part, however many symlinks lead to it, and only those `inside` (one a part matches or
    a symlink `**` finds: `matched_inside`, which notes it if it isn't): `glob.glob` follows a symlink cycle until its
    paths get too long, and a symlink to / through the whole file system
    (https://github.com/ottogroup/koality/issues/795).
    """
    if parts[-1] == "**":
        # As glob: the files at any depth
        parts = (*parts, "*")
    directories = [start] if _is_directory(start) else []
    for part in parts[:-1]:
        if part == "**":
            directories = _with_subdirectories(directories, inside, matched_inside)
            continue
        found: dict[object, Path] = {}
        for directory in directories:
            for name in sorted(glob.glob(part, root_dir=directory)):  # noqa: PTH207 (root_dir)
                if matched_inside(path := directory / name) and _is_directory(path):
                    found.setdefault(_file_identity(path), path)
        directories = list(found.values())
    return [
        directory / name
        for directory in directories
        for name in glob.glob(parts[-1], root_dir=directory)  # noqa: PTH207 (root_dir)
    ]


def _is_directory(path: Path) -> bool:
    """Return whether `path` is a directory; not an error where it can't be told (as `Path.is_dir` before 3.14)."""
    return os.path.isdir(path)  # noqa: PTH112


def _with_subdirectories(
    directories: list[Path],
    inside: Callable[[Path], bool],
    matched_inside: Callable[[Path], bool],
) -> list[Path]:
    """Return `directories` and all directories below them, hidden ones but for `directories` left out (as glob's **).

    Each once, and a symlink's only if `inside` (see `_matches`); one that isn't is noted (`matched_inside`), as a
    pattern's other parts note one, whatever it points to (https://github.com/ottogroup/koality/issues/916).
    """
    found: dict[object, Path] = {}
    # In the order of their paths, so that a directory is found by the first of the paths to it
    left = directories[::-1]
    while left:
        directory = left.pop()
        if (identity := _file_identity(directory)) in found:
            continue
        found[identity] = directory
        below: list[Path] = []
        # Without one that can't be read, as glob
        with contextlib.suppress(OSError), os.scandir(directory) as entries:
            for entry in entries:
                if entry.name.startswith("."):
                    continue
                path = directory / entry.name
                linked = entry.is_symlink() or entry.is_junction()
                if linked and not inside(path):
                    # Whatever it points to, which isn't read
                    matched_inside(path)
                elif _is_directory(path) if linked else entry.is_dir():
                    below.append(path)
        left += sorted(below, reverse=True)
    return list(found.values())


def _detours(directory: Path, parts: tuple[str, ...], bases: tuple[Path, ...]) -> bool:
    """Return whether a path's `parts` go up (`..`) out of a directory outside `directory` and its parents.

    E.g. ../outside/../dqm/x.yaml, whose file the OS finds only if ../outside exists
    (https://github.com/ottogroup/koality/issues/777). `bases`: the directory as written and resolved.
    """
    for index, part in enumerate(parts):
        if part == "..":
            written = Path(os.path.normpath(directory.joinpath(*parts[:index]).absolute()))
            if not any(written.is_relative_to(base) or base.is_relative_to(written) for base in bases):
                return True
    return False


def _refuse_outside(pattern: str, directory: Path) -> NoReturn:
    """Raise a ConfigError: `pattern` names a path outside `directory` (not the path, whose file may be outside)."""
    msg = (
        f"include {pattern!r} names a path outside {str(directory)!r} (or a symlink out of it, or .. after a "
        "wildcard): an included file must be in the configuration's directory or below, unless allowed with "
        "--include-outside (include_outside=True in Python)"
    )
    raise ConfigError(msg)


def _yaml_problem(error: Exception) -> str:
    """Return an included file's YAML error with its line and column, but without its text's quotes.

    Neither PyYAML's quote of the line, nor what its message quotes of the file (e.g. a key written twice): it may be
    a file such as `.git/config` (https://github.com/ottogroup/koality/issues/777).
    """
    if isinstance(error, UnicodeDecodeError):
        return f"it isn't UTF-8 text (position {error.start})"
    if isinstance(error, yaml.reader.ReaderError):
        return f"it has a character YAML doesn't allow (position {error.position})"
    if not isinstance(error, yaml.MarkedYAMLError):
        return _QUOTED.sub(_redacted, str(error))
    # A key written twice, which a non-text one is written without quotes of (e.g. 123)
    problem = re.sub(r"^(found duplicate key) .*", r"\1", error.problem or "", flags=re.DOTALL)
    text = "; ".join(part for part in (error.context, problem) if part)
    mark = error.problem_mark or error.context_mark
    where = f" (line {mark.line + 1}, column {mark.column + 1})" if mark else ""
    # koality's own hint (see `load_yaml`)
    note = f"\n{error.note}" if isinstance(getattr(error, "note", None), str) else ""
    return _QUOTED.sub(_redacted, text) + where + note


# A quoted part of a message, e.g. of a repr()
_QUOTED = re.compile(r"'(?:[^'\\]|\\.)*'|\"(?:[^\"\\]|\\.)*\"")


# PyYAML's names of its tokens, which its errors quote, e.g. "but found '<scalar>'"
_YAML_TOKEN = re.compile(
    r"<(?:directive|document start|document end|stream start|stream end|block sequence start|block mapping start"
    r"|block end|flow sequence start|flow mapping start|block entry|alias|anchor|tag|scalar)>",
)


def _redacted(quoted: re.Match[str]) -> str:
    """Return a quoted part of a YAML error as `'...'`, but PyYAML's token (e.g. `'<stream end>'`) or a character."""
    text = quoted[0][1:-1]
    return quoted[0] if _YAML_TOKEN.fullmatch(text) or re.fullmatch(r"\\?.", text) else "'...'"


def _file_identity(file: Path) -> object:
    """Return what tells `file` apart from other files: its device and inode, else its resolved path.

    Not the path alone, which spells a file in several ways on a case-insensitive file system (macOS's default:
    `Checks.yaml` for `checks.yaml`), as does a hard link anywhere (https://github.com/ottogroup/koality/issues/640).
    """
    try:
        stat = file.stat()
    except OSError:
        return file.resolve()
    # A file system without inodes reports 0
    return (stat.st_dev, stat.st_ino) if stat.st_ino else file.resolve()


def included_bundles_note(error: ValidationError, data: object, sources: Mapping[int, Path]) -> str:
    """Return the files of the included bundles (`sources`, see `include_bundles`) an error of `data` is about.

    Those of its locations' `check_bundles` indices, and those its messages name as a bundle; empty if there are none.
    """
    locations = [details["loc"] for details in error.errors()]
    indices = {loc[1] for loc in locations if loc[:1] == ("check_bundles",) and len(loc) > 1}
    text = str(error)
    bundles = data.get("check_bundles") if isinstance(data, dict) else None
    lines = []
    for index, file in sorted(sources.items()):
        bundle = bundles[index] if isinstance(bundles, list) and index < len(bundles) else None
        name = bundle.get("name") if isinstance(bundle, dict) else None
        # As the messages name a bundle, e.g. "bundle 'orders'" or "both named 'orders'"
        named = isinstance(name, str) and any(
            f"{word} {quoted}" in text for word in ("bundle", "named") for quoted in (repr(name), f"'{name}'")
        )
        if index in indices or named:
            lines.append(f"  check_bundles.{index}" + (f" ({name!r})" if isinstance(name, str) else "") + f": {file}")
    return "\n".join(["Bundles from included files:", *lines]) if lines else ""


# Supported SQL comparison operators
FilterOperator = Literal["=", "!=", "<", ">", "<=", ">=", "IN", "NOT IN", "LIKE", "NOT LIKE"]

# Filter types
FilterType = Literal["date", "identifier", "other"]

# Filter value types - single values or lists for IN/NOT IN operators, None for IS NULL. bool is listed so that
# true/false stay booleans (written TRUE/FALSE) rather than becoming 1/0, which BigQuery can't compare with a BOOL;
# date so that an unquoted YAML date stays one, not a midnight datetime (https://github.com/ottogroup/koality/issues/432)
FilterValue = str | bool | int | float | date | datetime | list[str | bool | int | float | date | datetime] | None

# Identifier column naming options for result output
# - "identifier": outputs "column=value" format (e.g., "shop_code=EC0601"; "shop_code!=EC0601", "shop_code IN (A, B)"
#   with another operator, see `koality.utils.identifier_name`)
# - "filter_name": uses the filter name as column header (e.g., "shop_id")
# - "column_name": uses the database column name as header (e.g., "shop_code")
IdentifierFormat = Literal["identifier", "filter_name", "column_name"]

#: A DuckDB type a `cast` converts a column to: its name (of one or more words, e.g. TIMESTAMP WITH TIME ZONE), with
#: parameters (e.g. DECIMAL(18, 2)) and list brackets, and nothing else, which would end the SQL it's written in
CAST_TYPE_PATTERN = re.compile(r"[A-Za-z_]\w*(?: [A-Za-z_]\w*)*(?: ?\( ?\d+(?: ?, ?\d+)? ?\))?(?:\[\d*\])*")
CastType = Annotated[str, Field(pattern=rf"^{CAST_TYPE_PATTERN.pattern}$")]

# Fixed fields of a check result (the identifier field is named per identifier_format)
RESULT_FIELDS = frozenset(
    {
        "DATE",
        "METRIC_NAME",
        "TABLE",
        "COLUMN",
        "VALUE",
        "LOWER_THRESHOLD",
        "UPPER_THRESHOLD",
        "RESULT",
        "INSERT_TIMESTAMP",
    },
)


def _not_a_bool(value: Any) -> Any:  # noqa: ANN401
    """Reject a boolean where a number is expected, which pydantic takes as 1 or 0 (e.g. `upper_threshold: true`)."""
    if isinstance(value, bool):
        msg = f"expected a number, not {value!r}"
        raise ValueError(msg)  # noqa: TRY004 (pydantic reports a ValueError as a validation error)
    return value


# Appended to a number's Annotated metadata (after its Field), so that `true` or `false` is an error, not 1 or 0
NotABool = BeforeValidator(_not_a_bool)


#: The most distinct values an identifier filter's `each` with `value: "*"` takes by default (`max_identifiers`)
DEFAULT_MAX_IDENTIFIERS = 100


# As a field reads a boolean
_BOOL = TypeAdapter(bool)


class OverwrittenFilterValue(str):
    """A filter's value as an overwrite (`-o`) gives it: text, which a filter that takes a list reads as one.

    A filter with `each` or the operator IN/NOT IN, as a check's filter is merged from the defaults, reads a YAML list
    (`[A, C]`) as its values (each item as its text, as `-o` gives a value); a comma outside of one is an error there,
    as it may separate values or be part of one. Any other filter reads the text as written
    (https://github.com/ottogroup/koality/issues/763).

    The configuration's `variables` are substituted in the values read, as in a list of the configuration's file: a
    variable's value isn't read as YAML (https://github.com/ottogroup/koality/issues/855).
    """

    __slots__ = ("variables", "written")

    written: str
    variables: Mapping[str, str]

    def __new__(cls, text: str, written: str | None = None, variables: Mapping[str, str] | None = None) -> Self:
        """Return the value `text`, which has the values of the `variables` in the text `written` as the overwrite."""
        value = super().__new__(cls, text)
        value.written = text if written is None else written
        value.variables = variables or {}
        return value

    def _listed(self) -> list[str] | None:
        """Return the items of the YAML list it's written as, with the variables' values; None if it isn't one."""
        if not self.variables:
            return yaml_list_of_scalars(self.written)
        # A placeholder's braces are YAML's, unless quoted
        marked = VARIABLE_PATTERN.sub("\ue000\\1\ue001", self.written)
        items = yaml_list_of_scalars(marked)
        return items and [re.sub("\ue000(\\w+)\ue001", lambda name: self.variables[name[1]], item) for item in items]

    def read(self, settings: Mapping[str, object], *, strict: bool = True) -> str | list[str]:
        """Return the value as the filter of `settings` (its other fields) takes it.

        Not `strict`, of the defaults' filter, whose each or operator a check may change (e.g. `each: false`, or
        `drop_filters`): a value it can't read is the text or the list of it, and its checks' filters refuse it.
        """
        operator = settings.get("operator")
        try:
            # As the field reads it, also as an overwrite gives it (e.g. "true")
            each = _BOOL.validate_python(settings.get("each", False))
        except ValidationError:
            each = False
        in_list = isinstance(operator, str) and operator.strip().upper() in ("IN", "NOT IN")
        takes_list = each or in_list
        value = str(self)
        # A check's `each: false` reads a list as one result over all values (as IN), and a single value as it is
        listing = takes_list or ("each" in settings and operator in (None, "="))
        if (text := self.written.strip()).startswith("[") and text.endswith("]") and listing:
            if (listed := self._listed()) is not None:
                return listed
            if strict and takes_list:
                msg = f"the value {self.written!r} from -o isn't a YAML list of values, e.g. [A, B]"
                raise ValueError(msg)
        elif "," in self.written and strict and takes_list:
            listed_text = ", ".join(json.dumps(part.strip()) for part in self.written.split(","))
            msg = (
                f"the value {self.written!r} from -o is ambiguous: the filter takes a list of values (each or IN), and "
                f"a comma may separate them or be part of one; write them as a YAML list, [{listed_text}], or one "
                f"value with a comma quoted in one, [{json.dumps(self.written)}]"
            )
            raise ValueError(msg)
        # One value: of IN or NOT IN, the list of it (not of none, which they refuse); of each, one result
        return [value] if in_list and value else value


class FilterConfig(BaseModel):
    """Configuration for a single filter.

    Example:
        ```yaml
        filters:
          partition_date:
            column: BQ_PARTITIONTIME
            value: yesterday-2  # 2 days before yesterday
            type: date
          shop_id:
            column: shopId
            value: EC0601
            type: identifier
          created_at:
            column: created_date
            value: today+1  # tomorrow
            parse_as_date: true  # parses date but doesn't count as the "date" filter
          revenue:
            column: total_revenue
            value: 1000
            operator: ">="
        ```

    Attributes:
        column: The database column name to filter on.
        value: The filter value (can be any type, will be converted to string in SQL).
            For IN/NOT IN operators, use a list of values.
            For date filters, supports relative dates like "today", "yesterday",
            and offsets like "yesterday-2" or "today+1".
        operator: SQL comparison operator. Defaults to "=" (equality).
        type: Filter type - "date" for date filters (used for rolling checks),
            "identifier" for identifier filters (e.g., shop_id),
            "other" for regular filters. Only one "date" and one "identifier" type
            filter is allowed per configuration.
            When type="date", the value is automatically parsed as a date.
        parse_as_date: If True, the value will be parsed as a date even for type="other".
            Useful for filters that need date parsing but aren't the primary date filter.
        each: For an identifier filter, one result per value of `value` (a list, operator "=" or "IN"): the check
            runs once per value, as if written once per value, each with that value alone as its identifier
            (https://github.com/ottogroup/koality/issues/538). With `value: "*"`, one result per distinct value of
            the column in the checked day's rows, NULL as a value of its own (`shop=NULL`).
        max_identifiers: The most distinct values `each` with `value: "*"` takes (default 100): with more, the check
            gives one `ERROR` result naming how many there are.
        format: For the date filter, how its column holds its day, if not as a date, timestamp or ISO text: a
            strptime format of its text or integer (e.g. "%Y%m%d" for 20240105), or "epoch_s" / "epoch_ms" for
            seconds / milliseconds since 1970 (https://github.com/ottogroup/koality/issues/686).

    """

    model_config = ConfigDict(extra="forbid")

    column: str | None = None
    value: FilterValue = None
    operator: FilterOperator = "="
    type: FilterType = "other"
    parse_as_date: bool = False
    each: bool = False
    max_identifiers: Annotated[int, Field(ge=1), NotABool] = DEFAULT_MAX_IDENTIFIERS
    format: str | None = None

    @model_validator(mode="before")
    @classmethod
    def read_overwritten_value(cls, data: object) -> object:
        """Read a value an overwrite gave as this filter takes it (`OverwrittenFilterValue`), its fields known."""
        if isinstance(data, Mapping) and isinstance(value := data.get("value"), OverwrittenFilterValue):
            return {**data, "value": value.read(data)}
        return data

    @model_validator(mode="after")
    def validate_operator_value_combination(self) -> Self:
        """Validate that operator and value type are compatible.

        Skips validation when value is None with default operator, as this
        indicates a partial filter in defaults that will be completed later.
        """
        # Skip validation for partial filters (value not set, using default operator)
        if self.value is None and self.operator == "=":
            return self

        if self.each:
            # A value per result: a list, or one value (e.g. from `-o`), with "=" or "IN" alike
            if self.operator not in ("=", "IN"):
                msg = (
                    f'each takes the operator "=" or "IN" (a result per value), not {self.operator!r}: '
                    "set each: false for one result of the filter"
                )
                raise ValueError(msg)
        elif self.value is None:
            if self.operator not in ("=", "!="):
                msg = f"None/null values can only be used with = or != operators, got: {self.operator}"
                raise ValueError(msg)
        elif isinstance(self.value, list):
            if self.operator == "=" and "each" in self.model_fields_set:
                # A check's `each: false` of a filter of listed values with `each` (in the defaults): one result over
                # all of them, as with IN (https://github.com/ottogroup/koality/issues/538)
                self.operator = "IN"
            elif self.operator not in ("IN", "NOT IN"):
                msg = f"List values can only be used with IN/NOT IN operators, got: {self.operator}"
                raise ValueError(msg)
        elif self.operator in ("IN", "NOT IN"):
            msg = f"IN/NOT IN operators require a list value, got: {type(self.value).__name__}"
            raise ValueError(msg)
        return self


def _not_nan(value: float) -> float:
    """Reject NaN, which passes no comparison: a NaN threshold fails the check whatever its value."""
    if math.isnan(value):
        msg = "expected a number or (-)infinity, not NaN"
        raise ValueError(msg)
    return value


def is_nan_bound(value: object) -> bool:
    """Return whether a RangeRatioCheck bound is NaN: a float or Decimal NaN, or text DuckDB casts to NaN.

    The text is e.g. YAML's plain `nan`, or a value from `--overwrites`; DuckDB also reads "+nan", "-nan" and "nan()".
    """
    if isinstance(value, Decimal):
        return value.is_nan()
    if isinstance(value, str):
        return re.fullmatch(r"[+-]?nan(\(\w*\))?", value.strip(), re.IGNORECASE) is not None
    return isinstance(value, float) and math.isnan(value)


def _json_threshold(value: float) -> float | str:
    """Return an open threshold (-inf, inf) as JSON's "-Infinity" or "Infinity", which reads back as one.

    Not as null, pydantic's default, which a threshold isn't (https://github.com/ottogroup/koality/issues/690).
    """
    return value if math.isfinite(value) else str(value).replace("inf", "Infinity")


# A threshold: a number, or -inf (lower) / inf (upper) for an open side
Threshold = Annotated[
    float,
    NotABool,
    AfterValidator(_not_nan),
    PlainSerializer(_json_threshold, when_used="json"),
]

# A number of days of a check's window; a string such as "7" from `--overwrites` is the number
NumberOfDays = Annotated[int, Field(ge=1), NotABool]

# A column check's window_days ends on the date filter's day (https://github.com/ottogroup/koality/issues/479)
WINDOW_NEEDS_A_DAY = (
    "window_days needs a filter with type 'date' of one day (operator '=', with column and value): the window is that "
    "day and the days before it"
)

# Type alias for filters dict
FilterDict = dict[str, Annotated[FilterConfig, Field(default_factory=FilterConfig)]]


@dataclass
class DatabaseProvider:
    """Data class representing a DuckDB database provider connection."""

    database_name: str
    database_oid: int
    path: str
    comment: str | None
    tags: dict
    internal: bool
    type: str
    readonly: bool
    encrypted: bool
    cipher: str | None
    options: dict[str, str] | None = None


type CHECK = (
    _NullRatioCheck
    | _RegexMatchCheck
    | _ValuesInSetCheck
    | _RollingValuesInSetCheck
    | _ValueSetCheck
    | _DuplicateCheck
    | _DistinctRatioCheck
    | _CountCheck
    | _AverageCheck
    | _MaxCheck
    | _MinCheck
    | _SumCheck
    | _StddevCheck
    | _QuantileCheck
    | _StringLengthCheck
    | _RangeRatioCheck
    | _OccurrenceCheck
    | _MatchRateCheck
    | _RelCountChangeCheck
    | _RelChangeCheck
    | _IqrOutlierCheck
    | _FreshnessCheck
    | _LagCheck
    | _DateGapCheck
    | _CustomSqlCheck
    | _ConditionCheck
    | _ReconciliationCheck
    | _DriftCheck
    | _SchemaCheck
    | _RowDiffCheck
)


def _read_leniently(spec: object) -> object:
    """Return a defaults' filter `spec` with a value an overwrite gave read as its own fields take it, not strictly."""
    if isinstance(spec, OverwrittenFilterValue):
        return str(spec)
    if isinstance(spec, Mapping) and isinstance(value := spec.get("value"), OverwrittenFilterValue):
        return {**spec, "value": value.read(spec, strict=False)}
    return spec


class _Defaults(BaseModel):
    filters: dict[str, FilterConfig] = Field(default_factory=dict)

    @model_validator(mode="before")
    @classmethod
    def read_overwritten_values(cls, data: object) -> object:
        """Read the values an overwrite gave the defaults' filters leniently (`OverwrittenFilterValue.read`).

        Also those of `filters_left` and `filters_right`, which the defaults keep as they are for the checks. A check's
        own filters, merged from the defaults, read them strictly (`FilterConfig`).
        """
        if issubclass(cls, _Check) or not isinstance(data, Mapping):
            return data
        return {
            **data,
            **{
                key: {name: _read_leniently(spec) for name, spec in data[key].items()}
                for key in ("filters", "filters_left", "filters_right")
                if isinstance(data.get(key), Mapping)
            },
        }

    @model_validator(mode="after")
    def validate_single_type_filters(self) -> Self:
        """Validate that there is at most one filter with type='date' and one with type='identifier'."""
        date_filters = [name for name, cfg in self.filters.items() if cfg.type == "date"]
        if len(date_filters) > 1:
            msg = f"Only one filter with type='date' is allowed, found: {date_filters}"
            raise ValueError(msg)
        identifier_filters = [name for name, cfg in self.filters.items() if cfg.type == "identifier"]
        if len(identifier_filters) > 1:
            msg = f"Only one filter with type='identifier' is allowed, found: {identifier_filters}"
            raise ValueError(msg)
        return self


class DiagnosticsConfig(BaseModel):
    """What a failed check reports about its data, e.g. the most frequent values that aren't in a set.

    Diagnostics run one extra query, on the check's data, only when the check fails. They appear in the failure
    message (so in the log and the `log_path` file) and as `DIAGNOSTICS` in the result, but not in `result_table`.
    `diagnostics: false` turns them off.
    """

    model_config = ConfigDict(extra="forbid")

    #: Whether a failed check runs its diagnostics query
    enabled: bool = True
    #: How many values (e.g. the most frequent offending ones) diagnostics list
    sample_size: Annotated[int, Field(ge=1, le=1000), NotABool] = 10
    #: Columns identifying a row (e.g. `[order_id]`): a failed check whose rows fail one by one (e.g. a NULL in a
    #: NullRatioCheck) also lists the keys of up to `sample_size` failing rows
    #: (https://github.com/ottogroup/koality/issues/236)
    key_columns: list[str] | None = Field(default=None, min_length=1)

    @field_validator("key_columns")
    @classmethod
    def key_columns_name_columns(cls, value: list[str] | None) -> list[str] | None:
        """Reject a blank key column and `*`, which would fetch all columns and name none."""
        if value and any(column.strip() in ("", "*") for column in value):
            msg = "key_columns must name columns, e.g. [order_id], not a blank or *"
            raise ValueError(msg)
        return value


# `recovered`: a check that passes after its last result failed or errored
# (https://github.com/ottogroup/koality/issues/630)
AlertResult = Literal["fail", "error", "warn", "recovered"]


def _all_alert_results() -> list[AlertResult]:
    return ["fail", "error", "warn"]


def alert_url_problem(url: str, *, guess: bool = True) -> str | None:
    """Return why an alert can't be sent to `url`, without repeating it (it holds a secret), or None.

    With `guess`, also an @ that looks like the end of a user or password with an unencoded ?, # or /, which a valid
    URL may have too; the config's validation leaves that guess to sending, so that it fails only that alert.

    Examples:
        >>> alert_url_problem("https://hooks.example/T0/SECRET") is None
        True
        >>> alert_url_problem("https://hooks.example/x?to=ops@example.com") is None
        True
        >>> alert_url_problem("https://ci:12?SECRET@hooks.example/x") is None
        False

    """
    import urllib.parse  # noqa: PLC0415

    if any(ord(char) < 0x20 or ord(char) == 0x7F for char in url):  # noqa: PLR2004
        # urlsplit drops \t, \r and \n, so it couldn't be masked (https://github.com/ottogroup/koality/issues/418)
        return "its URL contains a control character (e.g. a line break)"
    try:
        parts = urllib.parse.urlsplit(url)
        # Raises for a port that isn't a number, e.g. of a password with an unencoded ? (https://ci:pa?ss@host)
        parts.port  # noqa: B018
    except ValueError:
        # urlsplit's error may repeat the netloc, e.g. a user:password@ (https://github.com/ottogroup/koality/issues/417)
        return "its URL isn't a valid URL"
    if parts.scheme not in ("http", "https") or not parts.hostname:
        return "its URL isn't an http(s) URL"
    # A guess: https://ci:12?SECRET@host/x is valid, sent to host ci; a host with a dot is taken for a host
    # (https://github.com/ottogroup/koality/issues/461)
    # Also the fragment: it isn't sent, but the request goes to the user's name as its host
    if guess and "@" in parts.path + parts.query + parts.fragment and not _a_host_name(parts.hostname):
        return (
            "its URL has an @ after a host without a dot, as of a user or password with an unencoded ?, # or /: "
            "percent-encode them (%3F, %23, %2F), or an @ after the host (%40)"
        )
    return None


def _a_host_name(host: str) -> bool:
    """Return whether `host` (of a URL) is a host's name, with a dot, localhost or an IP, rather than e.g. a user's."""
    import ipaddress  # noqa: PLC0415

    if "." in host or host == "localhost":
        return True
    try:
        ipaddress.ip_address(host)
    except ValueError:
        return False
    return True


class AlertConfig(BaseModel):
    """Where to send an alert when checks of a run fail or error: a Slack or Microsoft Teams channel, or a webhook.

    An alert is one message per run and destination, sent after the checks ran (see `koality.alerts`), with the
    counts and the failed checks' messages. In a config, `defaults.alerts` applies to every bundle, a bundle's
    `defaults.alerts` replaces it for that bundle (`[]`: none). A failure to send is logged, the run's result stays
    (with `required`, `koality run`'s exit code doesn't).
    """

    # The URL is a secret: validation errors don't repeat it (in a Config, as Config's own setting)
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)

    #: `slack` (an incoming webhook), `teams` (a Workflows or incoming webhook, sent an Adaptive Card) or `webhook`
    #: (any URL, sent the JSON report of the alert's checks and a `text`)
    type: Literal["slack", "teams", "webhook"]
    #: The webhook's http(s) URL; `${VAR}` is replaced with the environment variable `VAR` when the alert is sent,
    #: so the URL, a secret, stays out of the config
    url: str
    #: The check results that send the alert: `fail` (incl. missing data), `error` and `warn` (a check with
    #: `severity: warning` that crossed its thresholds), and `recovered`: a check that passes after its last result in
    #: `result_table` was one of the others in `on` (with `recovered` alone, FAIL or ERROR)
    on: list[AlertResult] = Field(default_factory=_all_alert_results, min_length=1)
    #: Only the checks whose result isn't their last one in `result_table` (new failures, not known ones); a run
    #: without such a check sends nothing (https://github.com/ottogroup/koality/issues/630)
    changes: bool = False
    #: With `false`, the alert has no diagnostics, error texts or identifiers, which may be or repeat values of the
    #: data, only the checks' names, tables, columns, dates, results, measured values (a MaxCheck's is a value of the
    #: data) and thresholds (`koality.alerts.without_values`,
    #: https://github.com/ottogroup/koality/issues/740)
    include_values: bool = True
    #: With `true`, `koality run` exits with 3 if the alert had something to send but couldn't send it (e.g. its
    #: webhook can't be reached), also with `--exit-zero`, so that the scheduler reports it; a run that errored exits
    #: with 2 (https://github.com/ottogroup/koality/issues/869)
    required: bool = False

    @property
    def reads_history(self) -> bool:
        """Return whether the alert compares the checks' results with their last ones in `result_table`."""
        return self.changes or "recovered" in self.on

    @field_validator("url")
    @classmethod
    def validate_url(cls, value: str) -> str:
        """Accept an http(s) URL, or one with ${VAR} placeholders, which is checked when the alert is sent."""
        if "${" not in value and not re.match(r"^https?://[^/\s]+", value.strip(), re.IGNORECASE):
            msg = "expected an http(s) URL or ${VAR} (an environment variable)"
            raise ValueError(msg)
        # Reported by koality validate already, not only when the alert can't be sent after the run
        if "${" not in value and (problem := alert_url_problem(value.strip(), guess=False)):
            raise ValueError(problem)
        return value


# The changes since the last run a SchemaCheck with `expected: previous` counts
# (https://github.com/ottogroup/koality/issues/631)
SchemaChange = Literal["added", "removed", "retyped"]
SCHEMA_CHANGES: tuple[SchemaChange, ...] = ("added", "removed", "retyped")

AdaptiveMethod = Literal["iqr", "zscore", "pct_change"]
# The longest history of adaptive thresholds, in days: ten years
MAX_WINDOW_DAYS = 3660
_DEFAULT_ADAPTIVE_FACTORS: dict[str, float] = {"iqr": 1.5, "zscore": 3.0, "pct_change": 0.5}


class AdaptiveThresholdsConfig(BaseModel):
    """Thresholds from the check's own history in `result_table`, instead of (or within) fixed ones.

    Before the checks run, each check with `adaptive_thresholds` reads its values of the `window_days` days before its
    date (with `period`, every `period`th of them) from `result_table` (its earlier runs: same metric, table, column
    and identifier; the last run per day, errors left out, and with `exclude_failed` the days that failed or warned)
    and sets its thresholds from them with `method`, within its `lower_threshold` and `upper_threshold`. With fewer
    than `min_history` values (e.g. the first runs), only those fixed thresholds apply. The applied thresholds are in
    the result and `result_table`. See `koality.adaptive`.
    """

    model_config = ConfigDict(extra="forbid")

    #: `iqr`: the quartiles ± `factor` times the interquartile range; `zscore`: the mean ± `factor` times the
    #: standard deviation; `pct_change`: the mean ± `factor` times its absolute value (e.g. 0.5: ±50%)
    method: AdaptiveMethod = "iqr"
    #: How many days before the check's date make up its history; by default 28 days of the period (28 * period,
    #: at most 3660)
    window_days: Annotated[int, Field(ge=2, le=MAX_WINDOW_DAYS), NotABool] = 28
    #: Only every `period`th day before the check's date counts, e.g. 7: the same weekday, for data with a weekly
    #: pattern (https://github.com/ottogroup/koality/issues/629)
    period: NumberOfDays = 1
    #: The method's multiplier; by default 1.5 (iqr), 3 (zscore) or 0.5 (pct_change)
    factor: Annotated[float, Field(gt=0), NotABool] | None = None
    #: Which thresholds come from the history: `both`, `upper` or `lower`; the other stays the configured one
    how: Literal["both", "upper", "lower"] = "both"
    #: How many values of the history the thresholds need; until then (a warm-up), only the fixed thresholds apply.
    #: By default 7, or the window's days of the period (window_days // period) if that's fewer
    min_history: Annotated[int, Field(ge=2), NotABool] = 7
    #: Leave out the days whose result was FAIL or WARN (e.g. an anomaly the thresholds caught), so that it doesn't
    #: widen the thresholds of the next window_days days; such a day counts as one without a value towards
    #: min_history (https://github.com/ottogroup/koality/issues/558)
    exclude_failed: bool = False

    @model_validator(mode="after")
    def validate_min_history(self) -> Self:
        """Reject a min_history above the window's days: a window has one value per day (of the period) at most.

        A min_history that isn't set defaults to those days when they're fewer than 7, so `window_days: 5` alone is
        valid. A window_days that isn't set holds 28 days of the period, so `period: 7` alone leaves min_history room
        for missing days, as the default window does.
        """
        if "window_days" not in self.model_fields_set:
            # Left unset, as min_history below
            self.__dict__["window_days"] = min(self.window_days * self.period, MAX_WINDOW_DAYS)
        days = self.window_days // self.period
        if days < 2:  # noqa: PLR2004 - the two values any method needs
            if "window_days" in self.model_fields_set:
                msg = f"window_days ({self.window_days}) holds fewer than two days of period {self.period}"
            else:
                msg = f"period ({self.period}) is more than half of the longest window_days ({MAX_WINDOW_DAYS})"
            raise ValueError(msg)
        if "min_history" not in self.model_fields_set:
            # Left unset, so that defaults merged key by key don't pass it on to another window_days
            self.__dict__["min_history"] = min(self.min_history, days)
        if self.min_history > days:
            if self.period == 1:
                msg = f"min_history ({self.min_history}) can't be more than window_days ({self.window_days})"
            else:
                msg = (
                    f"min_history ({self.min_history}) can't be more than the {days} days of period {self.period} "
                    f"that window_days ({self.window_days}) holds"
                )
            raise ValueError(msg)
        return self

    @property
    def multiplier(self) -> float:
        """Return `factor`, or the method's default."""
        return self.factor if self.factor is not None else _DEFAULT_ADAPTIVE_FACTORS[self.method]


# How a check that crosses its thresholds counts: `error` fails the run, `warning` is a WARN result that doesn't
# (https://github.com/ottogroup/koality/issues/239)
Severity = Literal["error", "warning"]
# What filters that select no rows give: `fail` as `data_exists` (the default), `warn` (WARN, which doesn't fail the
# run), or `pass`: a check whose value is defined without rows (a count) compares it, any other passes without one
# (https://github.com/ottogroup/koality/issues/569)
MissingData = Literal["fail", "warn", "pass"]
ValuesInSetDirection = Literal["values_in_set", "set_in_values"]


class _CheckDefaults(_Defaults):
    monitor_only: bool = False
    severity: Severity = "error"
    missing_data: MissingData = "fail"
    # Thresholds from the check's history in result_table (see AdaptiveThresholdsConfig)
    adaptive_thresholds: AdaptiveThresholdsConfig | None = None
    # A bool is the short form of `enabled`
    diagnostics: bool | DiagnosticsConfig = Field(default_factory=DiagnosticsConfig)
    check_column: str | None = None
    lower_threshold: Threshold = -math.inf
    upper_threshold: Threshold = math.inf
    # Appended to failure messages
    extra_info: str | None = None
    date_info: str | None = None
    # Names to select checks by (`koality run --tag`, `--exclude-tag`); a check's own replace the defaults'
    # (https://github.com/ottogroup/koality/issues/537)
    tags: list[Annotated[str, Field(min_length=1)]] | None = None
    # The names of the filters a check doesn't take from the defaults, e.g. the date filter for a table without its
    # column; see `Config.propagate_defaults_to_checks` (https://github.com/ottogroup/koality/issues/549)
    drop_filters: list[str] | None = None
    # With a database_accessor, whether its table's fetch may be split into parts by days that read other columns
    # (`koality.executor.fetch_parts`); false on any check of a table keeps the table's one fetch. None (unset) is true
    # (https://github.com/ottogroup/koality/issues/669)
    fetch_in_parts: bool | None = None

    @field_validator("drop_filters", mode="before", json_schema_input_type=list[str] | None)
    @classmethod
    def split_filter_names(cls, value: object) -> object:
        """Accept the names as text separated by commas, as `-o check_bundles.<b>.drop_filters=day,shop` sets them."""
        return _names(value)


def _instant(moment: datetime) -> tuple[bool, timedelta]:
    """Return whether `moment` has a time zone, and its time since the year 1's start (in UTC if it has a time zone).

    To compare it with another of its kind as Python compares them, also near the years 1 and 9999, which a conversion
    to UTC could leave.
    """
    if moment.tzinfo is None:
        return False, moment - datetime(1, 1, 1)  # noqa: DTZ001 - one without a time zone
    return True, moment - datetime(1, 1, 1, tzinfo=UTC)


def _names(value: object) -> object:
    """Return text of names separated by commas (e.g. "day, shop") as their list, anything else as it is."""
    return [name.strip() for name in value.split(",") if name.strip()] if isinstance(value, str) else value


def _reject_unknown_keys(data: object, allowed: frozenset[str]) -> None:
    """Raise a ValueError naming unknown keys of a defaults mapping, with the closest allowed key as a hint."""
    if not isinstance(data, dict):
        return
    unknown = sorted(set(data) - allowed, key=str)
    if unknown:
        hints = []
        for key in unknown:
            if owners := _OWN_CHECK_FIELDS.get(key):
                # e.g. a ValueSetCheck's direction (https://github.com/ottogroup/koality/issues/744)
                hints.append(
                    f"{key!r} (an argument of {owners} that isn't taken from the defaults: set it on the check)",
                )
                continue
            close = _closest(str(key), allowed)
            hints.append(f"{key!r}" + (f" (did you mean {close!r}?)" if close else ""))
        msg = f"Unknown key(s): {', '.join(hints)}"
        raise ValueError(msg)


def _reject_unknown_check_type(value: str | None) -> None:
    """Raise a ValueError unless `value` is None or the check type of a config model in `CHECK`."""
    if value is not None and value not in _CHECK_FIELDS_BY_TYPE:
        names = [name for name in _CHECK_FIELDS_BY_TYPE if name not in DEPRECATED_CHECK_TYPES]
        msg = f"Unknown check_type {value!r}.{_did_you_mean(value, names)} (All check types: {CHECKS_URL})"
        raise ValueError(msg)


def _reject_check_type_container(check_type: object, where: str) -> None:
    """Raise a ValueError if the `check_type` of the check `where` is a list or a mapping.

    Pydantic would write all of it into its error, which nested YAML aliases may make endless
    (https://github.com/ottogroup/koality/issues/814).
    """
    if isinstance(check_type, list | tuple | dict | set):
        msg = f"The check_type of {where} is a {type(check_type).__name__}, not a check type's name"
        raise ValueError(msg)  # noqa: TRY004 - a validator's error


class _LocalDefaults(_CheckDefaults):
    # Keep keys of other check types (e.g. `table`), so they survive a model instance being merged into checks; its
    # alerts' URLs are secrets (as in Config, validation errors don't repeat the input)
    model_config = ConfigDict(extra="allow", hide_input_in_errors=True)

    check_type: str | None = None

    @field_validator("check_type")
    @classmethod
    def validate_check_type(cls, value: str | None) -> str | None:
        """Accept only the check types of the config models in `CHECK`."""
        _reject_unknown_check_type(value)
        return value

    right_table: str | None = None
    left_table: str | None = None
    # The bundle's alerts, instead of the global defaults' (None: those); not merged into checks
    alerts: list[AlertConfig] | None = None

    @model_validator(mode="before")
    @classmethod
    def reject_unknown_keys(cls, data: object) -> object:
        """Allow any key of any check type, since bundle defaults are merged into its checks, and `alerts`."""
        _reject_unknown_keys(data, _CHECK_FIELDS | {"alerts"})
        return data


class _GlobalDefaults(_Defaults):
    # Its alerts' URLs are secrets (as in Config, validation errors don't repeat the input)
    model_config = ConfigDict(extra="allow", hide_input_in_errors=True)

    monitor_only: bool = False
    severity: Severity = "error"
    missing_data: MissingData = "fail"
    verbose: bool = False
    result_table: str | None = None
    # A table to append the keys of failed checks' failing rows to, a row each (their `diagnostics.key_columns`), at
    # most keys_limit per check (https://github.com/ottogroup/koality/issues/368)
    keys_table: str | None = None
    keys_limit: Annotated[int, Field(ge=1), NotABool] = 10_000
    # A table that each run appends the columns of the tables of SchemaChecks with `expected: previous` to, which the
    # next run compares with: keys_table's columns, KEYS the columns and their types as a JSON object
    # (https://github.com/ottogroup/koality/issues/631)
    schema_table: str | None = None
    # The attached database result_table, keys_table and schema_table are in, if not database_accessor's (e.g. a DuckDB
    # file next to a read-only BigQuery source): its backend writes them and reads their history
    # (https://github.com/ottogroup/koality/issues/561)
    # A plain `str | None`, which `-o result_accessor=2024` keeps as text (see `cli._STRING_FIELDS`)
    result_accessor: str | None = None
    # With a database_accessor, compute the values of aggregate checks (e.g. counts, NULL ratios) at the source instead
    # of fetching their rows; a failed one's rows are fetched afterwards (https://github.com/ottogroup/koality/issues/238)
    aggregate_at_source: bool = False
    # Whether a table's fetch may be split into parts by days that read other columns (also of a bundle's defaults or
    # a check, see `_CheckDefaults`, https://github.com/ottogroup/koality/issues/669)
    fetch_in_parts: bool = True
    identifier_format: IdentifierFormat = "identifier"
    # Placeholder used when an identifier filter has no concrete value (e.g., naming-only filters)
    identifier_placeholder: str = "ALL"
    log_path: str | None = None
    # How a run writes log_path: `overwrite` with its own failures (removed after a run without), or `append` a block
    # per run, so the file is a history of the runs
    log_mode: Literal["overwrite", "append"] = "overwrite"
    # Where to send an alert when checks fail or error; a bundle's defaults.alerts replaces them for its checks
    alerts: list[AlertConfig] = Field(default_factory=list)
    # As in a bundle's defaults: only a check without its own check_type takes it, so a typo would go unnoticed
    check_type: str | None = None

    @field_validator("check_type")
    @classmethod
    def validate_check_type(cls, value: str | None) -> str | None:
        """Accept only the check types of the config models in `CHECK`."""
        _reject_unknown_check_type(value)
        return value

    @model_validator(mode="after")
    def validate_result_accessor(self) -> Self:
        """Reject an empty result_accessor, and one without result_table, keys_table or schema_table (it's ignored)."""
        if self.result_accessor is None:
            return self
        if not self.result_accessor.strip():
            msg = "result_accessor can't be empty: name an attached database, or remove it"
            raise ValueError(msg)
        if self.result_table is None and self.keys_table is None and self.schema_table is None:
            msg = "result_accessor names the database of result_table, keys_table and schema_table: set one of them"
            raise ValueError(msg)
        return self

    @model_validator(mode="after")
    def validate_keys_table(self) -> Self:
        """Reject a keys_table that is the result_table, whose columns differ."""
        if self.keys_table is not None and self.keys_table.lower() == (self.result_table or "").lower():
            msg = "keys_table can't be result_table: the keys have their own columns"
            raise ValueError(msg)
        others = {(self.result_table or "").lower(), (self.keys_table or "").lower()}
        if self.schema_table is not None and self.schema_table.lower() in others:
            msg = "schema_table can't be result_table or keys_table: it's the next run's columns to compare with"
            raise ValueError(msg)
        return self

    @computed_field
    @property
    def persist_results(self) -> bool:
        return self.result_table is not None

    @model_validator(mode="before")
    @classmethod
    def reject_unknown_keys(cls, data: object) -> object:
        """Allow run-level settings and any key of any check type, since defaults are merged into all checks."""
        _reject_unknown_keys(data, _CHECK_FIELDS | frozenset(cls.model_fields) | frozenset(cls.model_computed_fields))
        if isinstance(data, dict) and data.get("drop_filters") is not None:
            # https://github.com/ottogroup/koality/issues/549
            msg = "drop_filters is for a bundle's defaults or a check: leave a filter out of the defaults instead"
            raise ValueError(msg)
        # persist_results is derived from result_table; it is only accepted so that printed configs validate again
        if isinstance(data, dict) and "persist_results" in data:
            if data["persist_results"] != (data.get("result_table") is not None):
                msg = "persist_results is derived from result_table; set or remove result_table instead"
                raise ValueError(msg)
            data = {key: value for key, value in data.items() if key != "persist_results"}
        return data


#: A check's fields of SQL, a column or an expression (or a list of them, or `cast`'s columns) each, which mustn't end
#: its query (see `_Check.validate_one_statement`); of them, those whose trailing semicolons the check drops
_SQL_EXPRESSIONS = ("sql", "condition", "aggregate", "aggregate_right")
_SQL_FIELDS = (
    # Before check_column, which a DuplicateCheck joins them into
    "check_columns",
    "check_column",
    "join_columns",
    "join_columns_left",
    "join_columns_right",
    "compare_columns",
    "start_column",
    "end_column",
    "columns",
    "columns_left",
    "columns_right",
    "cast",
    *_SQL_EXPRESSIONS,
)


# Run-level settings (result_table, verbose, ...) are not check fields and are not merged into checks
class _Check(_CheckDefaults):
    """Base model for all check configurations.

    Unknown keys are rejected here rather than in the defaults models, because global and bundle
    defaults are merged into every check before validation (see `Config.propagate_defaults_to_checks`).
    """

    model_config = ConfigDict(extra="forbid")

    # Every check reads a column (or "*" for rows where supported); it may come from the defaults. Validated even
    # when missing, so that a check without one is a config error (the type stays that of the defaults model)
    check_column: str | None = Field(default=None, validate_default=True)
    # The check's metric name instead of the generated one, to tell apart two checks that would share it (e.g. two
    # RangeRatioChecks of a column); never from the defaults, where it would name every check alike
    metric_name: str | None = Field(default=None, pattern=r"^[A-Za-z_][A-Za-z0-9_]*$")
    # Whether check_column may be "*", i.e. the check counts rows
    counts_rows: ClassVar[bool] = False
    # Whether the check reads check_column (CustomSqlCheck only shows it)
    reads_check_column: ClassVar[bool] = True
    # Fields the check doesn't take from the defaults (see `_CHECK_FIELDS_BY_TYPE`)
    not_from_defaults: ClassVar[frozenset[str]] = frozenset()
    # Whether the check compares its value to lower_threshold and upper_threshold (IqrOutlierCheck computes its own)
    uses_thresholds: ClassVar[bool] = True
    # Whether an identifier filter's `each` gives a result per value (not a SchemaCheck, which reads no rows)
    takes_each: ClassVar[bool] = True
    # Whether `each` with `value: "*"` gives a result per distinct value of the rows (not a check reading only a
    # source query's result, e.g. a FreshnessCheck's latest value, which has no values to find)
    takes_each_distinct: ClassVar[bool] = True

    @field_validator("check_column")
    @classmethod
    def validate_check_column(cls, value: str | None) -> str | None:
        """Require a column, and reject "*" for checks that read a column's values (which would build invalid SQL)."""
        if not cls.reads_check_column:
            return value
        if value is None or not value.strip():
            msg = "check_column is required: set it on the check or in the defaults"
            raise ValueError(msg)
        if value == "*" and not cls.counts_rows:
            msg = (
                'check_column "*" (rows) is only supported by CountCheck, RelCountChangeCheck and RelChangeCheck; '
                "name a column"
            )
            raise ValueError(msg)
        return value

    @field_validator("metric_name")
    @classmethod
    def validate_metric_name(cls, value: str | None) -> str | None:
        """Reject the metric names of missing data, and a CustomSqlCheck's, whose metric name is its `name`."""
        if value in ("data_exists", "table_exists"):
            msg = f"metric_name can't be {value!r}, the metric name of missing data"
            raise ValueError(msg)
        if value is not None and "name" in cls.model_fields:
            check_type = get_args(cls.model_fields["check_type"].annotation)[0]
            msg = f"a {check_type}'s metric name is its name; set name instead of metric_name"
            raise ValueError(msg)
        return value

    @model_validator(mode="after")
    def validate_thresholds_can_pass(self) -> Self:
        """Reject thresholds, once merged with the defaults, that no (finite) value passes.

        That is a lower_threshold above the upper_threshold, a lower_threshold of inf or an upper_threshold of -inf.
        """
        if not self.uses_thresholds:
            return self
        origin = "(a threshold the check doesn't set comes from the defaults)"
        if self.lower_threshold > self.upper_threshold:
            msg = (
                f"lower_threshold ({self.lower_threshold}) is above upper_threshold ({self.upper_threshold}), "
                f"so the check can never pass {origin}"
            )
            raise ValueError(msg)
        if self.lower_threshold == math.inf or self.upper_threshold == -math.inf:
            msg = (
                "lower_threshold must be below infinity and upper_threshold above -infinity, not "
                f"{self.lower_threshold} and {self.upper_threshold}: only an infinite value would pass {origin}"
            )
            raise ValueError(msg)
        return self

    @model_validator(mode="after")
    def validate_each(self) -> Self:
        """Validate the filters with `each`: identifier filters of listed values, shared by a two-table check's tables.

        A two-table check's table filter of an `each` filter's name takes its values from it, so it doesn't set its own
        (https://github.com/ottogroup/koality/issues/538).
        """
        for field, name, config in _all_filters(self):
            shared = self.filters.get(name)
            if (
                field != "filters"
                and shared is not None
                and shared.each
                and (config.value, config.each)
                != (
                    shared.value,
                    True,
                )
            ):
                msg = (
                    f"Filter {name!r} of {field} sets its own value or each, but each: true of the shared filter "
                    f"{name!r} gives both tables its values"
                )
                raise ValueError(msg)
            if not config.each:
                continue
            label = f"Filter {name!r}" + ("" if field == "filters" else f" of {field}")
            if field != "filters" and (shared is None or not shared.each):
                msg = f"{label} has each: true, which goes on the shared filter of the check's tables (filters)"
                raise ValueError(msg)
            if not self.takes_each:
                check_type = get_args(type(self).model_fields["check_type"].annotation)[0]
                msg = f"{label} has each: true, which a {check_type} doesn't take: it reads no rows; set each: false"
                raise ValueError(msg)
            if config.type != "identifier":
                msg = f"{label} has each: true, which only an identifier filter (type: identifier) takes"
                raise ValueError(msg)
            if config.value is None or config.value == []:
                msg = (
                    f"{label} has each: true but no values to give a result each: list them in its value, or set "
                    'value: "*" for a result per distinct value of its column'
                )
                raise ValueError(msg)
            if config.value == "*":
                self._validate_each_distinct(label, name)
                continue
            _validate_each_names(label, name, config)
        return self

    def _validate_each_distinct(self, label: str, name: str) -> None:
        """Validate the filter `name` (`label`) whose `each` has `value: "*"`: a result per distinct value.

        Of a check whose rows are fetched, with the filter's column on each table it reads
        (https://github.com/ottogroup/koality/issues/538).
        """
        check_type = get_args(type(self).model_fields["check_type"].annotation)[0]
        every = f'{label} has each: true with value: "*" (a result per distinct value)'
        if not self.takes_each_distinct:
            msg = (
                f"{every}, which a {check_type} doesn't take: it reads its source query's result, not rows whose "
                "values could be found; list the values, or set each: false on it"
            )
            raise ValueError(msg)
        if getattr(self, "left_accessor", None) is not None or getattr(self, "right_accessor", None) is not None:
            msg = (
                f"{every}, which a {check_type} with a table in another database (left_accessor, right_accessor) "
                "doesn't take; list the values, or set each: false on it"
            )
            raise ValueError(msg)
        for field, other, config in _all_filters(self):
            if other == name and not config.column and not (field == "filters" and _sides_give_column(self, name)):
                where = "" if field == "filters" else f" of {field}"
                msg = f'Filter {name!r}{where} has each: true with value: "*", which needs the column of its values'
                raise ValueError(msg)

    @model_validator(mode="after")
    def validate_filters_have_columns(self) -> Self:
        """Validate that all filters with concrete values have columns specified.

        This validation runs after defaults merging, ensuring the final filter
        configuration is complete.
        """
        # Also a MatchRateCheck's table-specific filters (https://github.com/ottogroup/koality/issues/348)
        for field, filter_name, filter_config in _all_filters(self):
            # Skip identifier filters without concrete values (naming-only)
            if filter_config.type == "identifier" and (filter_config.value is None or filter_config.value == "*"):
                continue

            # Skip partial filters with no value
            if filter_config.value is None:
                continue

            # Of the merged filter, not of a defaults' one a check completes (e.g. a placeholder `value: []`): IN
            # selects no rows, so the check could never measure anything; NOT IN all of them, as no filter
            # (https://github.com/ottogroup/koality/issues/785). With `each`, `validate_each` reports it
            if (
                filter_config.value == []
                and filter_config.operator in ("IN", "NOT IN")
                and not filter_config.each
                # A two-table check's shared filter whose tables both give their own values
                and not (field == "filters" and _sides_give_values(self, filter_name))
                # Nor of a check that reads no rows (a SchemaCheck), whose filters only name its result
                and self.takes_each
            ):
                of_field = "" if field == "filters" else f" of {field}"
                msg = f"Filter '{filter_name}'{of_field}: {filter_config.operator} needs at least one value, not []"
                raise ValueError(msg)

            # Filter has a value but no column - this is an error
            if filter_config.column is None:
                of_field = "" if field == "filters" else f" of {field}"
                # A table's own filter merges into the shared one of its name, so it lacks a key only without one
                replaces = "" if field == "filters" else " (no shared filter of its name gives it one)"
                msg = (
                    f"Filter '{filter_name}'{of_field} has value '{filter_config.value}' "
                    f"but no column specified. Add 'column: <column_name>' to the filter definition{replaces}."
                )
                raise ValueError(msg)

        return self

    @model_validator(mode="after")
    def validate_one_statement(self) -> Self:
        """Reject a semicolon in a column's or an expression's SQL, but in a quote or a comment, or trailing in `sql`.

        And a column's `--` comment, which would hide the SQL the check writes after it (`_has_line_comment`).

        It would end the check's query, whose last statement's result the check would read instead of failing, e.g. a
        filter's `amount; SELECT 1` (https://github.com/ottogroup/koality/issues/760). A CustomSqlCheck's `sql`, a
        ConditionCheck's `condition` and a ReconciliationCheck's aggregates may end in one, which the check drops.
        Read as DuckDB reads it; a ReconciliationCheck's aggregate also as BigQuery does (e.g. `SUM(x); # total`),
        where a side's own source may compute it (https://github.com/ottogroup/koality/issues/472).
        """
        # A check_column the check doesn't read is only its results' label
        fields = [field for field in _SQL_FIELDS if field != "check_column" or self.reads_check_column]
        texts: list[tuple[str, str | None]] = []
        for field in fields:
            value = getattr(self, field, None)
            # A list of columns, or `cast`'s mapping of them
            texts += [(field, text) for text in (value if isinstance(value, list | dict) else [value])]
        if isinstance(self.diagnostics, DiagnosticsConfig):
            texts += [("diagnostics.key_columns", column) for column in self.diagnostics.key_columns or ()]
        texts += [
            (f"The column of filter {name!r}" + ("" if field == "filters" else f" of {field}"), config.column)
            for field, name, config in _all_filters(self)
        ]
        for field, text in texts:
            expression = field in _SQL_EXPRESSIONS
            # A CustomSqlCheck's sql and a ConditionCheck's condition run in DuckDB only
            readings = (False,) if field in ("sql", "condition") else (False, True)
            if text is not None and _ends_statement(text, readings, expression=expression):
                hint = (
                    'write one statement, a column\'s name with one in quotes, e.g. {column:"a;b"}'
                    if expression
                    else 'a column\'s name with one goes in quotes, e.g. "a;b"'
                )
                msg = f"{field} ({text!r}) has a semicolon, which would end the check's query: {hint}"
                raise ValueError(msg)
        for field, text in texts:
            # A column, which the check writes into its query with SQL after it
            # (https://github.com/ottogroup/koality/issues/915, https://github.com/ottogroup/koality/issues/916)
            if text is not None and field not in _SQL_EXPRESSIONS and _has_line_comment(text):
                msg = f"{field} ({text!r}) has a line comment, hiding the rest of the check's query: use /* */"
                raise ValueError(msg)
        return self


def _has_line_comment(text: str) -> bool:
    r"""Return whether the SQL `text` ends in a `--` comment, as DuckDB reads it: not in a literal or a quoted name.

    Not one a line break ends, e.g. in a YAML block, which hides nothing after the column; nor one in what BigQuery,
    with its backslash escapes, reads as a literal (`'it\'s -- x'`), where the column may be its SQL.
    """
    from koality.checks import _sql_parts  # noqa: PLC0415 - checks imports this module

    try:
        tokens = duckdb.tokenize(text)
    except (duckdb.Error, TypeError, ValueError):
        # Text DuckDB can't take, e.g. a lone surrogate
        return False
    encoded = text.encode()
    as_duckdb = any(
        type_ == duckdb.token_type.comment
        and encoded[start : start + 2] == b"--"
        and not re.search(rb"[\r\n]", encoded[start:])
        for start, type_ in tokens
    )
    *_, (kind, last) = _sql_parts(text, backslash_escapes=True) or [("code", "")]
    return as_duckdb and kind == "comment" and last.startswith("--") and not re.search(r"[\r\n]", last)


def _ends_statement(text: str, readings: tuple[bool, ...], *, expression: bool) -> bool:
    """Return whether `text`, a check's column or (`expression`) SQL, has a semicolon ending the check's query.

    Not in a literal, a quoted name or a comment, as each of `readings` reads it (`backslash_escapes`: False as DuckDB
    reads SQL, with its own tokenizer; True as BigQuery does, with `#` comments): where the source the SQL runs at
    isn't known here, a semicolon either reading finds counts. But not one at the end of an expression, which the
    check drops as its source reads it: as BigQuery does, e.g. `SUM(x); # total` (DuckDB, which has no `#` comments,
    fails on it, https://github.com/ottogroup/koality/issues/472). In an expression, a `{column:...}` placeholder's
    column as the check writes it, e.g. `{column:"a;b"}` as `"a;b"`. So a semicolon in what only one reading takes for
    a comment or a literal, e.g. a BigQuery `# a; b` comment or a DuckDB string ending in a backslash before `';'`, is
    rejected too, which another spelling avoids (a `--` comment, `chr(92)`).
    """
    from koality.checks import (  # noqa: PLC0415 - checks imports this module
        CustomSqlCheck,
        in_sql_code,
        sql_code,
        strip_trailing_semicolons,
    )

    def has_semicolon(text: str, *, backslash_escapes: bool) -> bool:
        if expression:
            text = in_sql_code(
                text,
                lambda code: CustomSqlCheck.COLUMN_PLACEHOLDER.sub(lambda match: match[1], code),
                backslash_escapes=backslash_escapes,
            )
        if not backslash_escapes:
            try:
                # At byte offsets
                return any(text.encode()[start : start + 1] == b";" for start, _ in duckdb.tokenize(text))
            except (duckdb.Error, TypeError, ValueError):
                # Text DuckDB can't take, e.g. a lone surrogate
                pass
        return ";" in sql_code(text, backslash_escapes=backslash_escapes)

    endings = {
        escapes: strip_trailing_semicolons(text, backslash_escapes=escapes) if expression else text
        for escapes in readings
    }
    return (True in endings and has_semicolon(endings[True], backslash_escapes=True)) or all(
        has_semicolon(ending, backslash_escapes=False) for ending in endings.values()
    )


class _SingleTableCheck(_Check):
    """Base model for checks that operate on a single table, reading its columns."""

    table: str
    # The types the check reads columns as, with TRY_CAST, merged key by key from the defaults; a type alone is the
    # checked column's (https://github.com/ottogroup/koality/issues/455)
    cast: CastType | dict[Annotated[str, Field(pattern=r"\S")], CastType] | None = None

    @model_validator(mode="after")
    def cast_the_checked_columns(self) -> Self:
        """Write a `cast` of a type alone as the type of the checked column(s), as the check reads it."""
        if isinstance(self.cast, str):
            columns = getattr(self, "check_columns", None) or (
                [self.check_column] if self.reads_check_column and self.check_column not in (None, "*") else []
            )
            if not columns:
                msg = (
                    f"cast as a type ({self.cast!r}) is that of the checked column, which this check doesn't have; "
                    "map the columns it reads to their types, e.g. {amount: DOUBLE}"
                )
                raise ValueError(msg)
            self.cast = dict.fromkeys(columns, self.cast)
        return self


class _WindowedCheck(_SingleTableCheck):
    """Base model of a column check that takes `window_days` (https://github.com/ottogroup/koality/issues/479)."""

    # The days of the window the check reads, the date filter's day included, instead of the day's rows alone
    window_days: Annotated[int, Field(ge=2, le=3660), NotABool] | None = None
    # Each check's own: it changes the metric name, and a DateGapCheck's window_days in the defaults is another's
    not_from_defaults: ClassVar[frozenset[str]] = frozenset({"window_days"})

    @model_validator(mode="after")
    def validate_window_has_a_day(self) -> Self:
        """Require a date filter of one day (`=`) with a column for window_days: the window ends on that day."""
        if self.window_days is None:
            return self
        day = next((cfg for cfg in self.filters.values() if cfg.type == "date"), None)
        if day is None or day.column is None or day.operator != "=":
            msg = WINDOW_NEEDS_A_DAY
            raise ValueError(msg)
        return self


class _NullRatioCheck(_WindowedCheck):
    """Config model for NullRatioCheck."""

    check_type: Literal["NullRatioCheck"]


class _RegexMatchCheck(_WindowedCheck):
    """Config model for RegexMatchCheck."""

    check_type: Literal["RegexMatchCheck"]
    regex_to_match: str | None = None
    # A format with a vetted pattern instead (`koality.checks.REGEX_FORMATS`,
    # https://github.com/ottogroup/koality/issues/542)
    format: Literal["email", "uuid", "url", "ipv4", "ipv6", "iso_date", "iso_timestamp"] | None = None

    @model_validator(mode="after")
    def validate_pattern(self) -> Self:
        """Require exactly one of regex_to_match and format."""
        if (self.regex_to_match is None) == (self.format is None):
            msg = "RegexMatchCheck takes either regex_to_match or format"
            raise ValueError(msg)
        return self


# A value_set's values: float, or 0.0 and 1.0 became booleans and 0.5 was rejected
# (https://github.com/ottogroup/koality/issues/445); date for an unquoted YAML date, as of a filter
# (https://github.com/ottogroup/koality/issues/432)
ValueSetValues = set[str | bool | int | float | date | datetime]


class _BaseValuesInSetCheck(_SingleTableCheck):
    """Shared fields for values-in-set check configurations."""

    value_set: ValueSetValues

    @field_validator("value_set", mode="before")
    @classmethod
    def _not_booleans_and_numbers(cls, value_set: object) -> object:
        """Reject a boolean with the number it equals (true and 1, false and 0): the set kept whichever came first."""
        values = list(value_set) if isinstance(value_set, list | tuple | set | frozenset) else []
        booleans = {value for value in values if isinstance(value, bool)}
        if any(value in booleans for value in values if isinstance(value, int | float) and not isinstance(value, bool)):
            msg = (
                "value_set has a boolean and the number it equals (true and 1, false and 0), "
                "which a set can't tell apart"
            )
            raise ValueError(msg)
        return value_set

    @field_serializer("value_set", when_used="json")
    def _sorted_value_set(self, value_set: ValueSetValues) -> list[str | bool | int | float | date | datetime]:
        """Write the set as a sorted list, the same each run (https://github.com/ottogroup/koality/issues/204)."""
        # Imported here: koality.utils imports this module
        from koality.utils import sorted_values  # noqa: PLC0415

        return sorted_values(value_set)


class _ValuesInSetCheck(_BaseValuesInSetCheck):
    """Config model for ValuesInSetCheck, deprecated: a ValueSetCheck with direction values_in_set and a value_set."""

    check_type: Literal["ValuesInSetCheck"]


class _RollingValuesInSetCheck(_BaseValuesInSetCheck):
    """Config model for RollingValuesInSetCheck."""

    check_type: Literal["RollingValuesInSetCheck"]
    # The days before the date filter's day in the window
    rolling_days: NumberOfDays = 14
    # Not from the defaults, where rolling_days (a RelCountChangeCheck's) didn't apply to this check before
    not_from_defaults: ClassVar[frozenset[str]] = frozenset({"rolling_days"})


class _ValueSetCheck(_BaseValuesInSetCheck, _WindowedCheck):
    """Config model for ValueSetCheck (https://github.com/ottogroup/koality/issues/452)."""

    check_type: Literal["ValueSetCheck"]
    # The set: fixed (value_set), or the values of the reference_days days before the date filter's day; one of them
    value_set: ValueSetValues | None = None  # ty: ignore[incompatible-attribute-override]
    reference_days: NumberOfDays | None = None
    # Required, on the check itself: the share of rows whose value is in the set, or of the set's values that occur
    direction: ValuesInSetDirection
    # Each check's own, as RollingValuesInSetCheck's rolling_days
    not_from_defaults: ClassVar[frozenset[str]] = frozenset({"direction", "reference_days", "window_days"})

    @field_serializer("value_set", when_used="json-unless-none")
    def _sorted_value_set(self, value_set: ValueSetValues) -> list[str | bool | int | float | date | datetime]:
        """Write the set as the base does, and None (no set) as null."""
        return super()._sorted_value_set(value_set)

    @model_validator(mode="after")
    def validate_one_set(self) -> Self:
        """Require exactly one of value_set and reference_days, and a value_set with values."""
        if (self.value_set is None) == (self.reference_days is None):
            msg = (
                "ValueSetCheck takes exactly one of value_set (a fixed set) and reference_days (the days before's "
                "values)"
            )
            raise ValueError(msg)
        if self.value_set is not None and not self.value_set:
            msg = "value_set must not be empty"
            raise ValueError(msg)
        if self.reference_days is not None and self.window_days is not None:
            msg = "ValueSetCheck takes window_days with a value_set only: reference_days reads the days before already"
            raise ValueError(msg)
        return self


class _DuplicateCheck(_WindowedCheck):
    """Config model for DuplicateCheck."""

    check_type: Literal["DuplicateCheck"]
    # A composite key, instead of check_column
    check_columns: list[str] | None = Field(default=None, min_length=2)

    @model_validator(mode="before")
    @classmethod
    def name_the_key_columns(cls, data: object) -> object:
        """With `check_columns`, check_column (also one from the defaults) is the columns, as the results show them."""
        if isinstance(data, dict) and isinstance(data.get("check_columns"), list) and data["check_columns"]:
            data = {**data, "check_column": ", ".join(str(column) for column in data["check_columns"])}
        return data


class _DistinctRatioCheck(_WindowedCheck):
    """Config model for DistinctRatioCheck."""

    check_type: Literal["DistinctRatioCheck"]


class _CountCheck(_SingleTableCheck):
    """Config model for CountCheck."""

    check_type: Literal["CountCheck"]
    distinct: bool = False
    counts_rows: ClassVar[bool] = True


class _AverageCheck(_WindowedCheck):
    """Config model for AverageCheck."""

    check_type: Literal["AverageCheck"]


class _MaxCheck(_WindowedCheck):
    """Config model for MaxCheck."""

    check_type: Literal["MaxCheck"]


class _MinCheck(_WindowedCheck):
    """Config model for MinCheck."""

    check_type: Literal["MinCheck"]


class _SumCheck(_WindowedCheck):
    """Config model for SumCheck."""

    check_type: Literal["SumCheck"]


class _StddevCheck(_WindowedCheck):
    """Config model for StddevCheck."""

    check_type: Literal["StddevCheck"]


class _QuantileCheck(_WindowedCheck):
    """Config model for QuantileCheck."""

    check_type: Literal["QuantileCheck"]
    quantile: Annotated[float, Field(ge=0, le=1), NotABool]


class _StringLengthCheck(_WindowedCheck):
    """Config model for StringLengthCheck."""

    check_type: Literal["StringLengthCheck"]
    # Required: a threshold means something else for each
    aggregate: Literal["min", "max", "avg"]


class _RangeRatioCheck(_WindowedCheck):
    """Config model for RangeRatioCheck."""

    check_type: Literal["RangeRatioCheck"]
    # Bounds included; a number, or e.g. a date, timestamp or text compared with the column's values
    min_value: Annotated[int | float | datetime | date | str | None, NotABool] = None
    max_value: Annotated[int | float | datetime | date | str | None, NotABool] = None

    @model_validator(mode="after")
    def validate_a_bound(self) -> Self:
        """Require at least one bound: without, every value would be in the range."""
        if self.min_value is None and self.max_value is None:
            msg = "RangeRatioCheck needs min_value, max_value or both"
            raise ValueError(msg)
        bounds = (self.min_value, self.max_value)
        if any(is_nan_bound(bound) for bound in bounds):
            # DuckDB orders NaN above every number: only NaN is >= NaN, every value <= NaN (an empty or open range)
            msg = f"RangeRatioCheck's bounds must not be NaN ({self.min_value!r}, {self.max_value!r})"
            raise ValueError(msg)
        try:
            inverted = not any(isinstance(bound, str | None) for bound in bounds) and bounds[0] > bounds[1]  # ty: ignore[unsupported-operator]
            # ISO timestamps (an unquoted YAML one is its text, https://github.com/ottogroup/koality/issues/682):
            # inverted if both as instants and as text, so in any column type
            if all(isinstance(bound, str) for bound in bounds) and bounds[0] > bounds[1]:  # ty: ignore[unsupported-operator]
                (zoned, first), (zoned_last, last) = (
                    _instant(datetime.fromisoformat(str(bound).upper())) for bound in bounds
                )
                # One with a time zone and one without aren't compared, as Python doesn't
                inverted = zoned == zoned_last and first > last
        except (TypeError, ValueError):
            # Bounds of different types (e.g. a number and a date) are compared by the database, as is other text
            inverted = False
        if inverted:
            msg = f"RangeRatioCheck's min_value ({self.min_value!r}) is above its max_value ({self.max_value!r})"
            raise ValueError(msg)
        return self


class _OccurrenceCheck(_WindowedCheck):
    """Config model for OccurrenceCheck."""

    check_type: Literal["OccurrenceCheck"]
    max_or_min: Literal["max", "min"]


class _TwoTableCheck(_Check):
    """Base model of a check reading two tables, each with its own filters on top of the shared ones."""

    left_table: str
    right_table: str
    filters_left: dict[str, FilterConfig] | None = None
    filters_right: dict[str, FilterConfig] | None = None

    @model_validator(mode="before")
    @classmethod
    def merge_shared_filters(cls, data: object) -> object:
        """Merge each table filter into the shared filter of its name, key by key (see `merge_table_filters`)."""
        if not isinstance(data, dict):
            return data
        merged = dict(data)
        for side in ("filters_left", "filters_right"):
            if isinstance(data.get(side), dict):
                merged[side] = merge_table_filters(data.get("filters"), data[side])
        return merged

    @model_validator(mode="after")
    def validate_single_type_table_filters(self) -> Self:
        """Allow one date and one identifier filter per table.

        A table's filters are the shared ones with its own, each merged into the shared one of its name
        (https://github.com/ottogroup/koality/issues/348, https://github.com/ottogroup/koality/issues/350).
        """
        for side, own in (("filters_left", self.filters_left), ("filters_right", self.filters_right)):
            table_filters = self.filters | (own or {})
            for type_ in ("date", "identifier"):
                names = [name for name, cfg in table_filters.items() if cfg.type == type_]
                if len(names) > 1:
                    msg = f"Only one filter with type='{type_}' is allowed for a table, found with {side}: {names}"
                    raise ValueError(msg)
        return self


class _MatchRateCheck(_TwoTableCheck):
    """Config model for MatchRateCheck."""

    check_type: Literal["MatchRateCheck"]
    join_columns: list[str] | None = None
    join_columns_left: list[str] | None = None
    join_columns_right: list[str] | None = None

    @model_validator(mode="after")
    def validate_join_columns(self) -> Self:
        if not (self.join_columns or (self.join_columns_left and self.join_columns_right)):
            msg = "No join_columns provided. Use either join_columns or join_columns_left and join_columns_right"
            raise ValueError(msg)
        if (
            self.join_columns_left
            and self.join_columns_right
            and len(self.join_columns_left) != len(self.join_columns_right)
        ):
            msg = (
                f"join_columns_left and join_columns_right must have equal length "
                f"({len(self.join_columns_left)} vs. {len(self.join_columns_right)})"
            )
            raise ValueError(msg)
        return self


class _RowDiffCheck(_TwoTableCheck):
    """Config model for RowDiffCheck."""

    check_type: Literal["RowDiffCheck"]
    # It doesn't read check_column, which is only shown in the results
    not_from_defaults: ClassVar[frozenset[str]] = frozenset({"check_column"})
    join_columns: list[Annotated[str, Field(pattern=r"\S")]] = Field(min_length=1)
    compare_columns: list[Annotated[str, Field(pattern=r"\S")]] = Field(min_length=1)
    # Whether a key in only one table counts, as differing
    count_missing: bool = False
    # The attached database each table is read from, if not the config's database_accessor: its rows' join and
    # compared columns are read there (https://github.com/ottogroup/koality/issues/454)
    left_accessor: str | None = None
    right_accessor: str | None = None
    reads_check_column: ClassVar[bool] = False

    @model_validator(mode="after")
    def validate_compare_columns(self) -> Self:
        """Reject a compared column that's a join column, which is equal in the rows it joins."""
        keys = {_column_key(c) for c in self.join_columns} & {_column_key(c) for c in self.compare_columns}
        if joined := sorted(keys):
            msg = f"compare_columns can't name a join column, which is equal in the rows it joins: {joined}"
            raise ValueError(msg)
        return self


class _RelCountChangeCheck(_SingleTableCheck):
    """Config model for RelCountChangeCheck."""

    check_type: Literal["RelCountChangeCheck"]
    rolling_days: NumberOfDays
    # Count the column's distinct values, or (False) all its non-NULL values; rows ("*") either way
    distinct: bool = True
    counts_rows: ClassVar[bool] = True
    # Not from the defaults, where distinct (a CountCheck's) didn't apply to this check before
    not_from_defaults: ClassVar[frozenset[str]] = frozenset({"distinct"})


class _FreshnessCheck(_SingleTableCheck):
    """Config model for FreshnessCheck."""

    check_type: Literal["FreshnessCheck"]
    takes_each_distinct: ClassVar[bool] = False
    # Required: the thresholds are in this unit
    unit: Literal["minutes", "hours", "days"]
    reference: Literal["date", "now"] = "date"


class _RelChangeCheck(_SingleTableCheck):
    """Config model for RelChangeCheck."""

    check_type: Literal["RelChangeCheck"]
    rolling_days: NumberOfDays
    # Required: the aggregate per day whose change is checked; not from the defaults, where it may be a
    # StringLengthCheck's
    aggregate: Literal["count", "distinct_count", "sum", "avg", "min", "max"]
    # Every how many days before the checked day count, e.g. 7 for the same weekday; at most rolling_days
    period: NumberOfDays = 1
    counts_rows: ClassVar[bool] = True
    not_from_defaults: ClassVar[frozenset[str]] = frozenset({"aggregate"})

    @model_validator(mode="after")
    def validate_rows_and_period(self) -> Self:
        """Rows ("*") are only counted, and a period longer than rolling_days would compare with no day."""
        if self.check_column == "*" and self.aggregate != "count":
            msg = f'check_column "*" (rows) can only be counted (aggregate "count"), not with {self.aggregate!r}'
            raise ValueError(msg)
        if self.period > self.rolling_days:
            msg = f"period ({self.period}) is longer than rolling_days ({self.rolling_days}): no day to compare with"
            raise ValueError(msg)
        return self


class _LagCheck(_WindowedCheck):
    """Config model for LagCheck."""

    check_type: Literal["LagCheck"]
    # It reads start_column and end_column, which the results show as its column; unit and quantile are the check's
    # own: a FreshnessCheck's unit or a QuantileCheck's quantile in the defaults would change its thresholds' meaning
    not_from_defaults: ClassVar[frozenset[str]] = frozenset({"check_column", "unit", "quantile", "window_days"})
    reads_check_column: ClassVar[bool] = False
    start_column: str = Field(pattern=r"\S")
    end_column: str = Field(pattern=r"\S")
    quantile: Annotated[float, Field(ge=0, le=1), NotABool]
    # Required: the thresholds are in this unit
    unit: Literal["minutes", "hours", "days"]

    @field_validator("check_column")
    @classmethod
    def reject_check_column(cls, value: str | None) -> str | None:
        """Reject a check_column, which a LagCheck doesn't read: its columns are start_column and end_column."""
        if value is not None:
            msg = "LagCheck reads start_column and end_column, not check_column; remove check_column"
            raise ValueError(msg)
        return value

    @field_validator("start_column", "end_column")
    @classmethod
    def reject_rows(cls, value: str, info: ValidationInfo) -> str:
        """Reject "*" (rows), which has no timestamp, as the check does."""
        if value.strip() == "*":
            msg = f'{info.field_name} must be a timestamp or date column, not "*"'
            raise ValueError(msg)
        return value


class _DateGapCheck(_SingleTableCheck):
    """Config model for DateGapCheck."""

    check_type: Literal["DateGapCheck"]
    takes_each_distinct: ClassVar[bool] = False
    # The days of the window, the date filter's day included
    window_days: Annotated[int, Field(ge=1, le=3660), NotABool]
    # The rows a day needs not to be a gap
    min_rows: Annotated[int, Field(ge=1), NotABool] = 1
    # It checks the date filter's column
    reads_check_column: ClassVar[bool] = False
    not_from_defaults: ClassVar[frozenset[str]] = frozenset({"check_column"})

    @field_validator("check_column")
    @classmethod
    def reject_check_column(cls, value: str | None) -> str | None:
        """Reject a check_column: the check checks the date filter's column."""
        if value is not None:
            msg = "DateGapCheck checks the column of the filter with type 'date', so it takes no check_column"
            raise ValueError(msg)
        return value


class _DriftCheck(_SingleTableCheck):
    """Config model for DriftCheck."""

    check_type: Literal["DriftCheck"]
    reference_days: NumberOfDays
    # Required: a threshold means something else for each
    method: Literal["psi", "ks"]
    # Quantile bins of a numeric, date or time column for method psi (DriftCheck.MIN_BINS to MAX_BINS); None: each
    # value is a category
    bins: Annotated[int, Field(ge=2, le=1000), NotABool] | None = None

    @model_validator(mode="after")
    def validate_bins_only_for_psi(self) -> Self:
        """Bins only apply to the PSI; the KS statistic compares the values themselves."""
        if self.bins is not None and self.method != "psi":
            msg = "bins only apply to method 'psi'"
            raise ValueError(msg)
        return self


class _IqrOutlierCheck(_SingleTableCheck):
    """Config model for IqrOutlierCheck."""

    check_type: Literal["IqrOutlierCheck"]
    # A default adaptive_thresholds doesn't apply to IqrOutlierCheck, which rejects it
    not_from_defaults: ClassVar[frozenset[str]] = frozenset({"adaptive_thresholds"})
    # Its thresholds come from the interquartile range; the configured ones (e.g. from the defaults) are dropped
    uses_thresholds: ClassVar[bool] = False
    interval_days: NumberOfDays
    how: Literal["both", "upper", "lower"]
    # From IqrOutlierCheck.MIN_IQR_FACTOR to MAX_IQR_FACTOR
    # Tukey's 1.5 (outliers) to 3 (far out) (https://github.com/ottogroup/koality/issues/444)
    iqr_factor: Annotated[float, Field(ge=1.5, le=3, allow_inf_nan=False), NotABool]
    # The values the days before need at least (fewer: an ERROR)
    min_history: Annotated[int, Field(ge=1), NotABool]

    @field_validator("adaptive_thresholds")
    @classmethod
    def reject_adaptive_thresholds(cls, value: AdaptiveThresholdsConfig | None) -> AdaptiveThresholdsConfig | None:
        """IqrOutlierCheck computes its thresholds from its data's history itself."""
        if value is not None:
            msg = "IqrOutlierCheck computes its thresholds itself, so it takes no adaptive_thresholds"
            raise ValueError(msg)
        return value


def _named_metric(value: str) -> str:
    """Reject the metric names of missing data, which the executor and reports treat as such."""
    if value in ("data_exists", "table_exists"):
        msg = f"name can't be {value!r}, the metric name of missing data"
        raise ValueError(msg)
    return value


def _no_blank_column_placeholder(value: str, field: str) -> str:
    """Reject a blank column placeholder (`{column:}`) in `field`'s SQL, as the check does."""
    if re.search(r"\{column:\s*\}", value):
        msg = f"{field} names a blank column as {{column:}}; name one, e.g. {{column:info.shop}}"
        raise ValueError(msg)
    return value


class _CustomSqlCheck(_SingleTableCheck):
    """Config model for CustomSqlCheck."""

    check_type: Literal["CustomSqlCheck"]
    # Each check's own: a default name or sql would repeat in every check, and the query doesn't read check_column
    not_from_defaults: ClassVar[frozenset[str]] = frozenset({"name", "sql", "check_column"})
    name: str = Field(pattern=r"^[A-Za-z_][A-Za-z0-9_]*$")
    sql: str = Field(pattern=r"\{table\}")
    # With a database_accessor, the columns sql reads, which are fetched (None: all of them)
    columns: list[str] | None = Field(default=None, min_length=1)
    # Only shown in the results
    reads_check_column: ClassVar[bool] = False

    @field_validator("name")
    @classmethod
    def validate_name(cls, value: str) -> str:
        """Reject the metric names of missing data, which the executor and reports treat as such."""
        return _named_metric(value)

    @field_validator("sql")
    @classmethod
    def validate_sql(cls, value: str) -> str:
        """Reject a blank column placeholder (`{column:}`), as the check does."""
        return _no_blank_column_placeholder(value, "sql")


class _ConditionCheck(_SingleTableCheck):
    """Config model for ConditionCheck."""

    check_type: Literal["ConditionCheck"]
    # Each check's own: a default name or condition would repeat in every check, and it doesn't read check_column
    not_from_defaults: ClassVar[frozenset[str]] = frozenset({"name", "condition", "check_column"})
    name: str = Field(pattern=r"^[A-Za-z_][A-Za-z0-9_]*$")
    condition: str = Field(pattern=r"\S")
    # With a database_accessor, the columns condition reads, which are fetched (None: all of them); the diagnostics
    # show their values
    columns: list[str] | None = Field(default=None, min_length=1)
    # Only shown in the results
    reads_check_column: ClassVar[bool] = False

    @field_validator("name")
    @classmethod
    def validate_name(cls, value: str) -> str:
        """Reject the metric names of missing data, which the executor and reports treat as such."""
        return _named_metric(value)

    @field_validator("condition")
    @classmethod
    def validate_condition(cls, value: str) -> str:
        """Reject a blank column placeholder (`{column:}`), as the check does."""
        return _no_blank_column_placeholder(value, "condition")


class _ReconciliationCheck(_TwoTableCheck):
    """Config model for ReconciliationCheck."""

    check_type: Literal["ReconciliationCheck"]
    # Each check's own: a default name or aggregate would repeat in every check, and it doesn't read check_column
    not_from_defaults: ClassVar[frozenset[str]] = frozenset({"name", "aggregate", "aggregate_right", "check_column"})
    name: str = Field(pattern=r"^[A-Za-z_][A-Za-z0-9_]*$")
    aggregate: str = Field(pattern=r"\S")
    aggregate_right: str | None = Field(default=None, pattern=r"\S")
    difference: Literal["relative", "absolute"] = "relative"
    # With a database_accessor, the columns each table's aggregate reads, which are fetched (None: all of them)
    columns_left: list[str] | None = Field(default=None, min_length=1)
    columns_right: list[str] | None = Field(default=None, min_length=1)
    # The attached database each table is read from, if not the config's database_accessor: its aggregate is computed
    # there (https://github.com/ottogroup/koality/issues/370)
    left_accessor: str | None = None
    right_accessor: str | None = None
    # Only shown in the results
    reads_check_column: ClassVar[bool] = False

    @field_validator("name")
    @classmethod
    def validate_name(cls, value: str) -> str:
        """Reject the metric names of missing data, which the executor and reports treat as such."""
        return _named_metric(value)

    @field_validator("aggregate", "aggregate_right")
    @classmethod
    def validate_aggregate(cls, value: str | None, info: ValidationInfo) -> str | None:
        """Reject a blank column placeholder (`{column:}`), as the check does."""
        return value if value is None else _no_blank_column_placeholder(value, str(info.field_name))


class _SchemaCheck(_Check):
    """Config model for SchemaCheck."""

    check_type: Literal["SchemaCheck"]
    # It reads no column's values, so it takes no `cast`
    table: str
    # Each check's own: a default would repeat in every check, and the check doesn't read check_column
    not_from_defaults: ClassVar[frozenset[str]] = frozenset({"expected", "check_column", "on"})
    # Each expected column with its type, as the source names it; or `previous`: the table's columns at the last run,
    # from schema_table (https://github.com/ottogroup/koality/issues/631)
    expected: Annotated[dict[str, str], Field(min_length=1)] | Literal["previous"]
    # Whether the table may have columns not in `expected`; if not, each counts
    # (https://github.com/ottogroup/koality/issues/540)
    allow_extra_columns: bool = True
    # Columns the table must not have (`*` and `?` as wildcards, ignoring case), each counted
    forbidden: list[str] | None = None
    # With `expected: previous`, the changes that count; all by default
    on: Annotated[list[SchemaChange], Field(min_length=1)] | None = None
    # Only shown in the results
    reads_check_column: ClassVar[bool] = False
    takes_each: ClassVar[bool] = False

    @field_validator("expected")
    @classmethod
    def validate_expected(cls, value: dict[str, str] | str) -> dict[str, str] | str:
        """Reject blank columns or types, and a column named twice (names are compared ignoring case)."""
        if isinstance(value, str):
            return value
        if any(not column.strip() or not type_.strip() for column, type_ in value.items()):
            msg = "expected columns and types can't be blank"
            raise ValueError(msg)
        if len({column.lower() for column in value}) < len(value):
            msg = "expected names a column twice (column names are compared ignoring case)"
            raise ValueError(msg)
        return value

    @model_validator(mode="after")
    def validate_forbidden(self) -> Self:
        """Reject a blank forbidden column, and an expected column that is forbidden."""
        forbidden_columns(self.forbidden, self.expected if isinstance(self.expected, dict) else {})
        return self

    @model_validator(mode="after")
    def validate_previous(self) -> Self:
        """Reject `on` without `expected: previous`."""
        if self.expected != "previous" and self.on is not None:
            msg = "on (the changes that count) is for expected: previous"
            raise ValueError(msg)

        return self


def forbidden_columns(forbidden: list[str] | None, expected: Mapping[str, str]) -> list[str]:
    """Return a SchemaCheck's forbidden column names, stripped, each once (ignoring case), as first written.

    `*` stands for any characters, `?` for one; a name with them doesn't forbid an expected column it matches (e.g.
    `*_ssn` and an expected `hashed_ssn`), but an expected column can't be forbidden by its name. The names keep their
    case: the check lower-cases them in DuckDB, as the table's columns, which may differ from Python's `lower()`
    (e.g. for `İ`; https://github.com/ottogroup/koality/issues/645).

    >>> forbidden_columns(["Email", "*_SSN", "email"], {"hashed_ssn": "VARCHAR"})
    ['Email', '*_SSN']

    Raises:
        ValueError: If a name is blank, or an expected column is forbidden by its name.

    """
    unique: dict[str, str] = {}
    for pattern in forbidden or []:
        unique.setdefault(pattern.strip().lower(), pattern.strip())
    if "" in unique:
        msg = "forbidden columns can't be blank"
        raise ValueError(msg)
    if clashes := [column for column in expected if column.lower() in unique]:
        msg = f"expected columns can't be forbidden: {', '.join(clashes)}"
        raise ValueError(msg)
    return list(unique.values())


# The keys each check type accepts, and every key some check type accepts (defaults may set any of them)
_CHECK_FIELDS_BY_TYPE = {
    get_args(model.model_fields["check_type"].annotation)[0]: frozenset(model.model_fields)
    - model.not_from_defaults
    - {"metric_name"}
    for model in get_args(CHECK.__value__)
}
_CHECK_FIELDS = frozenset().union(*_CHECK_FIELDS_BY_TYPE.values())
# The keys only a check sets, never the defaults (e.g. a ValueSetCheck's direction): the check types they're an
# argument of, for an unknown key's hint
_OWN_CHECK_FIELDS = {
    key: "every check" if len(types) == len(_CHECK_FIELDS_BY_TYPE) else ", ".join(sorted(types))
    for key in frozenset().union(*(model.model_fields for model in get_args(CHECK.__value__)))
    - _CHECK_FIELDS
    - {"check_type"}
    if (
        types := [
            get_args(model.model_fields["check_type"].annotation)[0]
            for model in get_args(CHECK.__value__)
            if key in model.model_fields
        ]
    )
}
_CHECK_MODELS_BY_TYPE = {
    get_args(model.model_fields["check_type"].annotation)[0]: model for model in get_args(CHECK.__value__)
}
_CHECK_MODELS_BY_NAME = {model.__name__: model for model in get_args(CHECK.__value__)}


#: The least and largest value of the check types whose thresholds can include every value, of data that isn't missing:
#: not those of a check whose value may be NULL then, which fails (e.g. a DistinctRatioCheck's of a column of NULLs)
_VALUE_RANGES: dict[str, tuple[float, float]] = {
    **dict.fromkeys(
        (
            "NullRatioCheck",
            "RegexMatchCheck",
            "ValueSetCheck",
            "ValuesInSetCheck",
            "RollingValuesInSetCheck",
            "RangeRatioCheck",
            "ConditionCheck",
            "MatchRateCheck",
        ),
        (0, 1),
    ),
    **dict.fromkeys(("CountCheck", "DuplicateCheck", "SchemaCheck"), (0, math.inf)),
    # Of a value that occurs
    "OccurrenceCheck": (1, math.inf),
}


def _value_range(check: _Check) -> tuple[float, float] | None:
    """Return the least and largest value `check` can have, None if not known or if it may be NULL."""
    if isinstance(check, _DateGapCheck):
        return 0, check.window_days
    if isinstance(check, _RowDiffCheck):
        # Without count_missing, NULL if no key is in both tables
        return (0, 1) if check.count_missing else None
    return _VALUE_RANGES.get(getattr(check, "check_type", ""))


def _column_key(column: str) -> str:
    """Return a column's name as DuckDB compares it: unquoted, ignoring case (e.g. `"Amount"` is `amount`)."""
    # Imported here: koality.utils imports this module
    from koality.utils import split_table_name  # noqa: PLC0415

    try:
        return "\0".join(split_table_name(column)).lower()
    except ValueError:
        return column.lower()


def _defaults_dict(values: object) -> dict:
    """Return defaults as a dict; they may be model instances when a Config is built in code."""
    if isinstance(values, BaseModel):
        return values.model_dump(exclude_unset=True)
    return values if isinstance(values, dict) else {}


def _overrides_composite_key(*levels: dict) -> bool:
    """Return whether the most specific of `levels` naming a column names a check_column, not check_columns.

    Its check_column then overrides a composite key (check_columns) from less specific defaults.
    """
    level = next((level for level in levels if "check_column" in level or "check_columns" in level), {})
    return "check_column" in level and "check_columns" not in level


def _drop_replaced_defaults(merged: dict, check: dict, bundle_defaults: dict) -> None:
    """Drop from a check's `merged` defaults what its own options replace.

    A check_column of its own replaces check_columns (a composite key), a ValueSetCheck's own reference_days a
    value_set, its other set (https://github.com/ottogroup/koality/issues/452), and a RegexMatchCheck's own format a
    regex_to_match or the other way round (https://github.com/ottogroup/koality/issues/542): the most specific of the
    check and its bundle's defaults that sets one of them, as a global default's is replaced by the bundle's.
    """
    if _overrides_composite_key(check, bundle_defaults):
        merged.pop("check_columns", None)
    if "reference_days" in check and "value_set" not in check:
        merged.pop("value_set", None)
    for level in (check, bundle_defaults):
        patterns = {key for key in ("format", "regex_to_match") if level.get(key) is not None}
        if len(patterns) == 1:
            merged.pop(({"format", "regex_to_match"} - patterns).pop(), None)
        if patterns:
            break


def merge_table_filters(shared: object, own: Mapping[str, object]) -> dict[str, object]:
    """Return a MatchRateCheck's table filters (`own`), each merged into the shared filter of its name key by key.

    As the defaults merge into a check: `filters_left: {day: {value: 2024-01-10}}` keeps the shared `day`'s column and
    type (https://github.com/ottogroup/koality/issues/350). A filter that isn't a mapping is returned as it is.
    """
    shared_filters = shared if isinstance(shared, Mapping) else {}

    def as_dict(config: object, *, set_only: bool) -> object:
        return config.model_dump(exclude_unset=set_only) if isinstance(config, BaseModel) else config

    merged: dict[str, object] = {}
    for name, config in own.items():
        base, override = as_dict(shared_filters.get(name), set_only=False), as_dict(config, set_only=True)
        merged[name] = {**base, **override} if isinstance(base, Mapping) and isinstance(override, Mapping) else config
    return merged


def _validate_each_names(label: str, name: str, config: FilterConfig) -> None:
    """Raise a ValueError if two values of an `each` filter's list (`config`) would name their results alike."""
    # Imported here: koality.utils imports this module
    from koality.utils import identifier_name  # noqa: PLC0415

    named: dict[str, object] = {}
    values = config.value if isinstance(config.value, list) else [config.value]
    if "*" in values:
        msg = f'{label} lists "*", which names a result of every row, not a value'
        raise ValueError(msg)
    # By value: 1, 1.0 and true are equal in Python, though not in SQL
    equal: dict[object, object] = {}
    for value in values:
        if type(other := equal.setdefault(value, value)) is not type(value):
            msg = f"{label} lists {other!r} and {value!r}: list values of one type"
            raise ValueError(msg)
        identifier = identifier_name(name, {**config.model_dump(), "value": value, "operator": "="})[1]
        if (other := named.setdefault(identifier, value)) != value or type(other) is not type(value):
            msg = f"{label} lists {other!r} and {value!r}, whose results would both be named {identifier!r}"
            raise ValueError(msg)


def _all_filters(check: _Check) -> list[tuple[str, str, FilterConfig]]:
    """Return a check's filters as (field, name, config), also a MatchRateCheck's filters_left and filters_right."""
    fields = ("filters", "filters_left", "filters_right")
    return [(field, name, config) for field in fields for name, config in (getattr(check, field, None) or {}).items()]


def _sides_give_column(check: _Check, name: str) -> bool:
    """Return whether a two-table check's table filters both replace a shared filter's (`name`) missing column.

    Each with a column, or by only naming its results (operator "=", no value), so that its table has no condition
    (https://github.com/ottogroup/koality/issues/586, https://github.com/ottogroup/koality/issues/593).
    """
    sides = (getattr(check, "filters_left", None), getattr(check, "filters_right", None))
    return all(
        side is not None
        and name in side
        and (
            side[name].column is not None
            or ("operator" in side[name].model_fields_set and side[name].operator == "=" and side[name].value is None)
        )
        for side in sides
    )


def _sides_give_values(check: _Check, name: str) -> bool:
    """Return whether a two-table check's table filters both replace a shared filter's (`name`) value with their own."""
    sides = (getattr(check, "filters_left", None), getattr(check, "filters_right", None))
    return all(side is not None and name in side and side[name].value not in (None, []) for side in sides)


def _identifier_filters(check: _Check) -> list[tuple[str, FilterConfig]]:
    """Return a check's identifier filters by name, also a MatchRateCheck's table-specific ones.

    A MatchRateCheck takes its identifier from them, too (https://github.com/ottogroup/koality/issues/347).
    """
    return [(name, config) for _, name, config in _all_filters(check) if config.type == "identifier"]


def _drop_inherited_nulls(merged: dict, own: object) -> None:
    """Drop a merged filter's `value: null` that the check doesn't set itself, as if it were left out.

    A null in the defaults (e.g. a blank `value:`) is a value left for each check to set, which is then reported as
    missing; only a check's own `value: null` is IS NULL (https://github.com/ottogroup/koality/issues/430).
    """
    own_filters = own if isinstance(own, dict) else {}
    for name, config in merged.items():
        own_config = own_filters.get(name)
        sets_value = name in own_filters and (not isinstance(own_config, dict) or "value" in own_config)
        if isinstance(config, dict) and config.get("value", ...) is None and not sets_value:
            del config["value"]


def _drop_inherited_table_nulls(merged: dict, check: dict) -> None:
    """Drop the nulls of a MatchRateCheck's table filters from the defaults (copied: other checks share them)."""
    for side in ("filters_left", "filters_right"):
        filters = merged.get(side)
        if side in check or not isinstance(filters, dict):
            continue
        copied = {name: dict(config) if isinstance(config, dict) else config for name, config in filters.items()}
        _drop_inherited_nulls(copied, None)
        merged[side] = copied


def _validate_date_value(config: FilterConfig, label: str) -> None:
    """Raise a ValueError naming the filter (`label`) if its value is parsed as a date but isn't one.

    A `type: date` filter takes one date, its results' DATE; a list of dates is a filter with `parse_as_date`
    (https://github.com/ottogroup/koality/issues/424). It compares a DATE, which LIKE can't
    (https://github.com/ottogroup/koality/issues/547).
    """
    # Imported here: koality.utils imports this module
    from koality.utils import date_format_problem, parse_date  # noqa: PLC0415

    if config.format is not None:
        if config.type != "date":
            msg = f"{label} has a format, which only the date filter (type: date) takes"
            raise ValueError(msg)
        if problem := date_format_problem(config.format):
            msg = f"{label} has the format {config.format!r}, which {problem}"
            raise ValueError(msg)
    if config.type == "date" and config.operator in ("LIKE", "NOT LIKE"):
        msg = (
            f"{label} is the date filter, which compares its column cast to DATE and can't take the operator "
            f"{config.operator}: use =, != or a range (<, <=, >, >=)"
        )
        raise ValueError(msg)
    if config.value is None or not (config.type == "date" or config.parse_as_date):
        return
    if config.type == "date" and isinstance(config.value, list):
        msg = (
            f"{label} is the date filter, which takes one date (its results' DATE), not a list: "
            "filter on several dates with a filter of `parse_as_date: true` instead, which, unlike the date filter, "
            "doesn't cast its column to DATE (a TIMESTAMP column matches only midnight)"
        )
        raise ValueError(msg)
    for value in config.value if isinstance(config.value, list) else [config.value]:
        try:
            parse_date(str(value))
        except ValueError:
            if re.match(r"(today|yesterday|tomorrow)[+-]\d+$", str(value).strip(), re.IGNORECASE):
                # https://github.com/ottogroup/koality/issues/685
                msg = (
                    f"{label} has the value {str(value)!r}, whose offset takes it out of the range of dates "
                    "(years 1 to 9999)"
                )
            else:
                msg = (
                    f"{label} has the value {str(value)!r}, which isn't a date: expected an ISO date (e.g. "
                    "2024-01-31), or today, yesterday or tomorrow with an optional offset in days (e.g. yesterday-2)"
                )
            raise ValueError(msg) from None


def _dropped_filters(
    names: object,
    defaults_filters: tuple[object, object],
    where: str,
    *,
    of_bundle: bool = False,
) -> set[str]:
    """Return the names of the defaults' filters a `drop_filters` (`names`) of a check or a bundle's defaults drops.

    `defaults_filters` are the global and the bundle's filters as written; `where` names the drop_filters' check or
    bundle defaults (`of_bundle`); the global defaults' drop_filters is rejected. Raises a ValueError for a name that
    isn't a filter of the defaults, or a filter dropped by the bundle's defaults that set it
    (https://github.com/ottogroup/koality/issues/549).
    """
    names = _names(names)
    if not (isinstance(names, list) and all(isinstance(name, str) for name in names)):
        # None drops nothing; anything else than a list of names is reported by the model's validation
        return set()
    global_names, bundle_names = (set(filters) if isinstance(filters, dict) else set() for filters in defaults_filters)
    if unknown := sorted(set(names) - global_names - bundle_names):
        msg = (
            f"drop_filters of {where} names {unknown}, but the defaults have no filter of that name; theirs are "
            f"{sorted(global_names | bundle_names)}"
        )
        raise ValueError(msg)
    if of_bundle and (own := sorted(set(names) & bundle_names)):
        msg = f"{where[0].upper()}{where[1:]} both set and drop the filters {own}: remove them from filters instead"
        raise ValueError(msg)
    return set(names)


def _check_defaults(values: dict) -> dict:
    """Return the defaults that are check fields; run-level settings stay global, unknown keys are reported."""
    return {key: value for key, value in values.items() if key in _CHECK_FIELDS}


def _valid_default_filters(filters: object) -> dict:
    """Return default filters without those that have unknown keys, which the defaults models report once."""
    if not isinstance(filters, dict):
        return {}
    return {
        name: config
        for name, config in filters.items()
        if not (isinstance(config, dict) and set(config) - set(FilterConfig.model_fields))
    }


#: A `${NAME}` placeholder, as in database_setup (see `koality.utils.substitute_variables`)
VARIABLE_PATTERN = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")
_VariableName = Annotated[str, Field(pattern=r"^[A-Za-z_][A-Za-z0-9_]*$")]
#: The keys of the defaults and checks whose text takes the configuration's `variables`, and filters' values
#: (https://github.com/ottogroup/koality/issues/628)
VARIABLE_KEYS = frozenset(
    {
        "table",
        "left_table",
        "right_table",
        "left_accessor",
        "right_accessor",
        "result_table",
        "keys_table",
        "schema_table",
        "result_accessor",
        "log_path",
        # SQL of a check's own, e.g. a join with a table of the environment's schema
        "sql",
        "condition",
        "aggregate",
        "aggregate_right",
    },
)
#: The filters of a check or defaults, whose values take the variables
_FILTER_KEYS = ("filters", "filters_left", "filters_right")


def set_variables(data: dict, values: Mapping[str, str]) -> None:
    """Set the variables the configuration `data` declares (its `variables`) to `values`, before validating it.

    As `koality run --var NAME=value` does (https://github.com/ottogroup/koality/issues/628).

    Raises:
        ValueError: If `data` doesn't declare a variable of `values`.

    """
    declared = data.get("variables")
    if declared is not None and not isinstance(declared, dict):
        # The validation reports it
        return
    declared = declared or {}
    if unknown := [name for name in values if name not in declared]:
        names = ", ".join(str(name) for name in declared) or "none"
        msg = f"the configuration declares no variable {unknown[0]} under `variables` (declared: {names})"
        raise ValueError(msg)
    if values:
        data["variables"] = {**declared, **values}


def _placeholders(values: object, names: Collection[str]) -> Iterator[tuple[str, str, str]]:
    """Yield the path, name and text of each `${NAME}` of `names` in the texts of `values` (a model, or its values).

    Each container once, not recursively: the defaults keep a check's options as they were read, in which a few lines of
    nested YAML aliases may be endless (https://github.com/ottogroup/koality/issues/814), as a dump of them would be.
    """
    seen: set[int] = set()
    stack: list[tuple[str, object]] = [("", values)]
    while stack:
        path, value = stack.pop()
        if isinstance(value, str):
            yield from ((path, match[1], value) for match in VARIABLE_PATTERN.finditer(value) if match[1] in names)
            continue
        if not isinstance(value, BaseModel | Mapping | list | tuple | set | frozenset) or id(value) in seen:
            continue
        seen.add(id(value))
        items: list[tuple[str, object]] = []
        if isinstance(value, BaseModel | Mapping):
            for key, item in value.items() if isinstance(value, Mapping) else value:
                items += [(path, key), (f"{path}.{key}" if path else str(key), item)]
        else:
            items = [(path, item) for item in value]
        stack.extend(reversed(items))


def _with_variables(data: dict) -> dict:
    """Return the configuration `data` with its `variables` substituted where they apply (see `VARIABLE_KEYS`).

    An undeclared `${NAME}` there is an error; in database_setup it's left for its own (secret) variables.
    """
    variables = data["variables"]
    if not isinstance(variables, dict) or not all(isinstance(name, str) for name in variables):
        # The validation of `variables` reports it
        return data
    if other := [name for name, value in variables.items() if not isinstance(value, str | None)]:
        msg = f'variables {", ".join(other)}: a variable\'s value is text: quote it, e.g. {other[0]}: "2024-01-31"'
        raise ValueError(msg)
    if missing := [name for name, value in variables.items() if value is None]:
        msg = f"variables {', '.join(missing)} have no value: set them, e.g. `koality run --var {missing[0]}=<value>`"
        raise ValueError(msg)
    if nested := [
        name for name, value in variables.items() if isinstance(value, str) and VARIABLE_PATTERN.search(value)
    ]:
        msg = f"variables {', '.join(nested)}: a variable's value can't hold a ${{NAME}} placeholder"
        raise ValueError(msg)
    data = {**data}
    if isinstance(data.get("database_accessor"), str):
        data["database_accessor"] = _substituted(data["database_accessor"], variables, "database_accessor")
    if isinstance(data.get("database_setup"), str):
        # Only the declared variables: the others are database_setup's secret ones, which the CLI substitutes
        data["database_setup"] = VARIABLE_PATTERN.sub(
            lambda match: variables[match[1]] if match[1] in variables else match[0],
            data["database_setup"],
        )
    if "defaults" in data:
        data["defaults"] = _level_with(data["defaults"], variables, "defaults")
    if isinstance(bundles := data.get("check_bundles"), list | tuple):
        data["check_bundles"] = [_bundle_with(bundle, index, variables) for index, bundle in enumerate(bundles)]
    return data


def _substituted(text: str, variables: dict[str, Any], where: str) -> str:
    """Return `text` with its `${NAME}` placeholders substituted; one of a name `variables` lacks is an error."""

    def value(match: re.Match) -> str:
        name = match[1]
        # Their values are text: `_with_variables` checked them
        if name not in variables:
            declared = ", ".join(variables) or "none"
            msg = (
                f"{where}: ${{{name}}} isn't one of the configuration's variables (declared: {declared}); "
                "add it to `variables` (database_setup's secret variables, -dsv, are only substituted there)"
            )
            raise ValueError(msg)
        return variables[name]

    return VARIABLE_PATTERN.sub(value, text)


def _level_with(level: object, variables: dict[str, Any], where: str, *, defaults: bool = True) -> object:
    """Return defaults or a check (`level`) with `variables` substituted in `VARIABLE_KEYS` and its filters' values.

    A model instance of a configuration built in code: defaults as the fields they were given, as
    `propagate_defaults_to_checks` reads them; a check, validated already, as it is (see `_refuse_placeholders`).
    """
    if isinstance(level, BaseModel):
        if not defaults:
            _refuse_placeholders(level, where)
            return level
        level = level.model_dump(exclude_unset=True)
    if not isinstance(level, dict):
        return level
    result = {
        key: _substituted(value, variables, f"{where}.{key}")
        if key in VARIABLE_KEYS and isinstance(value, str)
        else value
        for key, value in level.items()
    }
    for key in _FILTER_KEYS:
        if isinstance(filters := result.get(key), dict):
            result[key] = {
                name: _filter_with(config, variables, f"{where}.{key}.{name}") for name, config in filters.items()
            }
    return result


def _filter_with(config: object, variables: dict[str, Any], where: str) -> object:
    """Return a filter's `config` (or its short form, the value) with `variables` substituted in its value."""
    if not isinstance(config, dict):
        return _filter_value_with(config, variables, where)
    if "value" not in config:
        return config
    return {**config, "value": _filter_value_with(config["value"], variables, f"{where}.value")}


def _filter_value_with(value: object, variables: dict[str, Any], where: str) -> object:
    """Return a filter's `value` with `variables` substituted in its text, or each text of a list.

    The result is text, as a quoted value in YAML: e.g. a code of digits (`"0123"`, `"123"`) compared with a text
    column, which a number would make DuckDB cast to a number (and fail on another code).
    """
    if isinstance(value, list | tuple):
        # Not a list in it, which is no value: nested YAML aliases may make it endless to read
        # (https://github.com/ottogroup/koality/issues/814)
        return [
            _substituted(item, variables, f"{where}[{index}]") if isinstance(item, str) else item
            for index, item in enumerate(value)
        ]
    if isinstance(value, OverwrittenFilterValue):
        # Still read as a list where the filter takes one (https://github.com/ottogroup/koality/issues/855)
        return OverwrittenFilterValue(_substituted(value, variables, where), value, variables)
    return _substituted(value, variables, where) if isinstance(value, str) else value


def _bundle_with(bundle: object, index: int, variables: dict[str, Any]) -> object:
    """Return `bundle` with `variables` substituted in its defaults and checks (see `_with_variables`).

    A model instance, validated already with its checks, as it is (see `_refuse_placeholders`).
    """
    if isinstance(bundle, BaseModel):
        _refuse_placeholders(bundle.model_dump().get("defaults") or {}, f"check_bundles[{index}].defaults")
        for i, check in enumerate(getattr(bundle, "checks", None) or []):
            _refuse_placeholders(check, f"check_bundles[{index}].checks[{i}]")
        return bundle
    if not isinstance(bundle, dict):
        return bundle
    where = f"check_bundles[{bundle['name']!r}]" if isinstance(bundle.get("name"), str) else f"check_bundles[{index}]"
    bundle = {**bundle}
    if "defaults" in bundle:
        bundle["defaults"] = _level_with(bundle["defaults"], variables, f"{where}.defaults")
    if isinstance(checks := bundle.get("checks"), list | tuple):
        bundle["checks"] = [
            _level_with(check, variables, f"{where}.checks[{i}]", defaults=False) for i, check in enumerate(checks)
        ]
    return bundle


def _refuse_placeholders(level: object, where: str) -> None:
    """Raise a ValueError if validated defaults or a check (`level`) hold a placeholder where variables apply.

    Its values can't be substituted any more: given as a mapping, they are.
    """
    values = level.model_dump() if isinstance(level, BaseModel) else level
    if not isinstance(values, dict):
        return
    texts = [value for key, value in values.items() if key in VARIABLE_KEYS]
    for key in _FILTER_KEYS:
        for config in (values.get(key) or {}).values():
            value = config.get("value") if isinstance(config, dict) else config
            texts += value if isinstance(value, list) else [value]
    if any(isinstance(text, str) and VARIABLE_PATTERN.search(text) for text in texts):
        msg = (
            f"{where} is a model instance with a ${{NAME}} placeholder: give it as a mapping, whose placeholders the "
            "configuration's variables are substituted in"
        )
        raise ValueError(msg)


class _CheckBundle(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str
    defaults: _LocalDefaults = Field(default_factory=_LocalDefaults)
    checks: list[Annotated[CHECK, Field(discriminator="check_type")]]

    @field_validator("defaults", mode="before", json_schema_input_type=_LocalDefaults | None)
    @classmethod
    def no_defaults_for_null(cls, value: object) -> object:
        """Read an empty `defaults:` (null) as no defaults (https://github.com/ottogroup/koality/issues/550)."""
        return {} if value is None else value


class ExtensionConfig(BaseModel):
    """A DuckDB extension to install (if missing) and load before `database_setup` runs.

    In a config, an extension is written as its name (`httpfs`) or as a mapping with the repository to install it
    from (`{name: bigquery, repository: community}`): a repository name such as `core` or `community`, a repository
    host DuckDB knows (e.g. `aws.amazon.com` for AWS's `athena`), or a URL or path of a custom repository (a relative
    path needs a slash, e.g. `./repository`, or it is read as a name).
    Without a repository, DuckDB's default (`core`) is used.
    """

    model_config = ConfigDict(extra="forbid")

    name: str = Field(pattern=r"^[A-Za-z0-9_]+$")
    repository: str | None = Field(default=None, min_length=1)


class Config(BaseModel):
    """Root configuration model for koality check execution."""

    # Alert URLs are secrets, and pydantic only takes hide_input_in_errors from the model validated (not from a nested
    # AlertConfig): no error repeats its input, which may be a mapping holding them, e.g. the defaults with an unknown
    # key (https://github.com/ottogroup/koality/issues/279). An infinite or NaN float that isn't a threshold (e.g. a
    # filter's value, a global default's threshold) is written to JSON as JavaScript's Infinity, -Infinity or NaN,
    # which pydantic and Python's json read back as the float: not as null, nor as text, which such a value may be
    # too (https://github.com/ottogroup/koality/issues/722); pydantic takes it only from the model written
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True, ser_json_inf_nan="constants")

    @classmethod
    def from_yaml(
        cls,
        text: str,
        path: Path | str | None = None,
        variables: Mapping[str, str] | None = None,
        *,
        include_outside: bool = False,
    ) -> Self:
        """Validate a configuration from YAML text, read as `koality run` reads it (see `load_yaml`).

        With the bundles of the files its `include` names, relative to the directory of `path`, the file the text was
        read from (the current directory without one), and in it or below unless `include_outside`; see
        `include_bundles`. `variables` set the values of the variables its `variables` declares, as
        `koality run --var NAME=value` does (see `set_variables`).

        Examples:
            >>> Config.from_yaml(Path("checks.yaml").read_text(), path="checks.yaml")  # doctest: +SKIP

        Raises:
            ConfigSyntaxError: If the text isn't YAML (a `yaml.YAMLError` too, with PyYAML's as its cause).
            ConfigValidationError: If the configuration doesn't validate (pydantic's `ValidationError`, with its
                errors).
            ConfigError: If a value can't be read (e.g. the date 2023-02-30), an `include` can't (see
                `include_bundles`), or the configuration doesn't declare a variable of `variables`; a `ValueError` too.
            OSError: If an included file can't be read.

        Each is a `KoalityError` (https://github.com/ottogroup/koality/issues/693).

        """
        try:
            data = load_yaml(text, path) or {}
        except yaml.YAMLError as e:
            raise wrapped_error(ConfigSyntaxError, e) from e
        except ValueError as e:
            # e.g. a date that doesn't exist
            raise wrapped_error(ConfigError, e) from e
        include_bundles(data, path, include_outside=include_outside)
        try:
            if isinstance(data, dict):
                set_variables(data, variables or {})
        except ValueError as e:
            raise wrapped_error(ConfigError, e) from e
        try:
            return cls.model_validate(data)
        except ValidationError as e:
            raise wrapped_error(ConfigValidationError, e) from e

    name: str
    # Values (defaults; `koality run --var NAME=value` sets them) of the ${NAME} placeholders in tables, accessors, SQL,
    # result_table, keys_table, log_path, filter values and database_setup; not secret: printed and written as
    # substituted (https://github.com/ottogroup/koality/issues/628). Not dumped: a dump (e.g. `koality print`'s) has
    # their values in place of the placeholders, so a --var for it would change nothing; it's refused instead
    variables: dict[_VariableName, str | None] = Field(default_factory=dict, exclude=True, repr=False)
    # Installed if missing and loaded before database_setup runs, for connections koality creates
    extensions: list[ExtensionConfig] = Field(default_factory=list)
    # Where DuckDB installs and looks for extensions (DuckDB's default: ~/.duckdb/extensions)
    extension_directory: str | None = Field(default=None, min_length=1)
    # SQL run on connecting, e.g. ATTACH; none for tables in DuckDB itself or a connection passed to CheckExecutor
    database_setup: str = ""
    # The attached database the tables are in; none for tables in DuckDB itself
    database_accessor: str = ""
    # The time zone (an IANA name, e.g. Europe/Berlin) of the run's days: today, the DuckDB session's, a
    # FreshnessCheck's day and timestamps without one; UTC without (https://github.com/ottogroup/koality/issues/687)
    time_zone: str | None = Field(default=None, min_length=1)
    defaults: _GlobalDefaults = Field(default_factory=_GlobalDefaults)
    check_bundles: list[_CheckBundle]

    @field_validator("time_zone")
    @classmethod
    def a_known_time_zone(cls, value: str | None) -> str | None:
        """Require an IANA time zone name DuckDB knows (e.g. Europe/Berlin, UTC)."""
        # Imported here: koality.utils imports this module
        from koality.utils import is_time_zone  # noqa: PLC0415

        if value is not None and not is_time_zone(value):
            msg = f"time_zone {value!r} isn't a time zone: give an IANA name, e.g. Europe/Berlin or America/New_York"
            raise ValueError(msg)
        return value

    @field_validator("variables", mode="before", json_schema_input_type=dict[_VariableName, str | None] | None)
    @classmethod
    def no_variables_for_null(cls, value: object) -> object:
        """Read an empty `variables:` (null) as none."""
        return {} if value is None else value

    @field_validator("database_setup", "database_accessor", mode="before", json_schema_input_type=str | None)
    @classmethod
    def empty_text_for_null(cls, value: object) -> object:
        """Read an empty key (`database_accessor:`, i.e. null) as none (https://github.com/ottogroup/koality/issues/550)."""
        return "" if value is None else value

    @field_validator("defaults", mode="before", json_schema_input_type=_GlobalDefaults | None)
    @classmethod
    def no_defaults_for_null(cls, value: object) -> object:
        """Read an empty `defaults:` (null) as no defaults (https://github.com/ottogroup/koality/issues/550)."""
        return {} if value is None else value

    @model_validator(mode="before")
    @classmethod
    def reject_include(cls, data: object) -> object:
        """Reject an `include` left to read: it names files relative to the configuration's (see `include_bundles`)."""
        if isinstance(data, dict) and "include" in data:
            msg = (
                "include is read with the configuration's file: read it with Config.from_yaml(text, path) or the "
                "koality CLI, or add the included bundles with include_bundles(data, path) before validating"
            )
            raise ValueError(msg)
        return data

    @field_validator("check_bundles")
    @classmethod
    def reject_repeated_bundle_names(cls, bundles: list[_CheckBundle]) -> list[_CheckBundle]:
        """Reject two bundles of the same name: reports, alerts, `-o check_bundles.<name>` and messages name bundles.

        In a JUnit report, two bundles of one name merged into one test suite, so a CI system showed only one of their
        checks (https://github.com/ottogroup/koality/issues/213).
        """
        first: dict[str, int] = {}
        for index, bundle in enumerate(bundles):
            if (other := first.setdefault(bundle.name, index)) != index:
                msg = f"check_bundles {other} and {index} are both named {bundle.name!r}: give each bundle its own name"
                raise ValueError(msg)
        return bundles

    @field_validator(
        "extensions",
        mode="before",
        json_schema_input_type=list[ExtensionConfig | Annotated[str, Field(pattern=r"^[A-Za-z0-9_]+$")]] | None,
    )
    @classmethod
    def extension_names_to_mappings(cls, value: object) -> object:
        """Accept an extension written as its name, e.g. `httpfs` for `{name: httpfs}`, and an empty `extensions:`."""
        if value is None:
            return []
        if isinstance(value, list):
            return [{"name": item} if isinstance(item, str) else item for item in value]
        return value

    @field_validator("extensions")
    @classmethod
    def extension_declared_with_one_repository(cls, extensions: list[ExtensionConfig]) -> list[ExtensionConfig]:
        """Refuse an extension declared with two repositories, which would reinstall it over each other's each run."""
        repositories: dict[str, str] = {}
        for extension in extensions:
            if extension.repository is not None:
                first = repositories.setdefault(extension.name.lower(), extension.repository)
                if first.lower() != extension.repository.lower():
                    msg = f"extension '{extension.name}' is declared with two repositories, {first} and "
                    msg += f"{extension.repository}: declare it once"
                    raise ValueError(msg)
        return extensions

    @model_validator(mode="before")
    @classmethod
    def propagate_defaults_to_checks(cls, data: dict) -> dict:
        """Merge defaults and check_bundle.defaults into each check before validation.

        Merge order (later overrides earlier):
        1. defaults
        2. bundle defaults
        3. check-specific values

        For the 'filters' dict, a deep merge is performed so that check-level
        filters override individual filter entries rather than replacing the whole dict.
        """
        if not isinstance(data, dict):
            return data

        defaults = _defaults_dict(data.get("defaults"))
        global_check_defaults = _check_defaults(defaults)
        global_filters = _valid_default_filters(defaults.get("filters"))
        check_bundles = data.get("check_bundles", [])

        # Not a list, e.g. a number: the validation reports it, not a TypeError here
        if not check_bundles or not isinstance(check_bundles, list | tuple):
            return data

        updated_bundles = []
        for index, bundle in enumerate(check_bundles):
            if not isinstance(bundle, dict):
                updated_bundles.append(bundle)
                continue

            checks = bundle.get("checks", [])
            if not isinstance(checks, list | tuple):
                # Reported by _CheckBundle validation
                updated_bundles.append(bundle)
                continue

            # Only a text is quoted: nested YAML aliases may make another value's endless to write
            # (https://github.com/ottogroup/koality/issues/814)
            name = bundle.get("name")
            label = f"bundle {name!r}" if isinstance(name, str) else f"bundle {index}"
            bundle_defaults = _defaults_dict(bundle.get("defaults"))
            inherited = {**global_check_defaults, **_check_defaults(bundle_defaults)}
            bundle_filters = _valid_default_filters(bundle_defaults.get("filters"))
            # The filters as written, also one of an unknown key, which the defaults' validation reports
            defaults_filters = (defaults.get("filters"), bundle_defaults.get("filters"))
            # Checked once, also for a bundle without checks
            bundle_dropped = _dropped_filters(
                bundle_defaults.get("drop_filters"),
                defaults_filters,
                f"the defaults of {label}",
                of_bundle=True,
            )

            merged_checks = []
            for check in checks:
                if isinstance(check, dict):
                    # A default only applies to check types with that argument (e.g. `table` not to MatchRateCheck)
                    check_type = check.get("check_type", inherited.get("check_type"))
                    _reject_check_type_container(check_type, f"check {len(merged_checks)} of {label}")
                    accepted = (
                        _CHECK_FIELDS_BY_TYPE.get(check_type, _CHECK_FIELDS)
                        if isinstance(check_type, str)
                        else _CHECK_FIELDS
                    )
                    # Merge order: defaults -> check_bundle.defaults -> check
                    merged = {**{key: value for key, value in inherited.items() if key in accepted}, **check}
                    _drop_replaced_defaults(merged, check, bundle_defaults)

                    # Deep merge for 'filters' dict, without the defaults' filters the check drops
                    dropped = (
                        _dropped_filters(
                            check["drop_filters"],
                            defaults_filters,
                            f"check {len(merged_checks)} of {label}",
                        )
                        if "drop_filters" in check
                        else bundle_dropped
                    )
                    merged["filters"] = cls._check_filters(
                        check.get("filters", {}),
                        {name: config for name, config in global_filters.items() if name not in dropped},
                        {name: config for name, config in bundle_filters.items() if name not in dropped},
                    )
                    _drop_inherited_table_nulls(merged, check)
                    # Key by key, as the filters, a type alone being the checked column's
                    cls._merge_cast(
                        merged,
                        check,
                        (global_check_defaults, bundle_defaults) if "cast" in accepted else (),
                    )
                    # Key by key too, so that a check's `how: upper` keeps a default's `method`
                    if "adaptive_thresholds" in merged:
                        defaults_sources = (global_check_defaults, _check_defaults(bundle_defaults))
                        merged["adaptive_thresholds"] = cls._merge_adaptive_thresholds(
                            *(defaults_sources if "adaptive_thresholds" in accepted else ()),
                            check,
                        )

                    merged_checks.append(merged)
                else:
                    merged_checks.append(check)

            if "checks" in bundle:
                # A bundle without is reported as missing its checks (https://github.com/ottogroup/koality/issues/635)
                bundle["checks"] = merged_checks
            updated_bundles.append(bundle)

        data["check_bundles"] = updated_bundles
        return data

    @staticmethod
    def _merge_cast(merged: dict, check: dict, defaults: tuple[dict, ...]) -> None:
        """Set `merged`'s `cast` (if any) to that of `defaults` and `check`, merged key by key; None turns it off.

        A type alone is that of the check's checked column(s) (`merged`'s); one from the defaults is left out for a
        check without (e.g. a CustomSqlCheck), as a column the check doesn't read (https://github.com/ottogroup/koality/issues/455).
        """
        if "cast" not in merged:
            return
        sources = (*defaults, check)
        model = _CHECK_MODELS_BY_TYPE.get(str(merged.get("check_type")))
        columns: object = merged.get("check_columns")
        if not (isinstance(columns, list) and columns):
            column = merged.get("check_column")
            reads = model is None or model.reads_check_column
            columns = [column] if reads and isinstance(column, str) and column != "*" else []
        result: object = None
        for index, source in enumerate(sources):
            if "cast" not in source:
                continue
            value = source["cast"]
            if isinstance(value, str):
                if columns:
                    value = dict.fromkeys(columns, value)
                elif index < len(sources) - 1:
                    continue
            if isinstance(result, dict) and isinstance(value, dict):
                # A column named alike in another case is the same column, whose more specific type wins
                later = {_column_key(str(column)) for column in value}
                result = {**{k: v for k, v in result.items() if _column_key(str(k)) not in later}, **value}
            else:
                result = value
        merged["cast"] = result

    @staticmethod
    def _merge_adaptive_thresholds(*sources: dict) -> object:
        """Merge the `adaptive_thresholds` of `sources` key by key, later ones overriding; None turns them off."""
        result: object = None
        for source in sources:
            if "adaptive_thresholds" not in source:
                continue
            value = source["adaptive_thresholds"]
            if isinstance(value, BaseModel):
                value = value.model_dump(exclude_unset=True)
            result = {**result, **value} if isinstance(result, dict) and isinstance(value, dict) else value
        return result

    @classmethod
    def _check_filters(cls, own: object, *defaults: dict) -> object:
        """Return a check's `own` filters merged into those of its `defaults` (see `_merge_filters`).

        Filters that aren't a mapping (e.g. `filters: 5`) as they are, for the check's validation to report
        (https://github.com/ottogroup/koality/issues/727); empty ones (e.g. `filters: []`) are none, as before.
        """
        if own and not isinstance(own, dict):
            return own
        merged = cls._merge_filters(*defaults, own if isinstance(own, dict) else {})
        _drop_inherited_nulls(merged, own)
        return merged

    @staticmethod
    def _merge_filters(*filter_dicts: dict) -> dict:
        """Deep merge multiple filter dicts.

        For each filter name, later values override earlier ones.
        Within a single filter, individual keys are merged (e.g., value overrides
        but column is inherited if not specified).
        """
        result: dict = {}
        for filters in filter_dicts:
            if not filters:
                continue
            for name, config in filters.items():
                if name not in result:
                    # Copy, so the shorthand branch below doesn't mutate a shared defaults dict
                    result[name] = dict(config) if isinstance(config, dict) else {"value": config}
                elif isinstance(config, dict):
                    result[name] = {**result[name], **config}
                else:
                    # Shorthand: just a value
                    result[name]["value"] = config
        return result

    @model_validator(mode="before")
    @classmethod
    def substitute_variables(cls, data: object) -> object:
        """Substitute the configuration's `variables` (see `_with_variables`); without any, nothing is.

        Also not for an empty `variables`, which a dumped configuration has (e.g. `koality print`'s), so that it
        validates again as the configuration it was dumped from.

        Defined last of the before validators, so that it runs first (pydantic runs them in reverse order): the others
        read the substituted values, e.g. a date filter's.
        """
        if isinstance(data, dict) and data.get("variables"):
            return _with_variables(data)
        return data

    @model_validator(mode="after")
    def validate_identifier_consistency(self) -> Self:
        """Validate identifier filter consistency based on identifier_format.

        When identifier_format is 'filter_name' or 'column_name', all identifier
        filters across all checks must have the same filter name or column name
        respectively, since these are used as result column headers.
        Also checks that if identifier_format is 'filter_name' or 'column_name',
        every check has an identifier filter.
        """
        identifier_format = self.defaults.identifier_format
        if identifier_format == "identifier":
            return self

        filter_names: set[str] = set()
        column_names: set[str] = set()

        for bundle in self.check_bundles:
            for check in bundle.checks:
                identifier_filters = _identifier_filters(check)
                for name, config in identifier_filters:
                    filter_names.add(name)
                    if config.column:
                        column_names.add(config.column)

                if not identifier_filters:
                    msg = (
                        f"Check '{check.check_type}' in bundle '{bundle.name}' is missing an identifier filter. "
                        f"When identifier_format is '{identifier_format}', every check must have a filter with "
                        f"type='identifier'."
                    )
                    raise ValueError(msg)

        if identifier_format == "filter_name" and len(filter_names) > 1:
            msg = (
                f"When identifier_format='filter_name', all identifier filters must have "
                f"the same filter name. Found different names: {sorted(filter_names)}"
            )
            raise ValueError(msg)

        if identifier_format == "column_name" and len(column_names) > 1:
            msg = (
                f"When identifier_format='column_name', all identifier filters must have "
                f"the same column name. Found different columns: {sorted(column_names)}"
            )
            raise ValueError(msg)

        return self

    @model_validator(mode="after")
    def validate_defaults_apply_to_some_check(self) -> Self:
        """Reject a default that none of the checks it covers accepts (e.g. join_columns for CountChecks)."""

        def unused(defaults: BaseModel, checks: list) -> list[str]:
            if not checks:
                return []
            accepted = frozenset().union(*(_CHECK_FIELDS_BY_TYPE[check.check_type] for check in checks))
            values = {
                **{key: getattr(defaults, key) for key in defaults.model_fields_set},
                **(defaults.model_extra or {}),
            }
            # None means "not set" (e.g. in `koality print` output)
            return sorted(k for k, v in values.items() if v is not None and k in _CHECK_FIELDS and k not in accepted)

        problems = [
            f"bundle '{bundle.name}' defaults {names}"
            for bundle in self.check_bundles
            if (names := unused(bundle.defaults, bundle.checks))
        ]
        if names := unused(self.defaults, [check for bundle in self.check_bundles for check in bundle.checks]):
            problems.append(f"defaults {names}")
        if problems:
            msg = (
                "Not an argument that any check they apply to takes from the defaults (some, e.g. a "
                f"RollingValuesInSetCheck's rolling_days, must be set on the check): {'; '.join(problems)}"
            )
            raise ValueError(msg)
        return self

    @model_validator(mode="after")
    def validate_adaptive_thresholds_have_a_history(self) -> Self:
        """Adaptive thresholds read the checks' history from result_table, so they need one."""
        if self.defaults.result_table is None and any(
            check.adaptive_thresholds is not None for bundle in self.check_bundles for check in bundle.checks
        ):
            msg = "adaptive_thresholds read the checks' earlier results from result_table: set defaults.result_table"
            raise ValueError(msg)
        return self

    @model_validator(mode="after")
    def validate_previous_schemas_have_a_table(self) -> Self:
        """Reject a SchemaCheck with `expected: previous` without schema_table, which has the last run's columns."""
        if self.defaults.schema_table is None and any(
            getattr(check, "expected", None) == "previous" for bundle in self.check_bundles for check in bundle.checks
        ):
            msg = (
                "A SchemaCheck with expected: previous compares with the columns in schema_table: set "
                "defaults.schema_table"
            )
            raise ValueError(msg)
        return self

    @model_validator(mode="after")
    def validate_alerts_have_a_history(self) -> Self:
        """Reject an alert on changes or recoveries without result_table, where it reads the checks' last results."""
        # The global alerts only if a bundle sends them, without its own
        alerts = [
            alert
            for bundle in self.check_bundles
            for alert in (self.defaults.alerts if bundle.defaults.alerts is None else bundle.defaults.alerts)
        ]
        if self.defaults.result_table is None and any(alert.reads_history for alert in alerts):
            msg = (
                "An alert with changes or on: recovered compares the checks' results with their last ones in "
                "result_table: set defaults.result_table"
            )
            raise ValueError(msg)
        return self

    @model_validator(mode="after")
    def validate_identifier_is_not_a_result_field(self) -> Self:
        """Validate that a named identifier field doesn't overwrite a fixed result field such as DATE or VALUE."""
        identifier_format = self.defaults.identifier_format
        if identifier_format == "identifier":
            return self
        names = {
            name if identifier_format == "filter_name" else config.column or ""
            for bundle in self.check_bundles
            for check in bundle.checks
            for name, config in _identifier_filters(check)
        }
        # As the check names the field (https://github.com/ottogroup/koality/issues/420); imported here: koality.utils
        # imports this module
        from koality.utils import identifier_column_name  # noqa: PLC0415

        def field(name: str) -> str:
            return name.upper() if identifier_format == "filter_name" else identifier_column_name(name)

        if clashes := sorted(name for name in names if field(name) in RESULT_FIELDS):
            msg = (
                f"When identifier_format='{identifier_format}', the identifier is stored as a result field, "
                f"so it must not be named like one of {sorted(RESULT_FIELDS)}. Found: {clashes}"
            )
            raise ValueError(msg)
        return self

    @model_validator(mode="after")
    def validate_filter_values_complete(self) -> Self:
        """Validate that all filters in checks have column and value set.

        Filters in defaults can omit column/value (to be set at check level),
        but after merging, all filters must have both column and value except for
        identifier-type filters which are allowed to omit a value (used for naming).
        """
        for bundle in self.check_bundles:
            for check in bundle.checks:
                # Also a MatchRateCheck's table-specific filters (https://github.com/ottogroup/koality/issues/348)
                for field, name, config in _all_filters(check):
                    of_field = "" if field == "filters" else f" of {field}"
                    # The defaults don't reach a table's own filter, which merges into the shared one of its name
                    where = (
                        "defaults, bundle defaults, or the check itself"
                        if field == "filters"
                        else f"{field}, or in a shared filter of its name, into which it merges"
                    )
                    # Non-identifier filters must define a column, as must an identifier filter with "!=", which asks
                    # for a condition, with or without a value (https://github.com/ottogroup/koality/issues/586)
                    if (
                        config.type != "identifier" or (config.operator == "!=" and not _sides_give_column(check, name))
                    ) and config.column is None:
                        msg = (
                            f"Filter '{name}'{of_field} in check '{check.check_type}' "
                            f"(bundle '{bundle.name}') is missing a column. "
                            f"Set column in {where}."
                        )
                        raise ValueError(msg)
                    # For identifier filters, a missing value is allowed only when the
                    # global identifier_format is not 'identifier' (i.e., used solely for naming).
                    if config.type == "identifier":
                        if (
                            self.defaults.identifier_format == "identifier"
                            and config.value is None
                            and config.operator == "="
                        ):
                            msg = (
                                f"Filter '{name}'{of_field} in check '{check.check_type}' "
                                f"(bundle '{bundle.name}') is missing a value. "
                                f"Set value in {where}."
                            )
                            raise ValueError(msg)
                    elif (
                        config.type == "date"
                        and config.value is None
                        and "value" in config.model_fields_set
                        and (config.operator == "=")
                    ):
                        msg = (
                            f"Filter '{name}'{of_field} in check '{check.check_type}' (bundle '{bundle.name}') is the "
                            "date filter, whose value is its results' DATE: it takes a date, not null (IS NULL)"
                        )
                        raise ValueError(msg)
                    # Require a value for non-identifier filters, unless the operator allows None or the check's
                    # own `value: null` asks for IS NULL (https://github.com/ottogroup/koality/issues/430)
                    elif (
                        config.value is None
                        and config.operator == "="
                        # Not the date filter's, whose value is the results' DATE
                        and ("value" not in config.model_fields_set or config.type == "date")
                    ):
                        is_null = "" if config.type == "date" else ", or `value: null` in the check itself for IS NULL"
                        msg = (
                            f"Filter '{name}'{of_field} in check '{check.check_type}' "
                            f"(bundle '{bundle.name}') is missing a value. "
                            f"Set value in {where}{is_null}."
                        )
                        raise ValueError(msg)
                    _validate_date_value(
                        config,
                        f"Filter '{name}'{of_field} in check '{check.check_type}' (bundle '{bundle.name}')",
                    )
        return self

    @model_validator(mode="after")
    def validate_checks_have_thresholds(self) -> Self:
        """Reject the checks that would pass on every non-NULL value, naming each by its bundle and index.

        That is a check without a `lower_threshold` and an `upper_threshold` (both open), unless it records its
        value on purpose (`monitor_only`), takes them from its history (`adaptive_thresholds`) or computes them
        (IqrOutlierCheck); deprecated in 1.0 (https://github.com/ottogroup/koality/issues/233), rejected since
        https://github.com/ottogroup/koality/issues/409.
        """
        labels = [
            f"bundle '{bundle.name}', check {index} ({check.check_type})"
            for bundle in self.check_bundles
            for index, check in enumerate(bundle.checks)
            if check.uses_thresholds
            and check.lower_threshold == -math.inf
            and check.upper_threshold == math.inf
            and not check.monitor_only
            and check.adaptive_thresholds is None
        ]
        if labels:
            msg = (
                f"{len(labels)} check(s) without thresholds would pass on every non-NULL value: "
                f"{'; '.join(labels)}. Set lower_threshold and/or upper_threshold, or monitor_only: true to only "
                "record the value"
            )
            raise ValueError(msg)
        return self

    @classmethod
    def model_validate(cls, obj: Any, *args: Any, **kwargs: Any) -> Self:  # noqa: ANN401 - as BaseModel.model_validate
        """Validate `obj`, an error naming the closest valid name for a misspelled check_type or key.

        Pydantic's own messages list all check types, resp. say "Extra inputs are not permitted"
        (https://github.com/ottogroup/koality/issues/654). Not in a validator: pydantic makes a ValidationError raised
        there its own.
        """
        try:
            return super().model_validate(obj, *args, **kwargs)
        except ValidationError as e:
            raise _with_suggestions(e, obj) from None

    def deprecations(self) -> list[str]:
        """Return a warning per check of a deprecated type, naming it and what replaces it.

        `koality validate` shows them and `koality run` logs them; ValuesInSetCheck is removed in koality 3.0
        (https://github.com/ottogroup/koality/issues/452).
        """
        return [
            f"bundle '{bundle.name}', check {index}: {check.check_type} is deprecated and removed in koality 3.0; use "
            f"{replacement} with `direction: values_in_set`, whose metric name is the same, so that the check's "
            "history (e.g. of its adaptive_thresholds) carries over (https://github.com/ottogroup/koality/issues/452)"
            for bundle in self.check_bundles
            for index, check in enumerate(bundle.checks)
            if (replacement := DEPRECATED_CHECK_TYPES.get(check.check_type))
        ]

    def warnings(self) -> list[str]:
        """Return what is valid but likely not meant, which `koality validate` and `explain` show and `run` logs.

        A check that can't fail (https://github.com/ottogroup/koality/issues/866), and a `${NAME}` of `variables` in a
        key they aren't substituted in (https://github.com/ottogroup/koality/issues/870).
        """
        return [*self._checks_that_cant_fail(), *self._unsubstituted_variables()]

    def _checks_that_cant_fail(self) -> list[str]:
        """Return a warning per check whose thresholds include every value it can have (`_value_range`).

        E.g. a share's `upper_threshold: 1` instead of `lower_threshold: 1`. Not one that only records its value
        (`monitor_only`), nor one whose thresholds its history sets.
        """
        return [
            f"bundle '{bundle.name}', check {index} ({check.check_type}) can't fail, whatever the data's values: its "
            f"value is {'at least ' if values[1] == math.inf else ''}{values[0]:g}"
            f"{'' if values[1] == math.inf else f' to {values[1]:g}'}, all within its thresholds "
            f"({check.lower_threshold:g} to {check.upper_threshold:g}). Set the other threshold, or one within that "
            "range, or monitor_only: true to only record the value"
            for bundle in self.check_bundles
            for index, check in enumerate(bundle.checks)
            if check.uses_thresholds
            and not check.monitor_only
            and check.adaptive_thresholds is None
            and (values := _value_range(check)) is not None
            and check.lower_threshold <= values[0]
            and values[1] <= check.upper_threshold
        ]

    def _unsubstituted_variables(self) -> list[str]:
        """Return a warning per key with a variable's `${NAME}`, where it's written, not where checks inherit it.

        Not of an alert's `url`, whose placeholders are environment variables.
        """
        if not self.variables:
            return []
        found: dict[tuple[str, str, str], None] = {}

        def find(where: str, values: object, inherited: Collection[tuple[str, str, str]] = ()) -> set:
            # With what it inherits: the same text in the same key
            placeholders = {
                hit: None
                for hit in _placeholders(values, self.variables)
                if hit not in inherited and not hit[0].startswith("alerts")
            }
            found.update(dict.fromkeys((where, path, name) for path, name, _ in placeholders))
            return {*inherited, *placeholders}

        levels = ("database_setup", "defaults", "check_bundles")
        find("the configuration", {key: value for key, value in self if key not in levels})
        defaults = find("defaults", self.defaults)
        for bundle in self.check_bundles:
            find(f"bundle '{bundle.name}'", {"name": bundle.name})
            inherited = find(f"bundle '{bundle.name}'", bundle.defaults, defaults)
            for index, check in enumerate(bundle.checks):
                find(f"bundle '{bundle.name}', check {index} ({check.check_type})", check, inherited)
        return [
            f"{where}: ${{{name}}} in {key} stays as it is, as `variables` aren't substituted there, only in tables, "
            "accessors, result tables, log_path, SQL, filters' values and database_setup"
            for where, key, name in found
        ]


#: Each deprecated check type with the type replacing it
DEPRECATED_CHECK_TYPES = {"ValuesInSetCheck": "ValueSetCheck"}

#: Where the docs publish the configuration's JSON Schema (`koality schema` writes it)
SCHEMA_URL = "https://ottogroup.github.io/koality/schema.json"
BUNDLE_SCHEMA_URL = "https://ottogroup.github.io/koality/bundle-schema.json"

#: Where the docs list the check types
CHECKS_URL = "https://ottogroup.github.io/koality/checks/"


class _SuggestingValidationError(ValidationError):
    """A Config's ValidationError whose messages of unknown check types and keys name the closest valid name.

    Its `errors()` and text have them instead of pydantic's (and without its link to the error type's explanation); the
    errors' types and locations are pydantic's (https://github.com/ottogroup/koality/issues/654).
    """

    # By the index of the error in errors()
    messages: dict[int, str]

    def errors(self, *args: Any, **kwargs: Any) -> list[Any]:  # noqa: ANN401 - as ValidationError.errors
        """Return the errors, with the suggesting messages."""
        errors = super().errors(*args, **kwargs)
        for index, message in self.messages.items():
            errors[index]["msg"] = message
        return errors

    def __str__(self) -> str:
        """Return pydantic's text, with the suggesting messages."""
        text = super().__str__()
        for index, detail in enumerate(super().errors()):
            if (message := self.messages.get(index)) is not None:
                # E.g. "  Extra inputs are not permitted [type=extra_forbidden]\n    For further information visit ..."
                original = f"  {detail['msg']} [type={detail['type']}]"
                link = f"\n    For further information visit {detail['url']}" if "url" in detail else ""
                text = text.replace(original + link, f"  {message} [type={detail['type']}]", 1)
        return text


def _with_suggestions(error: ValidationError, data: object) -> ValidationError:
    """Return `error` of validating `data` as a Config, its unknown check types and keys with the closest valid name."""
    messages = {}
    for index, detail in enumerate(error.errors()):
        loc = detail["loc"]
        tag = (detail.get("ctx") or {}).get("tag")
        if detail["type"] == "union_tag_invalid" and isinstance(tag, str):
            names = [name for name in _CHECK_MODELS_BY_TYPE if name not in DEPRECATED_CHECK_TYPES]
            message = (
                f"{_check_label(data, loc)}unknown check_type {tag!r}.{_did_you_mean(tag, names)} "
                f"(All check types: {CHECKS_URL})"
            )
        elif detail["type"] == "extra_forbidden" and loc:
            model = _model_at(loc[:-1])
            names = list(model.model_fields) if model is not None else []
            kind = "option" if model in _CHECK_MODELS_BY_TYPE.values() else "key"
            message = f"{_check_label(data, loc)}unknown {kind} {loc[-1]!r}.{_did_you_mean(str(loc[-1]), names)}"
        else:
            continue
        messages[index] = message[:1].upper() + message[1:]
    if not messages:
        return error
    details: list[Any] = [
        {"type": detail["type"], "loc": detail["loc"], "input": detail["input"]}
        | ({"ctx": detail["ctx"]} if "ctx" in detail else {})
        for detail in error.errors()
    ]
    suggesting = _SuggestingValidationError.from_exception_data(error.title, details, hide_input=True)
    suggesting.messages = messages
    return suggesting


def _did_you_mean(name: str, names: Iterable[str]) -> str:
    """Return " Did you mean '<the closest of names>'?", or "" if none is close (see `_closest`)."""
    close = _closest(name, names)
    return f" Did you mean {close!r}?" if close else ""


def _closest(name: str, names: Iterable[str]) -> str | None:
    """Return the closest of `names` to `name`, ignoring case, _, - and spaces, or None if none is close."""
    by_normalized = {re.sub(r"[_\- ]", "", candidate.lower()): candidate for candidate in names}
    close = difflib.get_close_matches(re.sub(r"[_\- ]", "", name.lower()), by_normalized, n=1)
    return by_normalized[close[0]] if close else None


def _check_label(data: object, loc: tuple[int | str, ...]) -> str:
    """Return "bundle '<name>', check <i>: " for a location in check_bundles.<i>.checks.<j>, else ""."""
    if loc[:1] != ("check_bundles",) or len(loc) < 4 or loc[2] != "checks":  # noqa: PLR2004 - its bundle and check
        return ""
    bundles = data.get("check_bundles") if isinstance(data, dict) else None
    index = loc[1]
    bundle = bundles[index] if isinstance(bundles, list) and isinstance(index, int) and index < len(bundles) else None
    name = bundle.get("name") if isinstance(bundle, dict) else None
    check_type = f" ({loc[4]})" if len(loc) > 5 else ""  # noqa: PLR2004 - the check's type, then its key
    return (
        f"bundle {name!r}, check {loc[3]}{check_type}: " if isinstance(name, str) else f"check {loc[3]}{check_type}: "
    )


def _model_at(loc: tuple[int | str, ...]) -> type[BaseModel] | None:
    """Return the model a Config validates the value at `loc` with, e.g. CountCheck's at its check's location."""
    types: list[object] = [Config]
    for part in loc:
        found: list[object] = []
        for kind in _members(types):
            if isinstance(kind, type) and issubclass(kind, BaseModel):
                if isinstance(part, str) and part in kind.model_fields:
                    found.append(kind.model_fields[part].annotation)
                elif kind is _CHECK_MODELS_BY_TYPE.get(str(part)) or kind.__name__ == part:
                    # A discriminated union's tag, resp. a union's member (e.g. diagnostics' DiagnosticsConfig)
                    found.append(kind)
            elif get_origin(kind) is list and isinstance(part, int):
                found.append(get_args(kind)[0])
            elif get_origin(kind) is dict and isinstance(part, str):
                found.append(get_args(kind)[1])
        types = found
    models = [kind for kind in _members(types) if isinstance(kind, type) and issubclass(kind, BaseModel)]
    return models[0] if len(models) == 1 else None


def _members(types: list[object]) -> list[object]:
    """Return `types` with each union, type alias and Annotated replaced by the types it is of."""
    members: list[object] = []
    for kind in types:
        if isinstance(kind, TypeAliasType):
            members.extend(_members([kind.__value__]))
        elif get_origin(kind) is Annotated:
            members.extend(_members([get_args(kind)[0]]))
        elif get_origin(kind) in (Union, UnionType):
            members.extend(_members(list(get_args(kind))))
        else:
            members.append(kind)
    return members


def _allow_repeated_items(schema: dict[str, Any]) -> None:
    """Drop `uniqueItems` from the array `schema`, also where it may be null (one of its `anyOf`)."""
    for variant in (schema, *schema.get("anyOf", ())):
        variant.pop("uniqueItems", None)


def config_json_schema() -> dict[str, Any]:
    """Return the JSON Schema of a koality configuration, e.g. for editors' completion and validation.

    It's `Config`'s pydantic schema, changed to accept what koality accepts before validation: a check requires only
    its `check_type` (and a ValueSetCheck's its `direction`), as its other fields (e.g. `table`) may come from the
    bundle's or the global defaults, which are merged in before validation; a check's filter may be just its value;
    the defaults take any check's fields (and no other keys). A `check_type` set in the (global or a bundle's)
    defaults isn't understood by the schema, though koality accepts it. The infinite threshold defaults are left out,
    as JSON has no infinity.
    """
    schema = Config.model_json_schema()
    defs = schema["$defs"]
    filter_value = {
        key: value
        for key, value in defs["FilterConfig"]["properties"]["value"].items()
        if key not in {"default", "title"}
    }
    check_properties: dict[str, Any] = {"check_type": {"enum": sorted(_CHECK_FIELDS_BY_TYPE)}}
    for name, definition in defs.items():
        if name.startswith("_") and name.endswith("Check"):
            # A ValueSetCheck's direction is required, and never from the defaults
            definition["required"] = ["check_type", *(["direction"] if "direction" in definition["required"] else [])]
            properties = definition["properties"]
            properties["filters"]["additionalProperties"] = {"anyOf": [{"$ref": "#/$defs/FilterConfig"}, filter_value]}
            # An empty `filters:` is null, which the defaults' filters replace
            properties["filters"] = {"anyOf": [properties["filters"], {"type": "null"}]}
            # A list with repeated values is read as the set of its values
            _allow_repeated_items(properties.get("value_set", {}))
            # The defaults' schema of a key is that of a check taking it from them (e.g. a DateGapCheck's window_days,
            # not a NullRatioCheck's)
            not_from_defaults = getattr(_CHECK_MODELS_BY_NAME.get(name), "not_from_defaults", ())
            for key in properties.keys() - not_from_defaults:
                check_properties.setdefault(key, properties[key])
    # IqrOutlierCheck computes its thresholds itself and rejects adaptive_thresholds
    defs["_IqrOutlierCheck"]["properties"]["adaptive_thresholds"] = {"type": "null"}
    # LagCheck reads start_column and end_column, and rejects check_column
    defs["_LagCheck"]["properties"]["check_column"] = {"type": "null"}
    # DateGapCheck checks the date filter's column and rejects a check_column
    defs["_DateGapCheck"]["properties"]["check_column"] = {"type": "null"}
    for name, extra in (("_GlobalDefaults", {"persist_results": {"type": "boolean"}}), ("_LocalDefaults", {})):
        properties = defs[name]["properties"]
        for key, value in {**{key: check_properties[key] for key in sorted(_CHECK_FIELDS)}, **extra}.items():
            properties.setdefault(key, value)
        defs[name]["additionalProperties"] = False
    # Only a bundle's defaults or a check drop the global defaults' filters
    defs["_GlobalDefaults"]["properties"].pop("drop_filters", None)
    for name in ("_GlobalDefaults", "_LocalDefaults"):
        defs[name]["properties"]["check_type"] = {"anyOf": [check_properties["check_type"], {"type": "null"}]}
    for definition in defs.values():
        for value in definition.get("properties", {}).values():
            if isinstance(value.get("default"), float) and not math.isfinite(value["default"]):
                del value["default"]
    # Read with the configuration's file, not a field of Config: its bundles may all be in the included files
    # (https://github.com/ottogroup/koality/issues/541)
    pattern = {"type": "string", "pattern": r"\S"}
    schema["properties"]["include"] = {
        "anyOf": [pattern, {"type": "array", "items": pattern}, {"type": "null"}],
        "description": (
            "Files of bundles to add to check_bundles: paths or glob patterns relative to this file, each file a "
            "bundle or a list of bundles, in this file's directory or below (unless run with --include-outside)"
        ),
        "title": "Include",
    }
    schema["required"] = [name for name in schema["required"] if name != "check_bundles"]
    schema["anyOf"] = [
        {"required": ["check_bundles"]},
        # Not null, nor an empty list, which add no bundle
        {"required": ["include"], "properties": {"include": {"anyOf": [pattern, {"type": "array", "minItems": 1}]}}},
    ]
    return {"$schema": "https://json-schema.org/draft/2020-12/schema", "$id": SCHEMA_URL, **schema}


def bundle_json_schema() -> dict[str, Any]:
    """Return the JSON Schema of a file that a configuration's `include` reads: a bundle, or a list of bundles.

    With the definitions of `config_json_schema` that a bundle uses, so its checks and defaults are those of a bundle
    in `check_bundles` (https://github.com/ottogroup/koality/issues/641).
    """
    defs = config_json_schema()["$defs"]
    bundle = {"$ref": "#/$defs/_CheckBundle"}
    used: set[str] = set()
    pending = ["_CheckBundle"]
    while pending:
        if (name := pending.pop()) not in used:
            used.add(name)
            pending.extend(re.findall(r'"#/\$defs/([^"]+)"', json.dumps(defs[name])))
    return {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "$id": BUNDLE_SCHEMA_URL,
        "title": "koality bundle file",
        "description": "A file of bundles that a koality configuration's include reads: a bundle or a list of bundles",
        # Not an empty list, which holds no bundle
        "anyOf": [bundle, {"type": "array", "items": bundle, "minItems": 1}],
        "$defs": {name: definition for name, definition in defs.items() if name in used},
    }
