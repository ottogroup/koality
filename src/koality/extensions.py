# Copyright (c) 2026 koality maintainers
"""DuckDB extensions declared in a config's `extensions`: installed once, loaded for every run.

An extension is only downloaded if it isn't installed in the extension directory yet, or is installed from another
repository than the one the config names, so a run needs no network access once `koality setup` installed the
extensions, e.g. while building a Docker image.
"""

import contextlib
import logging
import re
import weakref
from collections.abc import Iterable
from dataclasses import dataclass

import duckdb

from koality.exceptions import KoalityError
from koality.models import ExtensionConfig
from koality.utils import escaped_error, sql_literal

log = logging.getLogger(__name__)

# A repository written as a name (core, community, ...) or a host DuckDB knows (e.g. aws.amazon.com, AWS's, for its
# athena extension: https://github.com/ottogroup/koality/issues/189), rather than as a URL or path (with a : or /,
# or . or .. for a directory)
_REPOSITORY_NAME = re.compile(r"^[A-Za-z0-9_]+(?:[.-][A-Za-z0-9_]+)*$")

_RUN_INSTALL_HINT = (
    "Check the extension's name and repository. To run without network access, install the extensions "
    "beforehand with `koality setup` (into the same extension_directory)."
)
SETUP_INSTALL_HINT = "Check the extension's name and repository, and that the repository can be reached."

# The connections `connect` made that are still in use, for `interrupt_connections`
_connections: weakref.WeakSet[duckdb.DuckDBPyConnection] = weakref.WeakSet()


class ExtensionError(KoalityError):
    """A declared DuckDB extension could not be installed or loaded."""


@dataclass(frozen=True)
class ExtensionStatus:
    """What `load_extensions` did with an extension: whether it had to install it first."""

    extension: ExtensionConfig
    installed: bool


def connect(extension_directory: str | None = None) -> duckdb.DuckDBPyConnection:
    """Return an in-memory DuckDB connection that installs and loads extensions from `extension_directory`.

    Its session time zone is UTC, as koality's dates are (e.g. today, a FreshnessCheck's day): a TIMESTAMPTZ cast to a
    DATE is then its day in UTC, not in the machine's time zone (https://github.com/ottogroup/koality/issues/422).
    `database_setup` may set another (`SET TimeZone = '...'`).
    """
    connection = duckdb.connect(
        ":memory:",
        config={"extension_directory": extension_directory} if extension_directory else {},
    )
    # Set, not a connect option, which writes an ICU extension file into the extension directory; a DuckDB without
    # ICU (built into the Python package) keeps its session's zone
    try:
        connection.execute("SET TimeZone = 'UTC'")
    except duckdb.Error as e:
        log.warning("Could not set the DuckDB session's time zone to UTC: %s", e)
    _connections.add(connection)
    return connection


def interrupt_connections() -> None:
    """Interrupt the queries running on the connections `connect` made, e.g. when the process is told to stop.

    A KeyboardInterrupt raised from a signal handler alone may be lost while DuckDB runs a query, which then runs on
    (https://github.com/ottogroup/koality/issues/563); an interrupted query raises `duckdb.InterruptException`. A
    connection without a running query isn't affected.
    """
    for connection in list(_connections):
        # A closed connection can't be interrupted, nor needs to be
        with contextlib.suppress(duckdb.Error):
            connection.interrupt()


def load_extensions(
    duckdb_client: duckdb.DuckDBPyConnection,
    extensions: Iterable[ExtensionConfig],
    *,
    force_install: bool = False,
    install_hint: str = _RUN_INSTALL_HINT,
    reinstall_required: bool = False,
) -> list[ExtensionStatus]:
    """Install each extension that isn't installed yet (or each one, with `force_install`), then load it.

    One installed from another repository than the one `extension.repository` names is reinstalled from that; if that
    fails (e.g. offline, or on Windows over a copy the process loaded), the installed copy is loaded, with a warning,
    unless `reinstall_required` (`koality setup`'s). `install_hint` is appended to the error when an extension can't
    be installed.

    Raises:
        ExtensionError: If an extension can't be downloaded (e.g. offline) or doesn't load with this DuckDB version.

    """
    extensions = _merged(duckdb_client, extensions)
    statuses = []
    for extension in extensions:
        installs = _installs(duckdb_client, extension.name)
        # Extensions built into DuckDB (e.g. parquet) can't be reinstalled
        built_in = any(install_mode == "STATICALLY_LINKED" for install_mode, _ in installs)
        other = None if force_install or built_in else _other_repository(duckdb_client, extension, installs)
        if other is not None:
            log.info(
                "Reinstalling DuckDB extension '%s' from %s, as configured: it was installed from %s",
                extension.name,
                extension.repository,
                other,
            )
        install = not installs or (force_install and not built_in) or other is not None
        try:
            if install:
                _install(
                    duckdb_client,
                    extension,
                    force_install=force_install or other is not None,
                    install_hint=install_hint,
                )
        except ExtensionError as e:
            # Not if it was interrupted, e.g. by a stop signal (`interrupt_connections`)
            if other is None or reinstall_required or isinstance(e.__cause__, duckdb.InterruptException):
                raise
            # As before koality reinstalled it: a run that loaded the installed copy keeps working
            log.warning("Loading DuckDB extension '%s' installed from %s instead: %s", extension.name, other, e)
            install = False
        try:
            _load(duckdb_client, extension)
        except duckdb.Error as e:
            msg = (
                f"Could not load DuckDB extension '{extension.name}' with DuckDB {duckdb.__version__}: "
                f"{escaped_error(e)}\n"
                "If it was installed for another DuckDB version or is damaged, reinstall it with "
                "`koality setup --force` (or `koality extensions install --force`); an extension from a custom "
                "repository must also be signed."
            )
            raise ExtensionError(msg) from e
        statuses.append(ExtensionStatus(extension, installed=install))
    return statuses


def _merged(duckdb_client: duckdb.DuckDBPyConnection, extensions: Iterable[ExtensionConfig]) -> list[ExtensionConfig]:
    """Return `extensions` with each declared once, by DuckDB's name of it (e.g. sqlite_scanner for sqlite).

    An extension declared with a repository and without is installed from the repository (and loaded once, its build);
    with two repositories, each would reinstall it over the other's on every run, which is refused.

    Raises:
        ExtensionError: If an extension is declared with two repositories.

    """
    names = {
        alias.lower(): extension_name.lower()
        for extension_name, aliases in duckdb_client.execute(
            "SELECT extension_name, aliases FROM duckdb_extensions()",
        ).fetchall()
        for alias in (extension_name, *aliases)
    }
    merged: dict[str, ExtensionConfig] = {}
    for extension in extensions:
        name = names.get(extension.name.lower(), extension.name.lower())
        first = merged.setdefault(name, extension)
        if extension.repository is None or first is extension:
            continue
        if first.repository is None:
            merged[name] = extension
        elif first.repository.lower() != extension.repository.lower():
            msg = (
                f"DuckDB extension '{extension.name}' is declared with two repositories, {first.repository} and "
                f"{extension.repository}: declare it once."
            )
            raise ExtensionError(msg)
    return list(merged.values())


def _installs(duckdb_client: duckdb.DuckDBPyConnection, name: str) -> list[tuple[str, str]]:
    """Return how and where from `name` (or the extension it is an alias of, e.g. sqlite_scanner) is installed.

    One (install mode, repository) per installed copy, none if it isn't installed. The install mode is e.g. REPOSITORY
    for a downloaded extension, or STATICALLY_LINKED for one built into DuckDB; the repository is DuckDB's
    `installed_from`, e.g. core, or the URL or path it was installed from ('' if not known).
    """
    name = name.lower()
    rows = duckdb_client.execute(
        "SELECT extension_name, aliases, install_mode, installed_from FROM duckdb_extensions() WHERE installed",
    ).fetchall()
    return [
        (install_mode or "", installed_from or "")
        for extension_name, aliases, install_mode, installed_from in rows
        if name in {extension_name.lower(), *(alias.lower() for alias in aliases)}
    ]


def _other_repository(
    duckdb_client: duckdb.DuckDBPyConnection,
    extension: ExtensionConfig,
    installs: list[tuple[str, str]],
) -> str | None:
    """Return the repository `extension` is installed from if the config names another one, None otherwise.

    DuckDB keeps an installed extension, e.g. one it installed from core when it was first used (an `ATTACH` of
    `TYPE mysql`), so a config's repository (e.g. core_nightly, for a fix not released yet) would be left unused.
    A repository DuckDB knows is compared by its URL, as DuckDB records an install from its URL by its name; a copy
    whose repository isn't known is kept.
    """
    repositories = [repository for _, repository in installs]
    if extension.repository is None or not installs or not all(repositories):
        return None
    urls = {
        name.lower(): url
        for name, url in duckdb_client.execute(
            "SELECT repository_name, prefix FROM duckdb_extension_repositories()",
        ).fetchall()
    }

    def url(repository: str) -> str:
        url = urls.get(repository.lower(), repository).rstrip("/")
        # e.g. https://extensions.duckdb.org for core's http://extensions.duckdb.org
        web = re.match(r"(?i)https?://([^/]*)(.*)", url)
        return f"//{web[1].lower()}{web[2]}" if web else url

    if url(extension.repository) in {url(repository) for repository in repositories}:
        return None
    return repositories[0]


def _load(duckdb_client: duckdb.DuckDBPyConnection, extension: ExtensionConfig) -> None:
    """Load `extension` from where it is installed.

    DuckDB installs an extension from a user-provided repository (e.g. aws.amazon.com, for athena or redshift) into
    its own subdirectory, which a plain LOAD doesn't search: it is loaded `FROM` that repository
    (https://github.com/ottogroup/koality/issues/582): the config's repository, if it is one, or without a repository
    in the config, the one it is only installed from. Otherwise a copy outside them (e.g. reinstalled from a URL with
    `--force`) with a plain LOAD.
    """
    name = extension.name.lower()
    rows = duckdb_client.execute(
        "SELECT e.extension_name, e.aliases, e.installed_from, r.type = 'USER_PROVIDED' FROM duckdb_extensions() AS e "
        "LEFT JOIN duckdb_extension_repositories() AS r ON r.repository_name = e.installed_from WHERE e.installed",
    ).fetchall()
    installs = [
        (repository, bool(user_provided))
        for extension_name, aliases, repository, user_provided in rows
        if name in {extension_name.lower(), *(alias.lower() for alias in aliases)}
    ]
    user_repositories = [repository for repository, user_provided in installs if user_provided]
    configured = [
        repository for repository in user_repositories if repository.lower() == (extension.repository or "").lower()
    ]
    # Without a repository in the config, also one installed only from a user-provided repository
    only_user_provided = user_repositories and all(user_provided for _, user_provided in installs)
    if configured or (extension.repository is None and only_user_provided):
        duckdb_client.execute(f"LOAD {extension.name} FROM {sql_literal((configured or user_repositories)[0])}")
    else:
        duckdb_client.load_extension(extension.name)


def _install(
    duckdb_client: duckdb.DuckDBPyConnection,
    extension: ExtensionConfig,
    *,
    force_install: bool,
    install_hint: str,
) -> None:
    repository = extension.repository
    source = f" from {repository}" if repository else ""
    try:
        if repository is None:
            duckdb_client.install_extension(extension.name, force_install=force_install)
        elif _REPOSITORY_NAME.fullmatch(repository):
            duckdb_client.install_extension(extension.name, force_install=force_install, repository=repository)
        else:
            duckdb_client.install_extension(extension.name, force_install=force_install, repository_url=repository)
    except duckdb.Error as e:
        msg = f"Could not install DuckDB extension '{extension.name}'{source}: {escaped_error(e)}\n{install_hint}"
        raise ExtensionError(msg) from e
