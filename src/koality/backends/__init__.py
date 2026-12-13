# Copyright (c) 2026 koality maintainers
"""Backends: how koality reads source tables from, and writes results to, the database behind `database_accessor`.

Koality picks the backend registered for the attached database's type in `duckdb_databases()`, and falls back
to the one registered for "duckdb" (`DuckDBBackend` unless replaced), which handles every database DuckDB attaches as
a catalog; types with their own backend (e.g. "athena", "snowflake", "redshift") keep it when the "duckdb" one is
replaced. Third-party packages can add backends with `register_backend` or through the `koality.backends` entry point
group, whose entries load a `Backend` subclass.
"""

import inspect
import logging
import threading
from importlib.metadata import entry_points

import duckdb

from koality.backends.athena import AthenaBackend
from koality.backends.base import Backend
from koality.backends.bigquery import BigQueryBackend, bigquery_literal
from koality.backends.duckdb_catalog import DuckDBBackend
from koality.backends.redshift import RedshiftBackend, redshift_literal
from koality.backends.snowflake import SnowflakeBackend, snowflake_literal
from koality.models import DatabaseProvider

__all__ = [
    "ENTRY_POINT_GROUP",
    "AthenaBackend",
    "Backend",
    "BigQueryBackend",
    "DuckDBBackend",
    "RedshiftBackend",
    "SnowflakeBackend",
    "backend_for",
    "bigquery_literal",
    "redshift_literal",
    "register_backend",
    "snowflake_literal",
]

log = logging.getLogger(__name__)

ENTRY_POINT_GROUP = "koality.backends"

_BUILT_IN: tuple[type[Backend], ...] = (
    DuckDBBackend,
    BigQueryBackend,
    AthenaBackend,
    SnowflakeBackend,
    RedshiftBackend,
)
_BACKENDS: dict[str, type[Backend]] = {}
_entry_points_loaded = False
# Reentrant, since a plugin may call register_backend on import while its entry point is being loaded
_entry_points_lock = threading.RLock()


def _check_backend(backend: object, name: str) -> None:
    """Raise TypeError unless `backend` is a concrete `Backend` subclass, so it fails here and not when used."""
    if not (isinstance(backend, type) and issubclass(backend, Backend)) or inspect.isabstract(backend):
        msg = f"{name} is not a concrete koality Backend subclass"
        raise TypeError(msg)


def register_backend(backend: type[Backend]) -> type[Backend]:
    """Use `backend` for attached databases of type `backend.type`; usable as a class decorator."""
    _check_backend(backend, repr(backend))
    # Waits for entry points being loaded in another thread, which would otherwise overwrite this registration
    with _entry_points_lock:
        _BACKENDS[backend.type.lower()] = backend
    return backend


def _load_entry_points() -> None:
    """Register the backends third-party packages declare in the `koality.backends` entry point group, once."""
    global _entry_points_loaded  # noqa: PLW0603
    if _entry_points_loaded:
        return
    # Another thread must not see the flag set (and pick a default backend) before the plugins are registered
    with _entry_points_lock:
        if _entry_points_loaded:
            return
        # Taken before any plugin is imported, since a plugin module may register itself on import
        registered_in_code = {type_: backend for type_, backend in _BACKENDS.items() if backend not in _BUILT_IN}
        from_entry_points: dict[str, type[Backend]] = {}
        for entry_point in entry_points(group=ENTRY_POINT_GROUP):
            before_load = dict(_BACKENDS)
            try:
                backend = entry_point.load()
                _check_backend(backend, entry_point.value)
                # Entry points may replace a built-in backend, but not one registered in code or by an earlier entry
                type_ = backend.type.lower()
                current = registered_in_code.get(type_) or from_entry_points.get(type_)
                if current is None or current is backend:
                    from_entry_points[type_] = backend
                else:
                    log.warning(
                        "Not using koality backend %s: %s is already registered for type %r",
                        entry_point.value,
                        current.__qualname__,
                        backend.type,
                    )
            except Exception:
                # Undo what a failing plugin registered on import, so a broken plugin replaces no backend
                _BACKENDS.clear()
                _BACKENDS.update(before_load)
                log.exception("Could not load koality backend %s", entry_point.value)
        # Applied last, since a plugin may register itself on import
        _BACKENDS.update(from_entry_points)
        _BACKENDS.update(registered_in_code)
        _entry_points_loaded = True


def backend_for(
    duckdb_client: duckdb.DuckDBPyConnection,
    database_accessor: str,
    database_provider: DatabaseProvider | None,
    *,
    owns_connection: bool = False,
) -> Backend:
    """Return the backend for the attached database `database_provider`.

    Without an attached database, or for a type without its own backend, the backend registered for "duckdb"
    is used (`DuckDBBackend` unless replaced), since DuckDB attaches those databases as catalogs.

    The built-in types with their own backend are "bigquery" (`BigQueryBackend`), "athena" (`AthenaBackend`, a
    `DuckDBBackend` that refuses writes into Athena), "snowflake" (`SnowflakeBackend`) and "redshift"
    (`RedshiftBackend`). A backend registered for
    "duckdb" therefore doesn't apply to them; to replace one, register a backend for its type, e.g. one for "athena"
    (which may subclass `AthenaBackend`) (https://github.com/ottogroup/koality/issues/401).
    """
    _load_entry_points()
    default = _BACKENDS.get(DuckDBBackend.type, DuckDBBackend)
    backend = default
    if database_provider is not None:
        backend = _BACKENDS.get(str(database_provider.type).lower(), default)
    return backend(duckdb_client, database_accessor, database_provider, owns_connection=owns_connection)


for _backend in _BUILT_IN:
    register_backend(_backend)
